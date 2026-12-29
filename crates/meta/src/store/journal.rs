//! The `journal` keyspace (the local write-ahead log FUSE mutations and
//! replay both append to), and the `reintegration` bookkeeping keyspace
//! that rides alongside it. (Requester shadows moved to the speculation
//! log, `store::spec`, in plan 30 §M3a.)
//!
//! `seq` is a `u64` big-endian key; SQLite's `AUTOINCREMENT` (monotonic,
//! never reused even across deletes) is replaced by an explicit counter
//! persisted in `local` (`next_journal_seq`), incremented in the same
//! write transaction as the append — the counter itself is never rolled
//! back, so a deleted seq is never reissued.

use crate::error::MetaError;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::store::{Meta, KV_NEXT_JOURNAL_SEQ};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};

pub(crate) fn seq_key(seq: u64) -> Vec<u8> {
    seq.to_be_bytes().to_vec()
}

/// Plan 30 §M2: every mutation now calls this at least twice per
/// transaction (the op's own record, then `Completed`), so the decimal-
/// string `kv_get_tx`/`kv_set_tx` round trip this used before (parse on
/// read, `to_string()`-allocate on write) is worth avoiding — raw
/// big-endian bytes on the same `local` key, read/written directly
/// against the transaction. `KV_NEXT_JOURNAL_SEQ` has no other reader
/// (checked: only this function touches it), so changing its on-disk
/// encoding is safe without a migration (plan 30: no backward
/// compatibility required at any level).
pub(crate) fn next_seq_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let key = KV_NEXT_JOURNAL_SEQ.as_bytes();
    let next: u64 = match tx.get(local, key)? {
        Some(v) => u64::from_be_bytes(
            v.as_ref()
                .try_into()
                .map_err(|_| MetaError::Invalid("next_journal_seq".into()))?,
        ),
        None => 1,
    };
    tx.insert(local, key.to_vec(), (next + 1).to_be_bytes().to_vec());
    Ok(next)
}

/// The journal counter's next value, without advancing it: where the
/// caller's transaction's first appended row will land
/// (`store::local::LocalTx`).
pub(crate) fn peek_next_seq(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    match r.get(local, KV_NEXT_JOURNAL_SEQ.as_bytes())? {
        Some(v) => {
            Ok(u64::from_be_bytes(v.as_ref().try_into().map_err(|_| {
                MetaError::Invalid("next_journal_seq".into())
            })?))
        }
        None => Ok(1),
    }
}

thread_local! {
    /// (The store, as the address of its `local` keyspace; the key.)
    static TX_FIRST: std::cell::Cell<Option<(usize, u64)>> = const { std::cell::Cell::new(None) };
}

/// The `journal_tx` key of the local-write bracket open on this thread
/// (`Meta::begin_local`), for the `completed` rows written inside it: each
/// records it, so its transaction's head is a point read
/// (`store::local::completed_tx_head`). Held by the bracket's `LocalTx`.
pub(crate) struct TxFirstGuard {
    mine: (usize, u64),
    before: Option<(usize, u64)>,
    /// The value is this thread's: the guard stays on it.
    _thread: std::marker::PhantomData<*const ()>,
}

impl TxFirstGuard {
    pub(crate) fn set(local: &SingleWriterTxKeyspace, first: u64) -> Self {
        let mine = (std::ptr::from_ref(local) as usize, first);
        TxFirstGuard {
            mine,
            before: TX_FIRST.with(|c| c.replace(Some(mine))),
            _thread: std::marker::PhantomData,
        }
    }

    /// The bracket open on this thread for the store `local` belongs to.
    pub(crate) fn current(local: &SingleWriterTxKeyspace) -> Option<u64> {
        TX_FIRST
            .with(|c| c.get())
            .filter(|(store, _)| *store == std::ptr::from_ref(local) as usize)
            .map(|(_, first)| first)
    }
}

impl Drop for TxFirstGuard {
    fn drop(&mut self) {
        let was = TX_FIRST.with(|c| c.replace(self.before));
        debug_assert_eq!(was, Some(self.mine), "brackets close in reverse order");
    }
}

thread_local! {
    static PENDING_COMPLETION: std::cell::Cell<Option<Rid>> = const { std::cell::Cell::new(None) };
    /// Where the armed completion's position is noted (`RecentPositions`).
    static PENDING_POSITIONS: std::cell::RefCell<Option<std::sync::Arc<crate::store::RecentPositions>>> =
        const { std::cell::RefCell::new(None) };
    static PENDING_OP: std::cell::RefCell<Option<(Option<Rid>, Option<crate::mutate::MutateOp>)>> =
        const { std::cell::RefCell::new(None) };
}

/// Plan 30 §M3b: the op (and rid, if any) `mutate::execute` is running,
/// for `store::local`'s `journal_tx` row. The same thread-local scoping
/// as [`PendingCompletion`], for the same reason: the op's own
/// transaction runs on this call stack, and nothing else can see it. A
/// replay after a deposition re-executes exactly this op by this rid.
pub(crate) struct PendingLocalOp;

impl PendingLocalOp {
    /// The rid that the op being executed was given.
    pub(crate) fn rid() -> Option<Rid> {
        PENDING_OP.with(|c| c.borrow().as_ref().and_then(|(rid, _)| *rid))
    }

    pub(crate) fn set(rid: Option<Rid>, op: &crate::mutate::MutateOp) -> PendingLocalOpGuard {
        PENDING_OP.with(|c| *c.borrow_mut() = Some((rid, Some(op.clone()))));
        PendingLocalOpGuard
    }

    /// The rid a transaction completes, and no op: the root's verbatim
    /// append of a delegate's row (plan 46 M1.2 step 4). The row is the
    /// delegate's, not an op this node can execute again, so it records
    /// none. A strand (`spec.rs`) or a member re-queue that meets a row
    /// without an op still falls back to `derive_replay_op(records)`, which
    /// yields `MutateOp::Records` (a lone `WriteManifest` becomes an
    /// optimistic `SetManifest`; a row of atime, refusal or inbox-ack
    /// records queues nothing): the bug pinned by
    /// `a_deposed_roots_appended_delegate_row_never_lands_past_its_generations_seal`
    /// stays open until a later M1.2 step closes it.
    pub(crate) fn set_rid_only(rid: Option<Rid>) -> PendingLocalOpGuard {
        PENDING_OP.with(|c| *c.borrow_mut() = Some((rid, None)));
        PendingLocalOpGuard
    }

    /// The op of the execution under way, if it is one.
    pub(crate) fn with<R>(f: impl FnOnce(Option<&crate::mutate::MutateOp>) -> R) -> R {
        PENDING_OP.with(|c| f(c.borrow().as_ref().and_then(|(_, op)| op.as_ref())))
    }

    /// Taken by the first journaled transaction that finishes while it is
    /// set, so a second transaction in the same call (none today) could
    /// not claim the same op.
    pub(crate) fn take() -> Option<(Option<Rid>, Option<crate::mutate::MutateOp>)> {
        PENDING_OP.with(|c| c.borrow_mut().take())
    }
}

pub(crate) struct PendingLocalOpGuard;

impl Drop for PendingLocalOpGuard {
    fn drop(&mut self) {
        PENDING_OP.with(|c| *c.borrow_mut() = None);
    }
}

thread_local! {
    static PENDING_CLASS: std::cell::Cell<Option<crate::store::local::RowCommit>> =
        const { std::cell::Cell::new(None) };
    static LAST_JOURNALED: std::cell::Cell<Option<JournaledRow>> =
        const { std::cell::Cell::new(None) };
    static FROM_SESSION: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static PENDING_STREAM_VERSION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How many rows this thread journaled with the session's published class
/// instead of one set by [`PendingClass`]: the FUSE fast path's threads do
/// by design; the core's thread must not (it counts it around every event,
/// `Core::handle`, so a call site that forgot its class shows).
pub fn rows_from_session_on_this_thread() -> u64 {
    FROM_SESSION.with(|c| c.get())
}

pub(crate) fn note_from_session() {
    FROM_SESSION.with(|c| c.set(c.get() + 1));
}

/// Plan 43 C1-2: the class the journal rows written on this thread are
/// tagged with, set by the core around every call that journals
/// (`Core::row_class`, decided at the moment of the journaling). Without
/// one, `Meta::finish_local` reads the class the core last published to the
/// session (`SessionState::published_class`) — what the FUSE fast path's
/// threads use — and counts it (`SessionState::class_from_session`), so a
/// core call site that forgot to set one shows in the simulation.
/// Nested scopes restore the outer one.
pub struct PendingClass;

impl PendingClass {
    pub fn set(class: crate::store::local::RowCommit) -> PendingClassGuard {
        PendingClassGuard {
            prev: PENDING_CLASS.with(|c| c.replace(Some(class))),
            prev_stream: PENDING_STREAM_VERSION.with(|c| c.replace(false)),
        }
    }

    /// [`Self::set`] for a stream row whose configuration version is the
    /// generation's applied `DelegateNodeGroup` version, read by
    /// `Meta::finish_local` in the transaction that journals the row: the
    /// root's append of a delegate's row (`Singleton`), and a stream holder's
    /// drop rows (an `Archive` class, `held::stream_drop_class`).
    pub(crate) fn set_stream_version(class: crate::store::local::RowCommit) -> PendingClassGuard {
        PendingClassGuard {
            prev: PENDING_CLASS.with(|c| c.replace(Some(class))),
            prev_stream: PENDING_STREAM_VERSION.with(|c| c.replace(true)),
        }
    }

    pub(crate) fn stream_version() -> bool {
        PENDING_STREAM_VERSION.with(|c| c.get())
    }

    pub(crate) fn current() -> Option<crate::store::local::RowCommit> {
        PENDING_CLASS.with(|c| c.get())
    }
}

pub struct PendingClassGuard {
    prev: Option<crate::store::local::RowCommit>,
    prev_stream: bool,
}

thread_local! {
    static CLASS_AT_JOURNAL: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Plan 43 C2d (§5.1), plan 46 M1.1 step 4: the rule of the row the
/// delegate's FUSE fast path journals is the one the core has published for
/// the generation (`SessionState::deleg_row_class`), read under the store's
/// writer lock, not at the op's admission, which may be long before it
/// holds the lock. With this set (by [`crate::Meta::delegate_execute_admitted`])
/// and no [`PendingClass`], `Meta::finish_local` stamps the published rule,
/// provided the version it names is the one the store records
/// (`SessionState::deleg_commit_at_journal`); a generation the core no
/// longer publishes, or a version that has changed, refuses the op
/// unwritten (`MetaError::NotAdmitted`, through the core).
pub(crate) struct ClassAtJournal;

impl ClassAtJournal {
    pub(crate) fn set() -> ClassAtJournalGuard {
        ClassAtJournalGuard {
            prev: CLASS_AT_JOURNAL.with(|c| c.replace(true)),
        }
    }

    pub(crate) fn active() -> bool {
        CLASS_AT_JOURNAL.with(|c| c.get())
    }
}

pub(crate) struct ClassAtJournalGuard {
    prev: bool,
}

impl Drop for ClassAtJournalGuard {
    fn drop(&mut self) {
        CLASS_AT_JOURNAL.with(|c| c.set(self.prev));
    }
}

impl Drop for PendingClassGuard {
    fn drop(&mut self) {
        PENDING_CLASS.with(|c| c.set(self.prev));
        PENDING_STREAM_VERSION.with(|c| c.set(self.prev_stream));
    }
}

/// The last journal transaction `Meta::finish_local` wrote on this thread:
/// its first and last journal seq and the class it carries. The FUSE fast
/// path reads it right after its op executed (same thread), so that the
/// acknowledgement waits for the op's own row — not for the journal's tip,
/// which rows journaled meanwhile by other threads move — and by the row's
/// own class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JournaledRow {
    pub first: u64,
    pub last: u64,
    pub class: crate::store::local::RowCommit,
    /// The holder epoch the row was journaled in.
    pub epoch: u64,
}

/// Forget the last journaled row of this thread (before an execution whose
/// row is to be read after it).
pub fn clear_last_journaled() {
    LAST_JOURNALED.with(|c| c.set(None));
}

/// The last row journaled on this thread since [`clear_last_journaled`]
/// (taken: a second call returns `None`).
pub fn take_last_journaled() -> Option<JournaledRow> {
    LAST_JOURNALED.with(|c| c.take())
}

pub(crate) fn note_journaled(row: JournaledRow) {
    LAST_JOURNALED.with(|c| c.set(Some(row)));
}

thread_local! {
    static PENDING_LOCK_TAG: std::cell::RefCell<Option<(crate::locks::LockTag, constellation_types::clock::Now)>> =
        const { std::cell::RefCell::new(None) };
    /// The tags [`PendingLockTag::check_at_write`] pinned on this thread
    /// (one per transaction of the op), unpinned by the guard's drop.
    static PINNED_LOCK_TAGS: std::cell::RefCell<Vec<crate::locks::LockTag>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Plan 30 §M14 phase 2: the fencing token of the op whose transaction is
/// being journaled on this thread, for its `journal_tx` row
/// (`JournalTx::lock_tag`): a replay after a deposition carries it. Same
/// thread-local scoping as [`PendingLocalOp`]. Set by
/// `mutate::execute_tagged` and by [`crate::Meta::with_lock_tag`] (the
/// holder's own manifest commit, which has no op).
///
/// F1: the op's transaction checks it again once it holds the store's
/// writer lock ([`Self::check_at_write`], from `Meta::begin_local`), and
/// the guard keeps the grants pinned until the op is over.
pub(crate) struct PendingLockTag;

impl PendingLockTag {
    /// `checked`: the clock the check before the op read (the
    /// write-time check's fallback while its table has no clock).
    pub(crate) fn set<'a>(
        tag: &crate::locks::LockTag,
        checked: constellation_types::clock::Now,
        locks: &'a crate::locks::LockTables,
    ) -> PendingLockTagGuard<'a> {
        if !tag.is_empty() {
            PENDING_LOCK_TAG.with(|c| *c.borrow_mut() = Some((tag.clone(), checked)));
        }
        PendingLockTagGuard { locks }
    }

    /// The pending tag, for the `journal_tx` row of each of the op's
    /// transactions. Not taken: every transaction of the op (one today) is
    /// checked at the write, pinned and recorded with it, until the guard
    /// drops.
    pub(crate) fn current() -> Option<crate::locks::LockTag> {
        PENDING_LOCK_TAG.with(|c| c.borrow().as_ref().map(|(tag, _)| tag.clone()))
    }

    /// F1: the token at the write. Called by a transaction that holds the
    /// store's writer lock and has written nothing yet: refused
    /// (`LockLapsed`, the transaction is dropped unwritten) when a grant
    /// the pending tag names is no longer live on `locks`'s clock now;
    /// otherwise its grants stay pinned until the guard drops
    /// (`LockTables::check_tag_at_write`). Nothing pending: nothing to do.
    pub(crate) fn check_at_write(locks: &crate::locks::LockTables) -> Result<(), MetaError> {
        let pending = PENDING_LOCK_TAG.with(|c| c.borrow().clone());
        let Some((tag, checked)) = pending else {
            return Ok(());
        };
        #[cfg(any(test, feature = "test-util"))]
        if !write_check_hook::fire(write_check_hook::At::Check) {
            return Err(MetaError::NotAdmitted);
        }
        if !locks.checks_at_write() {
            return Ok(());
        }
        locks
            .check_tag_at_write(&tag, checked)
            .map_err(|_| MetaError::LockLapsed)?;
        PINNED_LOCK_TAGS.with(|c| c.borrow_mut().push(tag));
        #[cfg(any(test, feature = "test-util"))]
        if !write_check_hook::fire(write_check_hook::At::Pinned) {
            return Err(MetaError::NotAdmitted);
        }
        Ok(())
    }
}

pub(crate) struct PendingLockTagGuard<'a> {
    locks: &'a crate::locks::LockTables,
}

impl Drop for PendingLockTagGuard<'_> {
    fn drop(&mut self) {
        PENDING_LOCK_TAG.with(|c| *c.borrow_mut() = None);
        let pinned = PINNED_LOCK_TAGS.with(|c| std::mem::take(&mut *c.borrow_mut()));
        for tag in &pinned {
            self.locks.unpin(tag);
        }
    }
}

/// Tests only (`test-util`): a hook run on the thread of a transaction
/// that holds the writer lock, right before it checks its op's fencing
/// token at the write (`At::Check`) and right after the check passed and
/// pinned the grants (`At::Pinned`): `mutate`'s F1 tests, and the
/// simulation's `WriterLockHold`, which parks a write there, pinned,
/// as a slow commit would keep it.
#[cfg(any(test, feature = "test-util"))]
pub mod write_check_hook {
    use std::cell::RefCell;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum At {
        /// The transaction has the lock, and nothing is judged yet.
        Locked,
        Check,
        Pinned,
        /// A delegate's row has its commit rule and is not committed yet.
        Classed,
    }

    /// `false` abandons the transaction unwritten (`NotAdmitted`): its
    /// node died while the write was parked.
    type Hook = Box<dyn FnMut(At) -> bool>;

    thread_local! {
        static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
    }

    /// Install (or, `None`, remove) this thread's hook.
    pub fn set(hook: Option<Hook>) {
        HOOK.with(|h| *h.borrow_mut() = hook);
    }

    pub(crate) fn fire(at: At) -> bool {
        let hook = HOOK.with(|h| h.borrow_mut().take());
        let Some(mut hook) = hook else {
            return true;
        };
        let go = hook(at);
        HOOK.with(|h| *h.borrow_mut() = Some(hook));
        go
    }
}

/// What admitted a write that this node journals without its authority core: the
/// lease of one tenure, or a delegation. The write may wait for the store's writer lock
/// long enough for that to end, so it is judged again under the lock
/// ([`Meta::begin_local`]): refused there (`MetaError::NotAdmitted`, nothing written),
/// it goes through the core, as one refused at admission does.
pub struct WriteAdmission {
    /// The lease's epoch. A later tenure of this node did not admit the write.
    epoch: Option<u64>,
    still: Box<dyn Fn() -> bool>,
}

impl WriteAdmission {
    pub fn lease(epoch: u64, still: Box<dyn Fn() -> bool>) -> WriteAdmission {
        let epoch = Some(epoch);
        WriteAdmission { epoch, still }
    }

    /// (A generation is one tenure's already: `Meta::begin_local` asks whether it ended.)
    pub fn delegation(still: Box<dyn Fn() -> bool>) -> WriteAdmission {
        WriteAdmission { epoch: None, still }
    }
}

thread_local! {
    static PENDING_ADMISSION: std::cell::RefCell<Option<WriteAdmission>> =
        const { std::cell::RefCell::new(None) };
}

/// The [`WriteAdmission`] of the write that this thread executes.
pub(crate) struct PendingAdmission;

impl PendingAdmission {
    pub(crate) fn set(admission: WriteAdmission) -> PendingAdmissionGuard {
        PENDING_ADMISSION.with(|c| *c.borrow_mut() = Some(admission));
        PendingAdmissionGuard
    }

    /// Under the writer lock, for a write that gets a row of `epoch` (`None`: a
    /// delegation's row, or a store that no core leads).
    pub(crate) fn check_at_write(epoch: Option<u64>) -> Result<(), MetaError> {
        let admitted = PENDING_ADMISSION.with(|c| {
            let admission = c.borrow();
            if epoch == Some(0) && admission.is_none() {
                tracing::warn!("refused a write that nothing admitted: this node has no lease");
            }
            let of_tenure =
                |a: &WriteAdmission| epoch.is_none() || a.epoch.is_none_or(|e| epoch == Some(e));
            epoch != Some(0)
                && admission
                    .as_ref()
                    .is_none_or(|a| (a.still)() && of_tenure(a))
        });
        if admitted {
            Ok(())
        } else {
            Err(MetaError::NotAdmitted)
        }
    }
}

/// Run `write`, which journals on this thread, under `admission`.
pub fn with_admission<T>(admission: WriteAdmission, write: impl FnOnce() -> T) -> T {
    let _admission = PendingAdmission::set(admission);
    write()
}

pub(crate) struct PendingAdmissionGuard;

impl Drop for PendingAdmissionGuard {
    fn drop(&mut self) {
        PENDING_ADMISSION.with(|c| *c.borrow_mut() = None);
    }
}

thread_local! {
    static PENDING_OBSERVED: std::cell::RefCell<Option<Vec<Vec<u8>>>> = const { std::cell::RefCell::new(None) };
}

/// Fix "capture under an epoch hold": the `ns` keys a transaction that
/// writes nothing *observed* — a refusal's op looked at its names and
/// inodes and was refused because of what it found. Recorded in its
/// `journal_tx` row (`JournalTx::observed`) so the ship plan keeps it
/// behind a deferred or held transaction that touched them: shipped
/// ahead, the log carried a refusal its own prefix could not explain
/// (flex-crash seed 481: `rename f2 f3` refused `ENOENT` at a log
/// position where `f2` existed, the rename that took it away deferred
/// behind a departed member's chunk). Same thread-local scoping as
/// [`PendingLocalOp`]; never an op to replay.
pub(crate) struct PendingObserved;

impl PendingObserved {
    pub(crate) fn set(keys: Vec<Vec<u8>>) -> PendingObservedGuard {
        PENDING_OBSERVED.with(|c| *c.borrow_mut() = Some(keys));
        PendingObservedGuard
    }

    pub(crate) fn take() -> Option<Vec<Vec<u8>>> {
        PENDING_OBSERVED.with(|c| c.borrow_mut().take())
    }
}

pub(crate) struct PendingObservedGuard;

impl Drop for PendingObservedGuard {
    fn drop(&mut self) {
        PENDING_OBSERVED.with(|c| *c.borrow_mut() = None);
    }
}

thread_local! {
    static PENDING_DELEGATE: std::cell::Cell<Option<PendingDelegate>> = const { std::cell::Cell::new(None) };
}

/// Plan 30 §M11: the delegation generation the transaction being
/// journaled belongs to — executed here as the delegate (`idx: None`:
/// the next index of the generation is assigned in `finish_local`) or
/// appended here as the root (`idx: Some(..)`: the delegate's index) —
/// and the `deps` it carries. Same thread-local scoping as
/// [`PendingLocalOp`].
#[derive(Clone, Copy, Debug)]
pub(crate) struct PendingDelegate {
    pub gen: u64,
    pub idx: Option<u64>,
    pub deps: crate::session::Position,
    /// ADR-59 part B (a stream holder's drop): `idx` is this node's own
    /// position for the row, not a root's append of another node's row.
    pub own: bool,
    /// The row is a release record only: it executes no op, so the gate
    /// fence of `Meta::begin_local` lets it by. Private: only
    /// [`PendingDelegate::set_release`] sets it, and only after checking
    /// the records, so no caller can mark a row that carries an op.
    release_only: bool,
    /// The row runs no op (a refusal, a cut, an `Unvouched`), so it rests on nothing
    /// (`Meta::check_stream_premise_at_write`); the gate fence holds for it.
    /// Private, as `release_only`: [`PendingDelegate::set_without_op`].
    without_op: bool,
}

impl PendingDelegate {
    pub(crate) fn set(
        gen: u64,
        idx: Option<u64>,
        deps: crate::session::Position,
    ) -> PendingDelegateGuard {
        PENDING_DELEGATE.with(|c| {
            c.set(Some(PendingDelegate {
                gen,
                idx,
                deps,
                own: false,
                release_only: false,
                without_op: false,
            }))
        });
        PendingDelegateGuard
    }

    /// [`Self::set`] for this node's own row of the stream that runs no op:
    /// a refusal, a cut, or that a trimmed request is not run again.
    pub(crate) fn set_without_op(gen: u64, deps: crate::session::Position) -> PendingDelegateGuard {
        PENDING_DELEGATE.with(|c| {
            c.set(Some(PendingDelegate {
                gen,
                idx: None,
                deps,
                own: false,
                release_only: false,
                without_op: true,
            }))
        });
        PendingDelegateGuard
    }

    pub(crate) fn runs_no_op(&self) -> bool {
        self.without_op
    }

    /// Whether the row carries release records only (see
    /// [`Self::set_release`]).
    pub(crate) fn is_release_only(&self) -> bool {
        self.release_only
    }

    /// Like [`Self::set`] for a row of release records only, the one write
    /// the gate fence lets through on an ended generation.
    ///
    /// # Errors
    /// `MetaError::Invalid` when `records` is empty or holds anything but
    /// `StreamReleased` / `SubtreeReleased`; nothing is set then.
    pub(crate) fn set_release(
        gen: u64,
        deps: crate::session::Position,
        records: &[crate::record::LogRecord],
    ) -> Result<PendingDelegateGuard, MetaError> {
        use crate::record::LogRecord;
        if records.is_empty()
            || !records.iter().all(|r| {
                matches!(
                    r,
                    LogRecord::StreamReleased { .. } | LogRecord::SubtreeReleased { .. }
                )
            })
        {
            return Err(MetaError::Invalid(
                "a delegate's release row carries release records only".into(),
            ));
        }
        PENDING_DELEGATE.with(|c| {
            c.set(Some(PendingDelegate {
                gen,
                idx: None,
                deps,
                own: false,
                release_only: true,
                without_op: true,
            }))
        });
        Ok(PendingDelegateGuard)
    }

    /// ADR-59 part B: the holder of stream `gen` journals its own row at
    /// `idx`, a position it assigned before (a drop's record takes the
    /// seed's): not an append, and the stream's counter is not raised.
    pub(crate) fn set_own_at(
        gen: u64,
        idx: u64,
        deps: crate::session::Position,
    ) -> PendingDelegateGuard {
        PENDING_DELEGATE.with(|c| {
            c.set(Some(PendingDelegate {
                gen,
                idx: Some(idx),
                deps,
                own: true,
                release_only: false,
                without_op: false,
            }))
        });
        PendingDelegateGuard
    }

    pub(crate) fn peek() -> Option<PendingDelegate> {
        PENDING_DELEGATE.with(|c| c.get())
    }

    pub(crate) fn take() -> Option<PendingDelegate> {
        PENDING_DELEGATE.with(|c| c.take())
    }
}

pub(crate) struct PendingDelegateGuard;

impl Drop for PendingDelegateGuard {
    fn drop(&mut self) {
        PENDING_DELEGATE.with(|c| c.set(None));
    }
}

thread_local! {
    static PENDING_OWN_CUT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// Plan 46 M1.3 step 15b (ADR-64): the generation whose `ReleaseCut` row the
/// transaction being journaled is this node's own, as the stream's holder
/// ([`crate::Meta::delegate_cut`]). The apply of the record then writes the
/// node-local `deleg_own_cut` key in the same transaction. Set only there:
/// every other apply of a `ReleaseCut` (the root's append, a replica's log
/// apply) leaves the key alone. Same thread-local scoping as
/// [`PendingDelegate`].
pub(crate) struct PendingOwnCut;

impl PendingOwnCut {
    pub(crate) fn set(gen: u64) -> PendingOwnCutGuard {
        PENDING_OWN_CUT.with(|c| c.set(Some(gen)));
        PendingOwnCutGuard
    }

    pub(crate) fn peek() -> Option<u64> {
        PENDING_OWN_CUT.with(|c| c.get())
    }
}

pub(crate) struct PendingOwnCutGuard;

impl Drop for PendingOwnCutGuard {
    fn drop(&mut self) {
        PENDING_OWN_CUT.with(|c| c.set(None));
    }
}

thread_local! {
    static PENDING_OWN_RELEASE: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
}

/// WP6.2b: the generation whose whole release (`StreamReleased`) the
/// transaction being journaled is this node's own, as the stream's holder
/// ([`crate::Meta::delegate_release`]); the apply writes the node-local
/// released-whole mark in the same transaction. Scoped as [`PendingOwnCut`].
pub(crate) struct PendingOwnRelease;

impl PendingOwnRelease {
    pub(crate) fn set(gen: u64) -> PendingOwnReleaseGuard {
        PENDING_OWN_RELEASE.with(|c| c.set(Some(gen)));
        PendingOwnReleaseGuard
    }

    pub(crate) fn peek() -> Option<u64> {
        PENDING_OWN_RELEASE.with(|c| c.get())
    }
}

pub(crate) struct PendingOwnReleaseGuard;

impl Drop for PendingOwnReleaseGuard {
    fn drop(&mut self) {
        PENDING_OWN_RELEASE.with(|c| c.set(None));
    }
}

/// The rid `mutate::execute` is completing, visible only to the thread
/// running it.
///
/// Every `Meta` mutating method opens, fills and commits its fjall write
/// transaction synchronously on the calling thread, so a thread-local set
/// for the duration of one `execute` call reaches exactly that op's
/// transaction and nothing else: a snapshot, bootstrap or atime write
/// appending to the journal on another thread at the same moment cannot
/// take it. The guard clears it on drop, so an error or early return never
/// leaks a rid into the next call on this thread.
pub(crate) struct PendingCompletion;

impl PendingCompletion {
    pub(crate) fn set(
        rid: Option<Rid>,
        positions: &std::sync::Arc<crate::store::RecentPositions>,
    ) -> PendingCompletionGuard {
        PENDING_COMPLETION.with(|c| c.set(rid));
        PENDING_POSITIONS.with(|p| *p.borrow_mut() = rid.map(|_| positions.clone()));
        PendingCompletionGuard
    }

    /// The completion just written for `rid` sits at `position`.
    fn note_position(rid: Rid, position: u64) {
        PENDING_POSITIONS.with(|p| {
            if let Some(positions) = p.borrow().as_ref() {
                positions.note(rid, position);
            }
        });
    }

    pub(crate) fn take() -> Option<Rid> {
        PENDING_COMPLETION.with(|c| c.take())
    }
}

pub(crate) struct PendingCompletionGuard;

thread_local! {
    static OWN_ROWS: std::cell::RefCell<Option<Vec<(u64, LogRecord)>>> =
        const { std::cell::RefCell::new(None) };
}

/// The journal rows `mutate::execute`'s op wrote, collected by
/// [`append_tx`] (and [`append_completion_tx`]) on the executing thread —
/// the op's outcome.
///
/// The outcome used to be every row above the journal tip read before
/// the op ran: a window over the shared journal, not the op's
/// transaction. Another thread's journal write committing inside it (the
/// holder's own client's op, a snapshot row) rode a forwarded op's reply
/// into the requester's shadow under the requester's rid, and a row
/// acknowledged by a ship meanwhile was missing from it. Same
/// thread-local scoping as [`PendingCompletion`], for the same reason: the
/// op's transaction runs on this call stack, and no other writer's does.
/// Every op is one transaction that commits right after its last append
/// or fails the op, so the collected rows are exactly what it committed.
pub(crate) struct OwnRows;

impl OwnRows {
    /// Not reentrant: a nested `collect` would overwrite the outer list
    /// and its guard's drop would disarm the outer one.
    pub(crate) fn collect() -> OwnRowsGuard {
        OWN_ROWS.with(|c| {
            let mut rows = c.borrow_mut();
            debug_assert!(rows.is_none(), "OwnRows::collect nested on one thread");
            *rows = Some(Vec::new());
        });
        OwnRowsGuard
    }

    fn note(seq: u64, record: &LogRecord) {
        OWN_ROWS.with(|c| {
            if let Some(rows) = c.borrow_mut().as_mut() {
                rows.push((seq, record.clone()));
            }
        });
    }
}

thread_local! {
    static RUNS_AGAIN: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static COMPLETES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static OWN_RID: std::cell::Cell<Option<Rid>> = const { std::cell::Cell::new(None) };
    static NAMING_ROWS: std::cell::RefCell<Vec<u64>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Whether the local transaction open on this thread can run again
/// (`spec::runs_again`) and has completed no rid: `Meta::finish_local` gives it
/// one.
pub(crate) struct OwnRid;

impl OwnRid {
    /// `own`: the rid for a transaction that no op gave one.
    pub(crate) fn begin(own: Option<Rid>) {
        RUNS_AGAIN.with(|c| c.set(false));
        COMPLETES.with(|c| c.set(false));
        OWN_RID.with(|c| c.set(own));
    }

    /// The rid that the transaction has to complete yet.
    pub(crate) fn owed() -> Option<Rid> {
        let owes = RUNS_AGAIN.with(std::cell::Cell::get) && !COMPLETES.with(std::cell::Cell::get);
        OWN_RID.with(std::cell::Cell::take).filter(|_| owes)
    }
}

/// The rows of the local transaction open on this thread that name chunks
/// ([`LogRecord::manifests`]): `Meta::finish_local` has their chunks held in
/// the cache (`store::ship_gate`). Emptied when a transaction begins, so what
/// a dropped one left counts for none.
pub(crate) struct NamingRows;

impl NamingRows {
    pub(crate) fn begin() {
        NAMING_ROWS.with(|rows| rows.borrow_mut().clear());
    }

    fn note(seq: u64, record: &LogRecord) {
        if record.manifests().next().is_some() {
            NAMING_ROWS.with(|rows| rows.borrow_mut().push(seq));
        }
    }

    pub(crate) fn take() -> Vec<u64> {
        NAMING_ROWS.with(|rows| std::mem::take(&mut *rows.borrow_mut()))
    }
}

pub(crate) struct OwnRowsGuard;

impl OwnRowsGuard {
    /// The rows collected so far, in journal order.
    pub(crate) fn take(&self) -> Vec<(u64, LogRecord)> {
        OWN_ROWS.with(|c| {
            c.borrow_mut()
                .as_mut()
                .map(std::mem::take)
                .unwrap_or_default()
        })
    }
}

impl Drop for OwnRowsGuard {
    fn drop(&mut self) {
        OWN_ROWS.with(|c| *c.borrow_mut() = None);
    }
}

thread_local! {
    static PENDING_INBOX_ACK: std::cell::Cell<Option<crate::store::inbox::InboxAck>> =
        const { std::cell::Cell::new(None) };
}

/// Plan 30 §M13: the inbox position whose outcome the transaction being
/// written on this thread decides. Set by the holder's inbox executor
/// around `execute` (or around a refusal/skip transaction) and taken by
/// the first `append_tx` of that transaction, which appends
/// `LogRecord::InboxAck` right after the op's `Completed` and advances
/// the node-local watermark — atomic with the outcome, for the same
/// reason `PendingCompletion` is a thread-local: no rid or position
/// parameter threaded through every mutating method.
pub(crate) struct PendingInboxAck;

impl PendingInboxAck {
    pub(crate) fn set(ack: crate::store::inbox::InboxAck) -> PendingInboxAckGuard {
        PENDING_INBOX_ACK.with(|c| c.set(Some(ack)));
        PendingInboxAckGuard
    }

    pub(crate) fn take() -> Option<crate::store::inbox::InboxAck> {
        PENDING_INBOX_ACK.with(|c| c.take())
    }
}

pub(crate) struct PendingInboxAckGuard;

impl Drop for PendingInboxAckGuard {
    fn drop(&mut self) {
        PENDING_INBOX_ACK.with(|c| c.set(None));
    }
}

impl Drop for PendingCompletionGuard {
    fn drop(&mut self) {
        PENDING_COMPLETION.with(|c| c.set(None));
        PENDING_POSITIONS.with(|p| *p.borrow_mut() = None);
    }
}

/// `local`: this, then a journal seq: a `TailOf` row of this node's journal,
/// of which nothing is noted yet. What it says of the log is true once it has
/// shipped, and is noted then (`member::note_shipped_tails_tx`), as every
/// replica that applies the segment does.
pub(crate) const TAIL_UNNOTED: &str = "tail_unnoted:";

pub(crate) fn tail_unnoted_key(seq: u64) -> String {
    format!("{TAIL_UNNOTED}{seq:020}")
}

/// `local`: this, then a journal seq (big endian): a `DropHeld` row of this
/// node's journal, whoever decided the drop (a root appends those of a
/// stream's holder). Written and removed in the transactions that write and
/// remove the row, so a restart or a rebuild finds the two in step. What the
/// record names is retired once the row ships ([`Meta::note_shipped_drops_tx`]).
pub(crate) const DROP_ROW: &[u8] = b"drop_row:";

pub(crate) fn drop_row_key(seq: u64) -> Vec<u8> {
    [DROP_ROW, &seq_key(seq)].concat()
}

/// Append `record` under a fresh seq, in the caller's write transaction.
///
/// Plan 30 §M2: if `execute` (`mutate.rs`) has a rid pending completion
/// on this thread (see [`PendingCompletion`]), the *first* call to `append_tx`
/// within it also appends `LogRecord::Completed { rid }` under its own
/// fresh seq and writes `rid -> position` into `completed` — all before
/// this same transaction commits, so an op's own record(s) and its
/// completion marker are atomic: either both are durable or neither is.
/// `pending` is taken (cleared) on first use, so a method that calls
/// `append_tx` more than once per transaction (e.g. `publish_file`,
/// which appends three records) only completes the op once. See
/// [`PendingCompletion`] for why a thread-local is safe here rather than
/// threading a rid through every mutating method.
#[allow(clippy::too_many_arguments)]
pub(crate) fn append_tx(
    tx: &mut SingleWriterWriteTx,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    completed: &crate::store::facts::Completed,
    record: &LogRecord,
) -> Result<u64, MetaError> {
    let seq = next_seq_tx(tx, local)?;
    tx.insert(journal, seq_key(seq), record.to_postcard()?);
    OwnRows::note(seq, record);
    NamingRows::note(seq, record);
    if crate::store::spec::runs_again(record) {
        RUNS_AGAIN.with(|c| c.set(true));
    }
    if matches!(record, LogRecord::TailOf { .. }) {
        crate::store::kv_set_tx(tx, local, &tail_unnoted_key(seq), "");
    }
    if matches!(record, LogRecord::DelegateNodeEnded { .. }) {
        // WP6.2b: counted until its row is acked or stranded
        // (`Meta::clear_marks_of_shipped_ends_tx`).
        crate::store::counter_add_tx(tx, local, crate::store::KV_DELEGATE_ENDS_UNACKED, 1)?;
    }
    if matches!(record, LogRecord::InboxAck { .. }) {
        note_ack_journaled_tx(tx, local)?;
    }
    if matches!(record, LogRecord::DropHeld { .. }) {
        tx.insert(local, drop_row_key(seq), Vec::new());
    }
    if let LogRecord::Unvouched { rid } = record {
        crate::store::trims::note_unvouched_journaled_tx(tx, local, *rid, seq)?;
    }
    if let Some(rid) = PendingCompletion::take() {
        let cseq = next_seq_tx(tx, local)?;
        let completed_row = LogRecord::Completed { rid };
        tx.insert(journal, seq_key(cseq), completed_row.to_postcard()?);
        OwnRows::note(cseq, &completed_row);
        COMPLETES.with(|c| c.set(true));
        let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
        completed.put(tx, rid, Meta::encode_completed_row(cseq, now_ms, local));
        PendingCompletion::note_position(rid, cseq);
    }
    // Plan 30 §M13: the inbox position this transaction answers, right
    // behind the completion. (The watermark is the log's: it moves when the
    // row ships.)
    if let Some(ack) = PendingInboxAck::take() {
        let aseq = next_seq_tx(tx, local)?;
        let ack_row = ack.record();
        tx.insert(journal, seq_key(aseq), ack_row.to_postcard()?);
        OwnRows::note(aseq, &ack_row);
        note_ack_journaled_tx(tx, local)?;
    }
    Ok(seq)
}

/// Plan 30 §M9: a `Completed { rid }` row on its own (a re-applied
/// transaction none of whose records took effect any more, or the no-op
/// replay of a folded truncate's rid). Inside an inbox execution, the
/// position it answers rides behind it, as in [`append_tx`].
pub(crate) fn append_completion_tx(
    tx: &mut SingleWriterWriteTx,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    completed: &crate::store::facts::Completed,
    positions: &crate::store::RecentPositions,
    rid: Rid,
) -> Result<u64, MetaError> {
    let cseq = next_seq_tx(tx, local)?;
    let completed_row = LogRecord::Completed { rid };
    tx.insert(journal, seq_key(cseq), completed_row.to_postcard()?);
    OwnRows::note(cseq, &completed_row);
    COMPLETES.with(|c| c.set(true));
    let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
    completed.put(tx, rid, Meta::encode_completed_row(cseq, now_ms, local));
    positions.note(rid, cseq);
    if let Some(ack) = PendingInboxAck::take() {
        let aseq = next_seq_tx(tx, local)?;
        let ack_row = ack.record();
        tx.insert(journal, seq_key(aseq), ack_row.to_postcard()?);
        OwnRows::note(aseq, &ack_row);
        note_ack_journaled_tx(tx, local)?;
    }
    Ok(cseq)
}

pub(crate) fn decode_row(k: &[u8], v: &[u8]) -> Result<(u64, LogRecord), MetaError> {
    let seq = u64::from_be_bytes(
        k.try_into()
            .map_err(|_| MetaError::Invalid("journal key".into()))?,
    );
    Ok((seq, LogRecord::from_postcard(v)?))
}

/// Plan 30 §M3b: every journal row at or below this is deleted (see
/// `store::KV_JOURNAL_ACKED`). Scans start after it: the LSM keeps the
/// shipped history's tombstones until compaction, and walking them from
/// the start of the keyspace on every round cost time proportional to
/// everything ever shipped, not to the backlog.
pub(crate) fn acked_watermark(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    crate::store::counter_get(r, local, crate::store::KV_JOURNAL_ACKED)
}

fn note_acked_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    upto: u64,
) -> Result<(), MetaError> {
    // Never past the last seq handed out: an "ack everything" caller may
    // pass `u64::MAX`, and a row appended later must still be above it.
    let upto = upto.min(peek_next_seq(&*tx, local)?.saturating_sub(1));
    if upto > acked_watermark(tx, local)? {
        crate::store::counter_set_tx(tx, local, crate::store::KV_JOURNAL_ACKED, upto);
    }
    Ok(())
}

pub(crate) fn take(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    max: usize,
) -> Result<Vec<(u64, LogRecord)>, MetaError> {
    let from = acked_watermark(r, local)?.saturating_add(1);
    let mut out = Vec::new();
    for guard in r.range(journal, seq_key(from)..) {
        if out.len() >= max {
            break;
        }
        let (k, v) = guard.into_inner()?;
        out.push(decode_row(&k, &v)?);
    }
    Ok(out)
}

pub(crate) fn peek_after(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    after_seq: u64,
) -> Result<Vec<(u64, LogRecord)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.range(journal, seq_key(after_seq + 1)..) {
        let (k, v) = guard.into_inner()?;
        out.push(decode_row(&k, &v)?);
    }
    Ok(out)
}

/// The highest row still in the journal (0 when it is empty).
///
/// Bounded below by the acked watermark: an unbounded `last_key_value`
/// walks backwards through every tombstone an acked row left in the
/// memtable before it finds a live row — or finds none, once everything
/// shipped. A holder that ships promptly (plan 30 §M9: a backup, a
/// stream-ahead every few milliseconds) keeps its journal empty most of
/// the time, and paid 3–6 ms per forwarded op for that walk (round 2).
/// Rows at or below the watermark are deleted, so the reverse walk
/// starts above it and crosses only a stranding's tombstones.
pub(crate) fn max_seq(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let from = acked_watermark(r, local)?.saturating_add(1);
    match r.range(journal, seq_key(from)..).next_back() {
        Some(guard) => {
            let k = guard.key()?;
            Ok(u64::from_be_bytes(
                k.as_ref()
                    .try_into()
                    .map_err(|_| MetaError::Invalid("journal key".into()))?,
            ))
        }
        None => Ok(0),
    }
}

/// Whether any row at or below journal seq `upto` is still in the
/// journal — unshipped, or held back (plan 30 §M4). A barrier waits for
/// this to turn false: the rows journaled before it, not the whole
/// journal, which a busy writer never empties. One seek above the acked
/// watermark (see [`acked_watermark`]).
pub(crate) fn any_through(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    upto: u64,
) -> Result<bool, MetaError> {
    let from = acked_watermark(r, local)?.saturating_add(1);
    if from > upto {
        return Ok(false);
    }
    match r.range(journal, seq_key(from)..=seq_key(upto)).next() {
        Some(guard) => {
            guard.key()?;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// Rows still in the journal: proportional to the backlog (see
/// [`acked_watermark`]).
pub(crate) fn len(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let from = acked_watermark(r, local)?.saturating_add(1);
    let mut n = 0u64;
    for guard in r.range(journal, seq_key(from)..) {
        guard.key()?;
        #[cfg(any(test, feature = "test-util"))]
        ROWS_COUNTED.with(|c| c.set(c.get() + 1));
        n += 1;
    }
    Ok(n)
}

/// Whether the journal holds no row: one seek above the acked watermark
/// (see [`acked_watermark`]), where [`len`] walks the whole backlog. A
/// ship's acknowledgement asks it under the store's writer lock
/// (`Meta::ack_journal_rows_at`), and the ack leaves the watermark just
/// below the oldest row still here (`watermark_after`), so the seek lands
/// on that row.
pub(crate) fn is_empty(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
) -> Result<bool, MetaError> {
    let from = acked_watermark(r, local)?.saturating_add(1);
    match r.range(journal, seq_key(from)..).next() {
        Some(guard) => {
            guard.key()?;
            #[cfg(any(test, feature = "test-util"))]
            ROWS_COUNTED.with(|c| c.set(c.get() + 1));
            Ok(false)
        }
        None => Ok(true),
    }
}

// Tests: the journal rows `len` and `is_empty` stepped over on this thread
// (what a question about the journal costs).
#[cfg(any(test, feature = "test-util"))]
thread_local! {
    pub(crate) static ROWS_COUNTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Remove every journal row up to `upto_seq` (the `MetaStore::ack_journal`
/// path: fsck, tests, a holder draining its journal).
///
/// WP6.2b: an own `DelegateNodeEnded` leaving here leaves the count of ends
/// journaled and not acked (`KV_DELEGATE_ENDS_UNACKED`) and clears its mark,
/// as the ack of a shipped row does ([`Meta::clear_marks_of_shipped_ends_tx`]):
/// the rows are read only while the count is above 0, and before they are
/// removed. Without it the count stayed up for good and every ship decoded
/// its rows.
pub(crate) fn ack_upto(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    upto_seq: u64,
) -> Result<(), MetaError> {
    let from = acked_watermark(tx, &meta.local)?.saturating_add(1);
    let keys: Vec<Vec<u8>> = tx
        .range(&meta.journal_ks, seq_key(from)..=seq_key(upto_seq))
        .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
        .collect::<Result<_, _>>()?;
    let seqs = keys
        .iter()
        .map(|k| {
            k.as_slice()
                .try_into()
                .map(u64::from_be_bytes)
                .map_err(|_| MetaError::Invalid("journal key".into()))
        })
        .collect::<Result<Vec<u64>, _>>()?;
    // (Each reads the rows only while one of its kind is in the journal.)
    meta.clear_marks_of_shipped_ends_tx(tx, &seqs)?;
    meta.note_shipped_inbox_acks_tx(tx, &seqs)?;
    meta.note_shipped_unvouched_tx(tx, &seqs)?;
    meta.note_shipped_drops_tx(tx, &seqs)?;
    meta.note_shipped_taken_back_tx(tx, &seqs)?;
    meta.note_shipped_refusals_tx(tx, &seqs)?;
    for k in keys {
        tx.remove(&meta.journal_ks, k);
    }
    note_acked_tx(tx, &meta.local, upto_seq)
}

/// Remove the shipped rows `seqs` and record the segment they shipped in
/// as applied. Plan 30 §M3b: the position advances even for an empty
/// `seqs` — a takeover's epoch-marker segment carries no journal rows but
/// is still this replica's own, applied segment.
///
/// `seqs` is usually the journal's head. Plan 30 §M4/§M7: a ship may
/// skip held-back or deferred transactions (`store::held`), leaving rows
/// below it, and ship rows above them first. The watermark is the rule
/// [`watermark_after`] states: just below the oldest row still here, so
/// every journal scan (which starts past the watermark) keeps seeing it;
/// with no row left, the last seq handed out. One seek per ack.
///
/// `changes`: whether the segment may have changed an entry of the namespace
/// ([`LogRecord::changes_an_entry`]).
pub(crate) fn ack_rows_at(
    tx: &mut SingleWriterWriteTx,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    seqs: &[u64],
    applied_seq: u64,
    changes: bool,
) -> Result<(), MetaError> {
    for seq in seqs {
        tx.remove(journal, seq_key(*seq));
    }
    if !seqs.is_empty() {
        let upto = watermark_after(&*tx, journal, local, |_| false)?;
        note_acked_tx(tx, local, upto)?;
    }
    crate::store::note_applied_seq_tx(tx, local, applied_seq, changes)
}

/// The acked watermark once the rows `leaving` names are gone: every row
/// at or below it has left the journal. Just below the oldest row still
/// here (`leaving` skipped); with none, the last seq handed out.
///
/// Chunk close-stall-followup: not the highest seq of the ship that
/// leaves it. Rows a ship skipped (deferred behind a chunk still
/// uploading) ship after the rows above them, and the ship that finally
/// carries them used to leave the watermark at its own highest row, below
/// the rows already shipped: its segment's `through` stopped there, and a
/// node that had observed the holder's position past it (a refusal's
/// reply) waited for the next segment, which came only with the next
/// write (4 s creates on AWS).
pub(crate) fn watermark_after(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    local: &SingleWriterTxKeyspace,
    leaving: impl Fn(u64) -> bool,
) -> Result<u64, MetaError> {
    let acked = acked_watermark(r, local)?;
    for guard in r.range(journal, seq_key(acked.saturating_add(1))..) {
        let k = guard.key()?;
        let seq = u64::from_be_bytes(
            k.as_ref()
                .try_into()
                .map_err(|_| MetaError::Invalid("journal key".into()))?,
        );
        if !leaving(seq) {
            return Ok(seq.saturating_sub(1).max(acked));
        }
    }
    Ok(peek_next_seq(r, local)?.saturating_sub(1).max(acked))
}

// ------------------------------------------------------------ reintegration

pub(crate) fn unmarked(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    reintegration: &SingleWriterTxKeyspace,
) -> Result<Vec<(u64, LogRecord)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.iter(journal) {
        let (k, v) = guard.into_inner()?;
        if r.get(reintegration, k.clone())?.is_some() {
            continue;
        }
        out.push(decode_row(&k, &v)?);
    }
    Ok(out)
}

pub(crate) fn unmarked_len(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    reintegration: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    Ok(unmarked(r, journal, reintegration)?.len() as u64)
}

/// Plan 29 M0a removed namespace partitions; there is exactly one
/// implicit partition (`"p0"`), so this returns `["p0"]` iff there is
/// any unmarked row, matching the old `SELECT DISTINCT part` shape.
pub(crate) fn unmarked_parts(
    r: &impl Readable,
    journal: &SingleWriterTxKeyspace,
    reintegration: &SingleWriterTxKeyspace,
) -> Result<Vec<String>, MetaError> {
    if unmarked_len(r, journal, reintegration)? > 0 {
        Ok(vec!["p0".to_string()])
    } else {
        Ok(Vec::new())
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct ReintegrationRow {
    pub disposition: String,
    pub detail: String,
}

pub(crate) fn conflict_count(
    r: &impl Readable,
    reintegration: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let mut n = 0u64;
    for guard in r.iter(reintegration) {
        let (_, v) = guard.into_inner()?;
        let row: ReintegrationRow = crate::record::from_bytes_exact(&v)?;
        if row.disposition == "conflict" {
            n += 1;
        }
    }
    Ok(n)
}

/// WP6.2b: `records` leave the journal without an ack (a strand): the
/// `DelegateNodeEnded` among them leave the count of ends not yet acked, the
/// `InboxAck` that of positions not yet shipped, and an
/// `Unvouched`, a tail or a drop they would have noted is not the log's word. (A row leaves the journal here
/// or by the two acks above, and nowhere else.)
pub(crate) fn note_rows_stranded_tx<'a>(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rows: impl IntoIterator<Item = (u64, &'a LogRecord)>,
) -> Result<(), MetaError> {
    let local = &meta.local;
    let (mut ends, mut acks) = (0, 0);
    for (seq, record) in rows {
        match record {
            LogRecord::DelegateNodeEnded { .. } => ends += 1,
            LogRecord::InboxAck { .. } => acks += 1,
            LogRecord::DropHeld { .. } => tx.remove(local, drop_row_key(seq)),
            LogRecord::Refused { .. } => {
                tx.remove(local, crate::store::inbox::refused_again_key(seq))
            }
            LogRecord::Unvouched { rid } => {
                crate::store::trims::forget_stranded_unvouched_tx(tx, meta, *rid, seq)?;
            }
            LogRecord::TailOf { .. } => tx.remove(local, tail_unnoted_key(seq)),
            _ => {}
        }
    }
    crate::store::counter_add_tx(tx, local, crate::store::KV_DELEGATE_ENDS_UNACKED, -ends)?;
    crate::store::counter_add_tx(tx, local, crate::store::KV_INBOX_ACKS_UNSHIPPED, -acks)
}

/// An `InboxAck` row was journaled: counted until it ships
/// ([`Meta::note_shipped_inbox_acks_tx`]) or is stranded.
pub(crate) fn note_ack_journaled_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
) -> Result<(), MetaError> {
    crate::store::counter_add_tx(tx, local, crate::store::KV_INBOX_ACKS_UNSHIPPED, 1)
}
