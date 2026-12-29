//! ADR-88: which outcomes this store has dropped, or never had.
//!
//! A rid without an outcome either never ran, or ran and its outcome was
//! trimmed ([`Meta::prune_completed`]). A replay of the first must run, a
//! replay of the second must not. A requester pins the rids it may still
//! replay, so no outcome of theirs is trimmed; what is here tells the two
//! apart where a floor was published without those pins (by a version before
//! them).
//!
//! The mark of a requester incarnation is the highest seq whose outcome this
//! store trimmed, moved in the transaction that trims it. A pinned rid below
//! it keeps its outcome, so the mark counts only for a rid the floor kills. A
//! store loaded from a commit without the log's facts, or written before the
//! mark, does not know what was trimmed before it: any dead rid of a requester
//! incarnation that existed then may have been. Which existed is read from the
//! mount records at the next mount ([`Meta::scope_trims`]); an incarnation
//! after them has all its outcomes in the log after the load.
//!
//! A sequencer that refuses such a rid says so in the log
//! ([`LogRecord::Unvouched`]), which is no outcome of it.

use crate::error::MetaError;
use crate::record::LogRecord;
use crate::rid::Rid;
use crate::store::{
    counter_add_tx, counter_get, journal, kv_get_tx, kv_get_u64, kv_set_tx, Meta,
    KV_UNVOUCHED_UNSHIPPED,
};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

/// What the store knows of the trims before it: [`KNOWN`], [`UNKNOWN`], or
/// [`SCOPED`]: unknown for the incarnations up to [`upto_key`]'s.
const KV_TRIMS: &str = "trims";
const KNOWN: &str = "known";
const UNKNOWN: &str = "unknown";
const SCOPED: &str = "scoped";
const UPTO_PREFIX: &str = "trims_upto:";
const MARK_PREFIX: &str = "trim_mark:";
/// A rid some sequencer refused to run again; the value is the row's journal
/// seq here, 0 once the log carried it ([`Meta::unvouched_in_log`]).
pub(crate) const UNVOUCHED_PREFIX: &str = "unvouched:";
/// The value of a row the log has.
pub(crate) const LOGGED: &str = "0";

fn mark_key(node: u64, incarnation: u32) -> String {
    format!("{MARK_PREFIX}{node:016x}:{incarnation:08x}")
}

fn upto_key(node: u64) -> String {
    format!("{UPTO_PREFIX}{node:016x}")
}

pub(crate) fn unvouched_key(rid: Rid) -> String {
    let Rid {
        node,
        incarnation,
        seq,
    } = rid;
    format!("{UNVOUCHED_PREFIX}{node:016x}:{incarnation:08x}:{seq:016x}")
}

/// [`Meta`]'s copy of [`KV_TRIMS`], so that a store that knows reads nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum TrimsKnown {
    All = 0,
    /// Of incarnations that began after the load.
    Later = 1,
    Nothing = 2,
}

impl TrimsKnown {
    fn load(meta: &Meta) -> Self {
        match meta.trims_known.load(Ordering::Acquire) {
            0 => Self::All,
            1 => Self::Later,
            _ => Self::Nothing,
        }
    }

    fn store(self, meta: &Meta) {
        meta.trims_known.store(self as u8, Ordering::Release);
    }
}

/// The highest seq a prune's batch trimmed, by requester incarnation.
#[derive(Default)]
pub(crate) struct Trimmed(BTreeMap<(u64, u32), u64>);

impl Trimmed {
    pub(crate) fn note(&mut self, completed_key: &[u8]) {
        if let Some(rid) = Rid::from_key(completed_key) {
            let top = self.0.entry((rid.node, rid.incarnation)).or_default();
            *top = rid.seq.max(*top);
        }
    }

    /// Moves the marks, in the transaction that removes the rows.
    pub(crate) fn write_tx(
        self,
        tx: &mut SingleWriterWriteTx,
        local: &SingleWriterTxKeyspace,
    ) -> Result<(), MetaError> {
        for ((node, incarnation), seq) in self.0 {
            raise_mark_tx(tx, local, &mark_key(node, incarnation), seq)?;
        }
        Ok(())
    }
}

fn raise_mark_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    key: &str,
    seq: u64,
) -> Result<(), MetaError> {
    if kv_get_u64(&*tx, local, key)?.is_none_or(|old| old < seq) {
        kv_set_tx(tx, local, key, &seq.to_string());
    }
    Ok(())
}

/// An `Unvouched` of `rid` was journaled at `seq`. A row that is here already
/// stays: it is the log's, or that of another record in the journal.
pub(crate) fn note_unvouched_journaled_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    rid: Rid,
    seq: u64,
) -> Result<(), MetaError> {
    let key = unvouched_key(rid);
    if kv_get_tx(&*tx, local, &key)?.is_none() {
        kv_set_tx(tx, local, &key, &seq.to_string());
    }
    counter_add_tx(tx, local, KV_UNVOUCHED_UNSHIPPED, 1)
}

/// The `Unvouched` row of `rid` at `seq` was stranded: the log does not have
/// it. Another one of the rid in the journal stands for it from here on.
pub(crate) fn forget_stranded_unvouched_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    seq: u64,
) -> Result<(), MetaError> {
    counter_add_tx(tx, &meta.local, KV_UNVOUCHED_UNSHIPPED, -1)?;
    let key = unvouched_key(rid);
    if kv_get_u64(&*tx, &meta.local, &key)? != Some(seq) {
        return Ok(());
    }
    let mut other = None;
    if counter_get(&*tx, &meta.local, KV_UNVOUCHED_UNSHIPPED)? > 0 {
        let record = LogRecord::Unvouched { rid }.to_postcard()?;
        for guard in tx.range(&meta.journal_ks, journal::seq_key(seq + 1)..) {
            let (k, v) = guard.into_inner()?;
            if *v == record[..] {
                other = Some(journal::decode_row(&k, &v)?.0);
                break;
            }
        }
    }
    match other {
        Some(at) => kv_set_tx(tx, &meta.local, &key, &at.to_string()),
        None => tx.remove(&meta.local, key),
    }
    Ok(())
}

impl Meta {
    /// The rows `seqs` are in the log (before they go): what the `Unvouched`
    /// among them say is the log's word, whichever record of the rid the row
    /// here stood for.
    pub(crate) fn note_shipped_unvouched_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        seqs: &[u64],
    ) -> Result<(), MetaError> {
        if counter_get(&*tx, &self.local, KV_UNVOUCHED_UNSHIPPED)? == 0 {
            return Ok(());
        }
        let mut shipped = 0;
        for seq in seqs {
            let Some(v) = tx.get(&self.journal_ks, journal::seq_key(*seq))? else {
                continue;
            };
            if let LogRecord::Unvouched { rid } = LogRecord::from_postcard(&v)? {
                kv_set_tx(tx, &self.local, &unvouched_key(rid), LOGGED);
                shipped += 1;
            }
        }
        counter_add_tx(tx, &self.local, KV_UNVOUCHED_UNSHIPPED, -shipped)
    }

    /// Reads what this store knows, at open. A store without the entry is new
    /// (it has applied and recorded nothing) or from a version before it.
    pub(crate) fn init_trims(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let known = match kv_get_tx(&tx, &self.local, KV_TRIMS)?.as_deref() {
            Some(KNOWN) => TrimsKnown::All,
            Some(SCOPED) => TrimsKnown::Later,
            Some(_) => TrimsKnown::Nothing,
            None => {
                let new = self.applied_seq_at(&tx)? == 0
                    && tx.iter(&self.completed).next().is_none()
                    && tx.iter(&self.ns).next().is_none();
                let value = if new { KNOWN } else { UNKNOWN };
                kv_set_tx(&mut tx, &self.local, KV_TRIMS, value);
                tx.commit()?;
                if new {
                    TrimsKnown::All
                } else {
                    TrimsKnown::Nothing
                }
            }
        };
        known.store(self);
        let r = self.db.read_tx();
        let any = r
            .prefix(&self.local, UNVOUCHED_PREFIX.as_bytes())
            .next()
            .is_some();
        self.any_unvouched.store(any, Ordering::Release);
        Ok(())
    }

    /// The namespace of this store comes from a commit: the outcomes before
    /// it are not here, and nothing says which there were.
    pub(crate) fn forget_trims_tx(&self, tx: &mut SingleWriterWriteTx) {
        kv_set_tx(tx, &self.local, KV_TRIMS, UNKNOWN);
        TrimsKnown::Nothing.store(self);
    }

    /// Whether this store does not know which outcomes were trimmed before
    /// it, nor of whom ([`Self::scope_trims`] is due).
    pub fn trims_unscoped(&self) -> bool {
        TrimsKnown::load(self) == TrimsKnown::Nothing
    }

    /// `existing`: the highest incarnation of each node that may have begun
    /// before this store was loaded, read after the load. What it does not
    /// know is of those only: any other began after, and what was trimmed of
    /// it was trimmed here (the marks).
    ///
    /// # Errors
    /// A store error: the store then still knows of nobody.
    pub fn scope_trims(
        &self,
        existing: impl IntoIterator<Item = (u64, u32)>,
    ) -> Result<(), MetaError> {
        if !self.trims_unscoped() {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        for (node, incarnation) in existing {
            raise_mark_tx(&mut tx, &self.local, &upto_key(node), incarnation.into())?;
        }
        kv_set_tx(&mut tx, &self.local, KV_TRIMS, SCOPED);
        tx.commit()?;
        TrimsKnown::Later.store(self);
        Ok(())
    }

    /// A rebuild adopts the position of `side`: what `side` does not know of
    /// the outcomes up to there, this store does not know either.
    pub(crate) fn carry_trims_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        side_snap: &impl Readable,
        side: &Meta,
    ) -> Result<(), MetaError> {
        match (TrimsKnown::load(side), TrimsKnown::load(self)) {
            (TrimsKnown::Nothing, _) => self.forget_trims_tx(tx),
            (TrimsKnown::Later, TrimsKnown::All) => {
                kv_set_tx(tx, &self.local, KV_TRIMS, SCOPED);
                TrimsKnown::Later.store(self);
            }
            _ => {}
        }
        for prefix in [MARK_PREFIX, UPTO_PREFIX] {
            for guard in side_snap.prefix(&side.local, prefix.as_bytes()) {
                let (k, _) = guard.into_inner()?;
                let key = std::str::from_utf8(&k)
                    .map_err(|_| MetaError::Invalid("trim mark key".into()))?;
                if let Some(seq) = kv_get_u64(side_snap, &side.local, key)? {
                    raise_mark_tx(tx, &self.local, key, seq)?;
                }
            }
        }
        for guard in side_snap.prefix(&side.local, UNVOUCHED_PREFIX.as_bytes()) {
            let (k, _) = guard.into_inner()?;
            tx.insert(&self.local, k, LOGGED);
            self.any_unvouched.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// Whether `rid` has no outcome here because it may have been trimmed: a
    /// floor killed the rid, and this store trimmed outcomes of its requester
    /// up to it or does not know what was trimmed. Such a rid may have run.
    /// So may one another sequencer said this of in the log.
    ///
    /// # Errors
    /// A read error is no answer: the caller must not run the rid.
    pub fn outcome_trimmed(&self, rid: Rid) -> Result<bool, MetaError> {
        self.outcome_trimmed_tx(&self.db.read_tx(), rid)
    }

    /// [`Self::outcome_trimmed`] as `r` has it.
    pub(crate) fn outcome_trimmed_tx(
        &self,
        r: &impl Readable,
        rid: Rid,
    ) -> Result<bool, MetaError> {
        let marked = kv_get_u64(r, &self.local, &mark_key(rid.node, rid.incarnation))?
            .is_some_and(|mark| rid.seq <= mark);
        // (`scope_trims` could put rows after this snapshot and then say that
        // they are there. It runs at the mount, before anything asks here.)
        let may_be = marked
            || match TrimsKnown::load(self) {
                TrimsKnown::All => false,
                TrimsKnown::Nothing => true,
                TrimsKnown::Later => kv_get_u64(r, &self.local, &upto_key(rid.node))?
                    .is_some_and(|upto| u64::from(rid.incarnation) <= upto),
            };
        let refused = self.any_unvouched.load(Ordering::Acquire)
            && kv_get_tx(r, &self.local, &unvouched_key(rid))?.is_some();
        if !(refused || may_be && self.rid_is_dead(rid)?) {
            return Ok(false);
        }
        Ok(self.recent_outcome(rid).is_none() && r.get(&self.completed, rid.to_key())?.is_none())
    }

    /// The log says that `rid` is not run again.
    pub(crate) fn set_unvouched_tx(&self, tx: &mut SingleWriterWriteTx, rid: Rid) {
        kv_set_tx(tx, &self.local, &unvouched_key(rid), LOGGED);
        self.any_unvouched.store(true, Ordering::Release);
    }

    /// Journals [`LogRecord::Unvouched`] for `rid`, unless a row of it is here
    /// already. A delegate arms its stream around the call
    /// ([`Self::delegate_unvouched`]).
    pub fn journal_unvouched(&self, rid: Rid) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        if kv_get_tx(&tx, &self.local, &unvouched_key(rid))?.is_some() {
            return Ok(());
        }
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_journal_fault()?;
        let local = self.begin_local(&tx)?;
        let seq = journal::next_seq_tx(&mut tx, &self.local)?;
        tx.insert(
            &self.journal_ks,
            journal::seq_key(seq),
            LogRecord::Unvouched { rid }.to_postcard()?,
        );
        note_unvouched_journaled_tx(&mut tx, &self.local, rid, seq)?;
        self.any_unvouched.store(true, Ordering::Release);
        self.finish_local(&mut tx, local)?;
        tx.commit()?;
        Ok(())
    }

    /// [`Self::journal_unvouched`] as the next transaction of delegation
    /// stream `gen`; returns the stream's index after it.
    pub fn delegate_unvouched(&self, rid: Rid, gen: u64) -> Result<u64, MetaError> {
        let _d = journal::PendingDelegate::set_without_op(gen, crate::session::Position::ZERO);
        self.journal_unvouched(rid)?;
        self.delegate_idx(gen)
    }

    /// Whether a row here, in the log or not yet, says that `rid` is not run
    /// again.
    pub fn unvouched(&self, rid: Rid) -> Result<bool, MetaError> {
        if !self.any_unvouched.load(Ordering::Acquire) {
            return Ok(false);
        }
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &unvouched_key(rid))?.is_some())
    }

    /// Whether the log up to this store's position says that `rid` is not run
    /// again: an outcome that came before that is here, so without one its
    /// requester cannot learn whether it ran.
    pub fn unvouched_in_log(&self, rid: Rid) -> Result<bool, MetaError> {
        if !self.any_unvouched.load(Ordering::Acquire) {
            return Ok(false);
        }
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &unvouched_key(rid))?.as_deref() == Some(LOGGED))
    }
}
