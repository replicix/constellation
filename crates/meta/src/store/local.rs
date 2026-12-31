//! A node's own journaled writes as speculation (plan 30 §M3b, the
//! holder side of the speculation log).
//!
//! # Why
//!
//! Every write this node journals — a holder executing its own FUSE op, a
//! peer's forwarded op, a replay after a takeover, a conflict copy — is in
//! `ns` before it is in the durable log. M3a made requester shadows
//! explicit; this module does the same for the holder's unshipped
//! journal. Two things need it:
//!
//! - **Publishing** (`cli::mtree_publish`). A commit claims to be the
//!   log-prefix state at its `applied` position. A holder's replica is that
//!   state plus its unshipped journal, so before M3b a holder either
//!   published speculation (bug B's holder side) or had to wait for an
//!   empty journal, which a busy holder rarely has. With the journal's
//!   before-images captured, the publisher substitutes each touched key's
//!   *earliest* before-image — exactly its value at the last shipped
//!   position ([`Meta::publish_basis_at`]).
//! - **Deposition.** A holder that loses its lease with an unshipped
//!   journal used to keep the journal's effects in its replica until an
//!   operator ran reintegration, which classified every record against a
//!   side replica. Now the rows are rolled back from their before-images
//!   and their ops replayed by rid through whoever holds the lease
//!   (`store::spec`'s stranding, `cli::recovery`), exactly like a stranded
//!   requester shadow.
//!
//! # Mechanism
//!
//! Every journaled write transaction brackets its `ns` writes with
//! [`Meta::begin_local`] and [`Meta::finish_local`]. `begin_local` notes
//! where the transaction's journal rows will start and, when capture
//! applies, opens a [`spec::Capture`] that every `ns` write in the
//! transaction records its before-image into (the same `ns::Dirty` funnel
//! M3a added). `finish_local` then writes, in the same transaction:
//!
//! - a `journal_tx` row keyed by the first journal seq: the last seq (so a
//!   shipped segment never splits a transaction — an op's records and its
//!   `Completed { rid }` always ship together), the epoch it ran under,
//!   the op and rid (`mutate::execute` hands them over through
//!   `journal::PendingLocalOp`), and the `spec_seq` of its before-images;
//! - with capture, a `spec` row of kind [`spec::SpecKind::Local`] holding
//!   the before-images and usage delta. Its records are not copied: they
//!   are the journal rows themselves.
//!
//! A `Local` entry retires when its journal rows ship
//! (`Meta::ack_journal_rows_at`), and strands when a segment from a later
//! epoch arrives or the node learns it was deposed.
//!
//! # When capture applies
//!
//! Capture applies when this node holds the lease (`Meta::holder_epoch`
//! is set), executes as a delegate, or the speculation log is not empty.
//! (There is no switch: the plan 30 §M3b performance-gate fallback that
//! turned it off, `CONSTELLATION_HOLDER_CAPTURE`, was removed on
//! 2026-10-31 — with it off the commit rule lost and duplicated
//! acknowledged writes.) The second arm keeps M3a's invariant
//! — while any `spec` row exists, every `ns` write is captured, so a
//! rollback can never wipe an uncaptured write — for the rare local write
//! a non-holder makes (an offline designation's `Proceed`). Such a row
//! carries epoch 0 and never strands by epoch; it only retires when it
//! ships. A write outside all three (a non-holder's, nothing speculative)
//! journals its `journal_tx` row without before-images, counted
//! (`uncaptured_tx_count`): a journal holding one is not published, and
//! the ship plan holds everything after it.
//!
//! # Cost
//!
//! The hot path adds, per journaled transaction, with capture on: one
//! point read of the journal counter at each end of the bracket, one
//! point read of each touched key's before-image (a create touches about
//! five), and three writes — the `spec` row, the `journal_tx` row and the
//! `spec_seq` counter — plus the `local_spec_count` counter's read and
//! write. The usage delta comes from a thread-local note
//! (`store::usage_note_begin`), not from reading the persisted counters.
//! Uncaptured: the two journal-counter reads, the `journal_tx` row, and
//! the `uncaptured_tx_count` counter. Shipping deletes the rows again
//! at a cost proportional to what shipped: the retirement and the `spec`
//! compaction range from the acked watermark and the `spec` floor, never
//! from the start of a keyspace, whose retired history the LSM keeps as
//! tombstones until compaction.
//!
//! Nothing on a hot path counts or scans: `status`
//! (`Meta::speculation_counts`), the tailer's stranding and suppression
//! checks, the replay drain's poll and the publish rule read the counters
//! in `store::KV_SPEC_LIVE_COUNT` and siblings, maintained in the same
//! transaction as every change they count (plan 30 §M3b's second coder
//! round; the first version scanned `journal_tx` on every `status` call
//! and every tailed segment, and compacted from the start of `spec` on
//! every ship, which starved a busy holder's ship loop —
//! `holder-ships-under-forward-load`). The `local.rs` unit tests pin this
//! by poisoning the regions those paths must not read.

use super::dropped::{drop_says_tx, DropSays};
use crate::error::MetaError;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::replay::{apply_batch_tx, ApplyCx, TouchSet};
use crate::rid::Rid;
use crate::store::inbox::CompletedOutcome;
use crate::store::{
    adjust_usage_tx, counter_add_get_tx, counter_add_tx, counter_get, journal, kv_get_tx,
    kv_number_tx, kv_set_tx, ns, spec, usage_note_begin, usage_note_take, Meta, UsageTracker,
    KV_DELEG_SPEC_COUNT, KV_LOCAL_SPEC_COUNT, KV_SPEC_LIVE_COUNT, KV_UNCAPTURED_TX_COUNT,
};
use crate::TreeInode;
use constellation_fs_core::Ino;
use constellation_mtree::keys;
use constellation_mtree::record::{InodeRecord, Payload};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx, Snapshot};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

/// Which journaled apply `Meta::apply_records_journaled_inner` runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Journaled {
    Plain,
    /// A takeover's adoption of its predecessor's backed-up transaction.
    Adopted,
    /// The root's append of a delegate's transaction (plan 45 §12 O1:
    /// its own live shadow of the rid is replaced, not applied over).
    Appended,
    /// Plan 46 M1.2 step 5: a takeover's re-ship of its predecessor's
    /// sealed tail. Journaled verbatim as [`Self::Appended`] is (the records
    /// as the tail holds them, in its order), with [`Self::Adopted`]'s
    /// manifest enrolment, and strict: a record that does not apply is
    /// [`MetaError::TailDiverged`], not a skip.
    Tail,
}

/// What [`Meta::journal_records_tx`] leaves for its caller once its
/// transaction has committed: the usage deltas to drain and the records to
/// note as unshipped.
pub(crate) struct JournaledTx {
    pub(crate) staged: UsageTracker,
    pub(crate) moved: UsageTracker,
    pub(crate) applied: Vec<LogRecord>,
}

/// What a [`RowCommit::Group`]'s configuration waits on: the journal's
/// stored form of whose copies the group counts (it stays with the row
/// encoding, as it did after M1.2 made one stream per node).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum GroupOn {
    /// No member listed: an applied, unfenced log segment (`ack=s3`, a
    /// holder with no backup yet but one to be had).
    Archive,
    /// The root group: the holder's journal and every backup the lease
    /// object lists hold it.
    Root,
    /// The delegation's group (C2): a recorded backup's tail, or the root's
    /// appended row.
    Delegate,
    /// A continuation epoch's hold with two or more members (plan 46 M1.4):
    /// the owner's journal and one member's store copy of the stream-ahead
    /// (`StreamAheadAck`). The version is the continuation epoch's number:
    /// no lease CAS moves a hold's membership, the epoch is the
    /// configuration.
    Hold,
}

/// Plan 46 M1.1 step 3 (§5.1): the commit rule a journal row was written
/// under, stamped with the configuration it was written in. A row carries
/// its configuration's version, not the class of one decision: what a
/// deposition or a takeover does to it (a committed row goes to the member
/// copy, a singleton's is replayed) follows what its client was told, which
/// is the rule of the configuration in force at its position. It is fixed
/// at the journaling; the one change after the fact is a row whose own
/// client was answered with the gate off: it is re-tagged `Singleton`
/// ([`Meta::reclass_journal_tx`]), so that its strand behaviour matches the
/// answer (S7: "gated implies committed at the answer").
///
/// Replaces the five-valued `RowClass` (Lone = `Singleton`, NonStealable =
/// `Final`, Archive, RootGroup and DelegateNodeGroup = `Group`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum RowCommit {
    /// Committed once the configuration's members hold the row (or the
    /// archive, none listed): the answer waited for it.
    Group {
        /// The configuration's version: the lease's `config_version`, or
        /// the generation's `DelegateNodeGroup` version.
        config_version: u64,
        on: GroupOn,
    },
    /// A non-stealable configuration (a designee, an epoch hold): never
    /// stolen, never gated.
    Final,
    /// Nothing but this node's disk holds it: a singleton sequencer's row
    /// (kept as a variant until M2.1: the replay and the member-copy drop
    /// rules read it).
    Singleton { config_version: u64 },
}

impl Default for RowCommit {
    fn default() -> Self {
        RowCommit::LONE
    }
}

impl RowCommit {
    /// The forms of version 0: what code that does not know the
    /// configuration it journals under stamps (placeholders, tests).
    pub const LONE: RowCommit = RowCommit::Singleton { config_version: 0 };
    pub const ARCHIVE: RowCommit = RowCommit::group(0, GroupOn::Archive);
    pub const ROOT_GROUP: RowCommit = RowCommit::group(0, GroupOn::Root);
    pub const DELEG_GROUP: RowCommit = RowCommit::group(0, GroupOn::Delegate);
    pub const FINAL: RowCommit = RowCommit::Final;
    /// What the `per_row_class` negative control adds to a row's real
    /// version: no configuration reaches it (a CAS bumps a version by one).
    pub const PER_ROW_SKEW: u64 = 1_000;

    pub const fn group(config_version: u64, on: GroupOn) -> RowCommit {
        RowCommit::Group { config_version, on }
    }

    /// Q12's rule: the rows whose acknowledgement waited for a group or the
    /// archive, so the row is committed once it is answered. Not `Final`
    /// (its holder cannot be replaced, nothing waits) and not `Singleton`.
    pub fn gated(self) -> bool {
        matches!(self, RowCommit::Group { .. })
    }

    pub fn is_singleton(self) -> bool {
        matches!(self, RowCommit::Singleton { .. })
    }

    pub fn is_final(self) -> bool {
        matches!(self, RowCommit::Final)
    }

    /// A row of a multi-member epoch's hold (plan 46 M1.4).
    pub fn is_hold(self) -> bool {
        matches!(
            self,
            RowCommit::Group {
                on: GroupOn::Hold,
                ..
            }
        )
    }

    /// A group that waits for the archive alone (no member listed).
    pub fn is_archive(self) -> bool {
        matches!(
            self,
            RowCommit::Group {
                on: GroupOn::Archive,
                ..
            }
        )
    }

    /// The configuration version the row carries (`Final` has none).
    pub fn config_version(self) -> Option<u64> {
        match self {
            RowCommit::Group { config_version, .. } | RowCommit::Singleton { config_version } => {
                Some(config_version)
            }
            RowCommit::Final => None,
        }
    }

    /// The same rule at version 0: what a test that does not know the
    /// configuration compares.
    pub fn versionless(self) -> RowCommit {
        match self {
            RowCommit::Group { on, .. } => RowCommit::group(0, on),
            RowCommit::Final => RowCommit::Final,
            RowCommit::Singleton { .. } => RowCommit::LONE,
        }
    }

    /// The row re-tagged a singleton's, in the version it carries (a
    /// `Final` one in `version`).
    pub fn as_singleton(self, version: u64) -> RowCommit {
        RowCommit::Singleton {
            config_version: self.config_version().unwrap_or(version),
        }
    }

    /// The row re-tagged a group that waits for the archive, in the version
    /// it carries (a `Final` one in `version`).
    pub fn as_archive(self, version: u64) -> RowCommit {
        RowCommit::group(self.config_version().unwrap_or(version), GroupOn::Archive)
    }

    const VERSION_BITS: u32 = 60;

    /// The row's rule in one word (the session publishes it atomically): the
    /// variant in the top bits, the version below. Versions are far below
    /// 2^60 (one CAS bumps one).
    pub(crate) fn to_bits(self) -> u64 {
        let tag = |t: u64, v: u64| {
            assert!(
                v < 1 << Self::VERSION_BITS,
                "row version {v} exceeds 60 bits"
            );
            (t << Self::VERSION_BITS) | v
        };
        match self {
            RowCommit::Singleton { config_version } => tag(0, config_version),
            RowCommit::Group {
                config_version,
                on: GroupOn::Archive,
            } => tag(1, config_version),
            RowCommit::Group {
                config_version,
                on: GroupOn::Root,
            } => tag(2, config_version),
            RowCommit::Group {
                config_version,
                on: GroupOn::Delegate,
            } => tag(3, config_version),
            RowCommit::Final => tag(4, 0),
            RowCommit::Group {
                config_version,
                on: GroupOn::Hold,
            } => tag(5, config_version),
        }
    }

    pub(crate) fn from_bits(bits: u64) -> RowCommit {
        let v = bits & ((1 << Self::VERSION_BITS) - 1);
        match bits >> Self::VERSION_BITS {
            0 => RowCommit::Singleton { config_version: v },
            1 => RowCommit::group(v, GroupOn::Archive),
            2 => RowCommit::group(v, GroupOn::Root),
            3 => RowCommit::group(v, GroupOn::Delegate),
            4 => RowCommit::Final,
            5 => RowCommit::group(v, GroupOn::Hold),
            tag => panic!("unknown row commit tag {tag} in {bits:#x}"),
        }
    }
}

/// A journal transaction as the simulation's row-version oracle reads it.
#[cfg(any(test, feature = "test-util"))]
#[derive(Clone, Copy, Debug)]
pub struct AuditRow {
    /// The transaction's first journal seq.
    pub first: u64,
    /// The lease epoch it executed under (0: this node held none).
    pub epoch: u64,
    /// The delegation generation (0: the root's own) and the index in it.
    pub gen: u64,
    pub idx: u64,
    /// The rule it was journaled under, with its configuration's version.
    pub class: RowCommit,
}

/// A `journal_tx` value: one journaled transaction still in `journal`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct JournalTx {
    /// The transaction's last journal seq (the key is its first).
    pub last: u64,
    /// The `spec` row with its before-images, when it was captured.
    pub spec_seq: Option<u64>,
    /// The lease epoch it executed under; 0 when this node held none.
    pub epoch: u64,
    /// Plan 30 §M11: the delegation stream this transaction belongs to
    /// (`gen` 0: none) and its index in it — executed here as the
    /// delegate, or appended here as the root from a delegate's stream.
    /// A delegate's rows retire when a segment carries their origin and
    /// strand when the log recalls their generation; a root's rows of a
    /// delegate origin ship with it in the segment envelope (and, on a
    /// deposed root, go when a later tenure's segment carries their outcomes
    /// under another identity: `spec::superseded_root_appends_tx`).
    pub gen: u64,
    pub idx: u64,
    /// Plan 46 M1.2 step 14: this node journaled the row as the root's
    /// append of a delegate's stream row (`apply_delegate_tx`, the
    /// origin-keeping `apply_adopted_records_from`), not as an execution
    /// of its own (a delegate's own row, or a holder's, of any epoch).
    /// A root's append is never replayed: past its generation's end it is
    /// dropped, otherwise it is copied to the member copy
    /// (`spec::strand_local_tx`).
    pub appended: bool,
    /// Plan 43 C1-2: the class the row was journaled under
    /// (`journal::PendingClass`, else the session's published class). It
    /// sits right after `idx`, before `rid`, so that [`JournalTxHead`]
    /// decodes it as part of its prefix.
    pub class: RowCommit,
    /// The rid `mutate::execute` ran it under, if any.
    pub rid: Option<Rid>,
    /// The op `mutate::execute` ran, if the transaction came from one. A
    /// replay after a deposition re-executes this; a transaction without
    /// one (a local manifest commit, a snapshot row) is replayed from its
    /// records instead (`spec::derive_replay_op`).
    pub op: Option<MutateOp>,
    /// Plan 30 §M11: the position the op's requester had observed when
    /// it was submitted (its causal dependencies), recorded as the
    /// record's `deps`.
    pub deps: crate::session::Position,
    /// The `ns` keys the transaction observed without writing them — a
    /// refusal's op (`journal::PendingObserved`): the ship plan treats
    /// them as dependencies (`store::held`). Empty for a transaction
    /// that wrote what it read.
    pub observed: Vec<Vec<u8>>,
    /// Plan 30 §M14 phase 2: the grants the op was issued under (its
    /// fencing token; `journal::PendingLockTag`). A replay after a
    /// deposition carries it, so a replay under a grant that ended is
    /// rejected as the first execution would have been.
    pub lock_tag: crate::locks::LockTag,
    /// The replay queue had this op, and forgot it because of this row: its program may
    /// have been answered long ago, and nothing else here has the change.
    pub left_queue: bool,
}

/// The leading fields of a [`JournalTx`], decoded without the (possibly
/// large) op. Postcard encodes fields in declaration order and does not
/// require the whole input to be consumed, so this reads a prefix of the
/// same bytes. Every hot path that only needs to know where a transaction
/// ends and whether it is captured — shipping, retirement, compaction,
/// stranding checks, `status` — uses this.
#[derive(Clone, Copy, Debug, Deserialize)]
pub(crate) struct JournalTxHead {
    pub last: u64,
    pub spec_seq: Option<u64>,
    pub epoch: u64,
    pub gen: u64,
    pub idx: u64,
    pub appended: bool,
    pub class: RowCommit,
}

/// [`JournalTxHead`] through the row's rid.
#[derive(Clone, Copy, Debug, Deserialize)]
struct JournalTxRid {
    #[allow(dead_code)]
    head: JournalTxHead,
    rid: Option<Rid>,
}

/// The rids of the rows [`read_journal_tx_heads`] reads, from journal seq
/// `from` on.
pub(crate) fn read_journal_tx_rids(
    r: &impl Readable,
    meta: &Meta,
    from: u64,
) -> Result<Vec<Rid>, MetaError> {
    let acked = journal::acked_watermark(r, &meta.local)?;
    let from = from.max(acked.saturating_add(1));
    let mut out = Vec::new();
    for guard in r.range(&meta.journal_tx, tx_key(from)..) {
        let (_, v) = guard.into_inner()?;
        let row: JournalTxRid = postcard::from_bytes(&v)?;
        out.extend(row.rid);
    }
    meta.note_local_rows_read(out.len());
    Ok(out)
}

pub(crate) fn tx_key(first: u64) -> Vec<u8> {
    first.to_be_bytes().to_vec()
}

pub(crate) fn decode_tx_key(k: &[u8]) -> Result<u64, MetaError> {
    let bytes: [u8; 8] = k
        .try_into()
        .map_err(|_| MetaError::Invalid("journal_tx key".into()))?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn get_journal_tx(
    r: &impl Readable,
    meta: &Meta,
    first: u64,
) -> Result<Option<JournalTx>, MetaError> {
    match r.get(&meta.journal_tx, tx_key(first))? {
        Some(v) => Ok(Some(crate::record::from_bytes_exact(&v)?)),
        None => Ok(None),
    }
}

pub(crate) fn get_journal_tx_head(
    r: &impl Readable,
    meta: &Meta,
    first: u64,
) -> Result<Option<JournalTxHead>, MetaError> {
    match r.get(&meta.journal_tx, tx_key(first))? {
        Some(v) => Ok(Some(postcard::from_bytes(&v)?)),
        None => Ok(None),
    }
}

/// Add the `ns` keys a transaction observed without writing them
/// ([`JournalTx::observed`]) to `keys`: a dentry as a dentry, an inode as an
/// exclusive inode (a refusal's op read it; what it would have written is
/// not known).
pub(super) fn add_observed_keys(keys: &mut TouchSet, observed: &[Vec<u8>]) {
    use constellation_mtree::keys::Key;
    for key in observed {
        match Key::parse(key) {
            Ok(Key::Inode { ino }) => {
                keys.inos.insert(ino);
            }
            Ok(Key::Dentry { parent_ino, name }) => {
                keys.dentries
                    .insert((parent_ino, String::from_utf8_lossy(name).into_owned()));
            }
            _ => {}
        }
    }
}

pub(crate) fn put_journal_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    first: u64,
    row: &JournalTx,
) -> Result<(), MetaError> {
    if row.gen == 0 {
        meta.root_tx_hint
            .fetch_max(first, std::sync::atomic::Ordering::Relaxed);
    }
    if row.gen == 0 || row.appended {
        meta.note_possible_cause(first);
    }
    tx.insert(&meta.journal_tx, tx_key(first), postcard::to_allocvec(row)?);
    Ok(())
}

/// The outstanding transaction that holds the `completed` row `row` at
/// journal seq `position`, as `(first, head)` (`None`: it left the journal).
///
/// A row written inside a local-write bracket ends in that bracket's
/// `journal_tx` key: a point read. A head leaves only with the last of its
/// journal rows (`spec::retire_local_tx`, the strands), and seqs are not
/// used twice. With no head under the key, the row at `position` is looked
/// at, and only a row without the key, or one the head does not answer for,
/// takes the reverse seek, which steps over every deleted head below
/// `position`.
pub(crate) fn completed_tx_head(
    r: &impl Readable,
    meta: &Meta,
    row: &[u8],
    position: u64,
) -> Result<Option<(u64, JournalTxHead)>, MetaError> {
    let recorded = match row.len() {
        16 | 19 => None,
        24 => row.get(16..24),
        27 => row.get(19..27),
        _ => return Err(MetaError::Invalid("completed row".into())),
    }
    .and_then(|s| s.try_into().ok())
    .map(u64::from_be_bytes);
    if let Some(first) = recorded {
        #[cfg(test)]
        probe::head_gap();
        match r.get(&meta.journal_tx, tx_key(first))? {
            Some(v) => {
                let head = postcard::from_bytes::<JournalTxHead>(&v)?;
                if first <= position && head.last >= position {
                    return Ok(Some((first, head)));
                }
                debug_assert!(false, "head {first} does not cover {position}");
            }
            None => {
                if r.get(&meta.journal_ks, journal::seq_key(position))?
                    .is_none()
                {
                    return Ok(None);
                }
                debug_assert!(false, "journal row {position} has no head at {first}");
            }
        }
    }
    #[cfg(test)]
    probe::HEAD_SEEKS.with(|c| c.set(c.get() + 1));
    tx_head_at(r, meta, position)
}

/// The outstanding transaction that holds the journal row `seq`, as
/// `(first, head)`.
pub(crate) fn tx_head_at(
    r: &impl Readable,
    meta: &Meta,
    seq: u64,
) -> Result<Option<(u64, JournalTxHead)>, MetaError> {
    let Some(guard) = r.range(&meta.journal_tx, ..=tx_key(seq)).next_back() else {
        return Ok(None);
    };
    let (k, v) = guard.into_inner()?;
    let (first, head) = (
        decode_tx_key(&k)?,
        postcard::from_bytes::<JournalTxHead>(&v)?,
    );
    Ok((head.last >= seq).then_some((first, head)))
}

/// Tests only: what the reads here did on this thread, and a place to park a
/// reader.
#[cfg(test)]
pub(crate) mod probe {
    use std::cell::{Cell, RefCell};

    thread_local! {
        /// Reverse seeks for a transaction head.
        pub(crate) static HEAD_SEEKS: Cell<u64> = const { Cell::new(0) };
        /// Where each walk of a generation's keys started.
        pub(crate) static WALKS: RefCell<Vec<(u64, u64)>> = const { RefCell::new(Vec::new()) };
        /// Seeks of the walk at open.
        pub(crate) static LOAD_SEEKS: Cell<u64> = const { Cell::new(0) };
        /// Run between the snapshot and the floor read of `origin_snapshot`.
        pub(crate) static SNAPSHOT_GAP: RefCell<Option<Box<dyn Fn()>>> =
            const { RefCell::new(None) };
    }

    thread_local! {
        /// Run between a lookup's read of the `completed` row and of its head.
        pub(crate) static HEAD_GAP: RefCell<Option<Box<dyn Fn()>>> = const { RefCell::new(None) };
    }

    pub(crate) fn head_gap() {
        if let Some(hook) = HEAD_GAP.with(|h| h.borrow_mut().take()) {
            hook();
        }
    }

    pub(crate) fn snapshot_gap() {
        if let Some(hook) = SNAPSHOT_GAP.with(|h| h.borrow_mut().take()) {
            hook();
        }
    }
}

/// Where the live [`Meta::journal_origin`] keys of one generation start.
///
/// Invariant: no committed key of the generation has an index below `floor`,
/// so a read from `floor` misses nothing and does not walk the deleted keys
/// of the shipped history below it. A generation with no entry in
/// [`OriginFloors`] has no key at all. Node-local and rebuilt at open.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OriginFloor {
    pub(crate) floor: u64,
    /// A key was removed since the floor was last recomputed.
    dirty: bool,
}

/// Lock order: the store's writer lock, then this. A put lowers the floor
/// before its transaction commits (too low is always safe); it is raised
/// only by [`Meta::raise_origin_floors`], which holds the writer lock.
pub(crate) type OriginFloors = std::collections::BTreeMap<u64, OriginFloor>;

/// The floors of the keys `r` holds: one seek per generation.
pub(crate) fn load_origin_floors(
    r: &impl Readable,
    journal_origin: &fjall::SingleWriterTxKeyspace,
) -> Result<OriginFloors, MetaError> {
    let mut floors = OriginFloors::new();
    let mut next = Some(0u64);
    while let Some(from) = next {
        #[cfg(test)]
        probe::LOAD_SEEKS.with(|c| c.set(c.get() + 1));
        let Some(guard) = r
            .range(journal_origin, journal_origin_key(from, 0, 0)..)
            .next()
        else {
            break;
        };
        // Key order is by index within a generation: the first is the lowest.
        let (gen, idx, _) = decode_journal_origin_key(&guard.key()?)?;
        floors.insert(
            gen,
            OriginFloor {
                floor: idx,
                dirty: false,
            },
        );
        next = gen.checked_add(1);
    }
    Ok(floors)
}

impl Meta {
    /// The paths of the names that `op` changes (of its inodes, if it changes no
    /// name), as they are now. What has no path is given by its inode number.
    pub(crate) fn paths_of_op(&self, op: &MutateOp) -> Vec<String> {
        let path = |ino| self.path_of(ino).unwrap_or_else(|_| format!("inode {ino}"));
        let touched = crate::replay::TouchSet::from_op(op);
        if touched.dentries.is_empty() {
            return touched.inos.into_iter().map(path).collect();
        }
        touched
            .dentries
            .iter()
            .map(|(parent, name)| format!("{}/{name}", path(*parent).trim_end_matches('/')))
            .collect()
    }

    fn lock_origin_floors(&self) -> std::sync::MutexGuard<'_, OriginFloors> {
        self.origin_floors.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A snapshot and what `take` reads of the floors, under one lock: no
    /// floor taken is above a key the snapshot holds.
    fn origin_snapshot<T>(&self, take: impl FnOnce(&OriginFloors) -> T) -> (Snapshot, T) {
        self.db.before_read();
        let floors = self.lock_origin_floors();
        let r = self.db.snapshot();
        #[cfg(test)]
        probe::snapshot_gap();
        (r, take(&floors))
    }

    /// Moves the floors of the generations that lost keys up to their lowest
    /// live one. Called after a commit, with no write transaction open. A
    /// failed read leaves a floor low, which only costs time.
    pub(crate) fn raise_origin_floors(&self) {
        if !self.lock_origin_floors().values().any(|f| f.dirty) {
            return;
        }
        // The writer lock keeps puts and other raisers out; the mutex is not
        // held over the seeks.
        let _writer = self.db.write_tx();
        let dirty: Vec<(u64, u64)> = self
            .lock_origin_floors()
            .iter()
            .filter(|(_, f)| f.dirty)
            .map(|(&gen, f)| (gen, f.floor))
            .collect();
        let committed = self.db.snapshot();
        for (gen, floor) in dirty {
            let lowest = first_origin_idx(&committed, self, gen, floor);
            let mut floors = self.lock_origin_floors();
            match lowest {
                Ok(Some(idx)) => {
                    floors.insert(
                        gen,
                        OriginFloor {
                            floor: idx,
                            dirty: false,
                        },
                    );
                }
                Ok(None) => {
                    floors.remove(&gen);
                }
                Err(error) => {
                    tracing::warn!(%error, gen, "a delegation origin floor stays low");
                }
            }
        }
    }
}

/// The first live key's index of `gen` at or above `from`.
fn first_origin_idx(
    r: &impl Readable,
    meta: &Meta,
    gen: u64,
    from: u64,
) -> Result<Option<u64>, MetaError> {
    let lo = journal_origin_key(gen, from, 0);
    let hi = journal_origin_key(gen, u64::MAX, u64::MAX);
    match r.range(&meta.journal_origin, lo..=hi).next() {
        Some(guard) => Ok(Some(decode_journal_origin_key(&guard.key()?)?.1)),
        None => Ok(None),
    }
}

/// The [`Meta::journal_origin`] key of the transaction at journal seq
/// `first` of delegation origin `(gen, idx)`.
pub(crate) fn journal_origin_key(gen: u64, idx: u64, first: u64) -> Vec<u8> {
    let mut k = Vec::with_capacity(24);
    k.extend_from_slice(&gen.to_be_bytes());
    k.extend_from_slice(&idx.to_be_bytes());
    k.extend_from_slice(&first.to_be_bytes());
    k
}

pub(crate) fn decode_journal_origin_key(k: &[u8]) -> Result<(u64, u64, u64), MetaError> {
    if k.len() != 24 {
        return Err(MetaError::Invalid("journal_origin key".into()));
    }
    let word = |i: usize| u64::from_be_bytes(k[i * 8..i * 8 + 8].try_into().unwrap());
    Ok((word(0), word(1), word(2)))
}

/// The transaction at journal seq `first` is journaled under delegation
/// origin `(gen, idx)`: indexed by origin ([`Meta::journal_origin`]),
/// in the transaction writing its `journal_tx` row. Nothing for `gen` 0.
pub(crate) fn put_journal_origin(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    idx: u64,
    first: u64,
) {
    if gen != 0 {
        let mut floors = meta.lock_origin_floors();
        // (A new entry is dirty: should this transaction be dropped, the
        // next raise drops it.)
        let at = floors.entry(gen).or_insert(OriginFloor {
            floor: idx,
            dirty: true,
        });
        at.floor = at.floor.min(idx);
        drop(floors);
        tx.insert(
            &meta.journal_origin,
            journal_origin_key(gen, idx, first),
            [],
        );
    }
}

/// [`put_journal_origin`] undone: the `journal_tx` row at `first` leaves
/// (retired or stranded), in the transaction removing it.
pub(crate) fn remove_journal_origin(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    idx: u64,
    first: u64,
) {
    if gen != 0 {
        tx.remove(&meta.journal_origin, journal_origin_key(gen, idx, first));
        let mut floors = meta.lock_origin_floors();
        if let Some(at) = floors.get_mut(&gen) {
            at.dirty = true;
        }
    }
}

/// The outstanding transactions of delegation origin `gen` from stream
/// index `from_idx` on, as `(idx, first)` in index order (journal order
/// within one index), lazily: one seek, then a row per transaction
/// taken. Rows at or below the acked watermark are left out, as every
/// journal scan does ([`read_journal_tx_heads`]).
pub(crate) fn journal_origins_from<'a>(
    r: &'a impl Readable,
    meta: &'a Meta,
    gen: u64,
    from_idx: u64,
) -> Result<impl Iterator<Item = Result<(u64, u64), MetaError>> + 'a, MetaError> {
    let floor = journal::acked_watermark(r, &meta.local)?;
    let lo = journal_origin_key(gen, from_idx, 0);
    let hi = journal_origin_key(gen, u64::MAX, u64::MAX);
    Ok(r.range(&meta.journal_origin, lo..=hi)
        .filter_map(move |guard| {
            let row = guard
                .key()
                .map_err(MetaError::from)
                .and_then(|k| decode_journal_origin_key(&k));
            meta.note_local_rows_read(1);
            match row {
                Ok((_, idx, first)) if first > floor => Some(Ok((idx, first))),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            }
        }))
}

/// The outstanding transactions of delegation origin `(gen, idx)` exactly,
/// by first journal seq.
pub(crate) fn journal_origins_at(
    r: &impl Readable,
    meta: &Meta,
    gen: u64,
    idx: u64,
) -> Result<Vec<u64>, MetaError> {
    let mut out = Vec::new();
    for found in journal_origins_from(r, meta, gen, idx)? {
        let (at, first) = found?;
        if at != idx {
            break;
        }
        out.push(first);
    }
    Ok(out)
}

/// Every `journal_tx` row's head, oldest first. Starts past the acked
/// watermark (the shipped history's tombstones), so the cost is the
/// unshipped backlog's; callers that only need a count read the counters
/// instead (`store::KV_LOCAL_SPEC_COUNT`/`KV_UNCAPTURED_TX_COUNT`).
pub(crate) fn read_journal_tx_heads(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, JournalTxHead)>, MetaError> {
    let from = journal::acked_watermark(r, &meta.local)?.saturating_add(1);
    let mut out = Vec::new();
    for guard in r.range(&meta.journal_tx, tx_key(from)..) {
        let (k, v) = guard.into_inner()?;
        let first = decode_tx_key(&k)?;
        let head = postcard::from_bytes(&v).map_err(|error| {
            MetaError::StoreFault(format!(
                "row {first} of this node's journal, its changes that the bucket's log does not \
                 have yet, cannot be read: {error}. The failed read changed and removed nothing. \
                 Keep {}: those changes may be nowhere else. Repair the disk or restore its \
                 data, and start again",
                meta.dir.display()
            ))
        })?;
        out.push((first, head));
    }
    meta.note_local_rows_read(out.len());
    Ok(out)
}

/// Every `journal_tx` row, oldest first (see [`read_journal_tx_heads`]).
pub(crate) fn read_journal_txs(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, JournalTx)>, MetaError> {
    let from = journal::acked_watermark(r, &meta.local)?.saturating_add(1);
    let mut out = Vec::new();
    for guard in r.range(&meta.journal_tx, tx_key(from)..) {
        let (k, v) = guard.into_inner()?;
        out.push((decode_tx_key(&k)?, crate::record::from_bytes_exact(&v)?));
    }
    meta.note_local_rows_read(out.len());
    Ok(out)
}

/// The `spec_seq` of the oldest outstanding captured transaction at or
/// after journal seq `from`, if any: the first captured `journal_tx` row
/// (captured rows' `spec_seq`s rise with journal order, and a renumbering
/// keeps that). O(1) in steady state — a holder's journal is all captured
/// — and never past the first captured row.
pub(crate) fn first_captured_from(
    r: &impl Readable,
    meta: &Meta,
    from: u64,
) -> Result<Option<u64>, MetaError> {
    for guard in r.range(&meta.journal_tx, tx_key(from)..) {
        let (_, v) = guard.into_inner()?;
        let row: JournalTxHead = postcard::from_bytes(&v)?;
        if let Some(seq) = row.spec_seq {
            return Ok(Some(seq));
        }
    }
    Ok(None)
}

/// The journal rows `first..=last`, in order.
pub(crate) fn journal_records(
    r: &impl Readable,
    meta: &Meta,
    first: u64,
    last: u64,
) -> Result<Vec<(u64, LogRecord)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.range(&meta.journal_ks, tx_key(first)..=tx_key(last)) {
        let (k, v) = guard.into_inner()?;
        out.push((decode_tx_key(&k)?, LogRecord::from_postcard(&v)?));
    }
    Ok(out)
}

/// One journaled transaction in progress (see the module doc). Built by
/// [`Meta::begin_local`] right after `write_tx()`, consumed by
/// [`Meta::finish_local`] right before `commit()`.
pub(crate) struct LocalTx {
    /// The journal seq the transaction's first appended row gets.
    start: u64,
    epoch: u64,
    capture: Option<spec::Capture>,
    /// For the `completed` rows written under this bracket.
    _first: journal::TxFirstGuard,
    /// This node executes the transaction (not a return of rows: a
    /// takeover's tail, an adopted or an appended row). ADR-57's assertion.
    execution: bool,
    _no_wait: crate::NoWait,
}

impl LocalTx {
    /// The `ns::Dirty` every `ns` write of this transaction goes through:
    /// plain dirty-tracking, plus before-image capture when it applies.
    pub(crate) fn dirty<'a>(&'a self, meta: &'a Meta) -> ns::Dirty<'a> {
        match &self.capture {
            Some(capture) => meta.dirty_capturing(capture),
            None => meta.dirty_for_ns(),
        }
    }
}

impl Meta {
    /// Open the local-write bracket for the transaction `tx` just started.
    pub(crate) fn begin_local(&self, tx: &SingleWriterWriteTx) -> Result<LocalTx, MetaError> {
        // F1: what admitted the op, judged again now that it holds the
        // writer lock (it may have waited seconds for it): the fast path's
        // lease or delegation first (refused, the op goes through the
        // core), then its fencing token on this node's clock now (refused,
        // `LockLapsed`). Nothing is written yet, so a refusal drops the
        // transaction unwritten.
        #[cfg(any(test, feature = "test-util"))]
        if !journal::write_check_hook::fire(journal::write_check_hook::At::Locked) {
            return Err(MetaError::NotAdmitted);
        }
        self.check_fence()?;
        // One read of the epoch, for the judgement and for the row. The core clears it
        // before the engine's view of the lease follows: a row of epoch 0 belongs to no
        // tenure, so no takeover rolls it back, and shipped later it would replace what
        // the next root has confirmed. Only a store that no core leads has such rows (a
        // mount without a bucket, the offline commands, tests).
        let epoch = self.holder_epoch.load(Ordering::SeqCst);
        let own_row = journal::PendingDelegate::peek().is_none();
        let led = own_row && self.core_started.load(Ordering::SeqCst);
        journal::PendingAdmission::check_at_write(led.then_some(epoch))
            .inspect_err(|_| self.session().count_refused_at_write())?;
        // This node's own execution as the delegate of a generation its
        // takeover gate ended (`Meta::strand_for_takeover` marks every own
        // generation in the strand's transaction, under this writer lock):
        // refused unwritten, and the op goes through the core, whose gate
        // parks it until the stranded rows are replayed. The engine's
        // mirror of the delegation table lags the core by an event, so an
        // op admitted before the strand reaches this lock after it; the
        // store is the fence. The root's append of a delegate's row
        // (`idx: Some`) is not an execution of this node's, and neither is
        // a release row (`release_only`: it executes no op and touches no
        // namespace key, ADR-60).
        // Nor after this node ended the stream
        // (`Meta::end_stream_at_release`, `Meta::delegate_release`).
        if let Some(d) = journal::PendingDelegate::peek() {
            if d.idx.is_none()
                && !d.is_release_only()
                && (self.stream_fenced(d.gen)
                    || kv_get_tx(tx, &self.local, &deleg_ended_at_gate_key(d.gen))?.is_some())
            {
                return Err(MetaError::NotAdmitted);
            }
        }
        // ADR-55: no op runs in a stream on another delegate's row that only
        // this root's journal holds (a refusal, a release, a cut or an
        // `Unvouched` runs none). Here, whoever executes it.
        if let Some(d) = journal::PendingDelegate::peek() {
            if d.idx.is_none() && !d.runs_no_op() {
                journal::PendingLocalOp::with(|op| {
                    self.check_stream_premise_at_write(d.gen, &d.deps, op)
                })?;
            }
        }
        journal::PendingLockTag::check_at_write(&self.locks)?;
        let start = journal::peek_next_seq(tx, &self.local)?;
        journal::NamingRows::begin();
        journal::OwnRid::begin(match journal::PendingLocalOp::rid() {
            Some(_) => None,
            None => Some(spec::replay_rid_for(tx, self, start)?),
        });
        // A holder always captures; a non-holder only while speculation
        // exists — answered from two counters, not a scan of `spec`.
        // Plan 30 §M11: a delegate's transactions are speculation like a
        // holder's (retired by the log, stranded by a recall), so they
        // are captured too.
        let capturing = epoch != 0
            || journal::PendingDelegate::peek().is_some()
            || counter_get(tx, &self.local, KV_SPEC_LIVE_COUNT)? > 0
            || counter_get(tx, &self.local, KV_LOCAL_SPEC_COUNT)? > 0;
        let capture = if capturing {
            usage_note_begin();
            Some(spec::Capture::new())
        } else {
            None
        };
        Ok(LocalTx {
            start,
            epoch,
            capture,
            _first: journal::TxFirstGuard::set(&self.local, start),
            execution: true,
            _no_wait: crate::NoWait::enter(),
        })
    }

    /// What [`completed_tx_head`] rests on: the key this bracket's head goes
    /// under is the one its `completed` rows recorded, and their positions
    /// lie inside it.
    #[cfg(debug_assertions)]
    fn check_stamped_rows(
        &self,
        tx: &SingleWriterWriteTx,
        start: u64,
        end: u64,
    ) -> Result<(), MetaError> {
        debug_assert_eq!(journal::TxFirstGuard::current(&self.local), Some(start));
        for (_, rec) in journal_records(tx, self, start, end - 1)? {
            let (crate::LogRecord::Completed { rid } | crate::LogRecord::Refused { rid, .. }) = rec
            else {
                continue;
            };
            let Some(row) = tx.get(&self.completed, rid.to_key())? else {
                continue;
            };
            let word = |at: usize| {
                row.get(at..at + 8)
                    .and_then(|s| s.try_into().ok())
                    .map(u64::from_be_bytes)
            };
            let recorded = match row.len() {
                24 => word(16),
                27 => word(19),
                _ => None,
            };
            if let Some(first) = recorded {
                let position = word(0).unwrap_or(0);
                debug_assert!(
                    first == start && position >= start && position < end,
                    "a completed row at {position} names {first}, bracket {start}..{end}"
                );
            }
        }
        Ok(())
    }

    /// Close the bracket: record the transaction's `journal_tx` row and,
    /// when captured, its `Local` speculation row. A transaction that
    /// journaled nothing (an early `Ok` that changed nothing) records
    /// nothing.
    pub(crate) fn finish_local(
        &self,
        tx: &mut SingleWriterWriteTx,
        local: LocalTx,
    ) -> Result<(), MetaError> {
        let mut end = journal::peek_next_seq(&*tx, &self.local)?;
        if end <= local.start {
            return Ok(());
        }
        // Every transaction that can run again says in the log by which rid it
        // ran: the one of its op, or one of its own.
        if let Some(rid) = journal::OwnRid::owed() {
            journal::append_completion_tx(
                tx,
                &self.journal_ks,
                &self.local,
                &self.completed,
                &self.recent_pos,
                rid,
            )?;
            end = journal::peek_next_seq(&*tx, &self.local)?;
        }
        self.hold_chunks_of_rows(&*tx, &journal::NamingRows::take())?;
        #[cfg(debug_assertions)]
        self.check_stamped_rows(tx, local.start, end)?;
        // Plan 43 C2d (§5.1), plan 46 M1.1 step 4: the delegate fast path's
        // row is stamped now, under the writer lock, with the rule the core
        // has published for the generation, if the version of the
        // configuration that rule was decided under is the one this store
        // records now (the latest `DelegateNodeGroup` record applied). The
        // row is not classed again by its place in the stream: a changed
        // version (a record applied since) or a generation no longer
        // published refuses the op unwritten, and the core decides it from
        // what it reads then. Decided before anything is recorded.
        let class_at_journal = match journal::PendingDelegate::peek() {
            Some(d)
                if d.idx.is_none()
                    && journal::ClassAtJournal::active()
                    && journal::PendingClass::current().is_none() =>
            {
                let version =
                    crate::delegation::read_group_tx(&*tx, self, d.gen)?.map_or(0, |g| g.version);
                let commit = self
                    .session()
                    .deleg_commit_at_journal(d.gen, version)
                    .ok_or(MetaError::NotAdmitted)?;
                #[cfg(any(test, feature = "test-util"))]
                if !journal::write_check_hook::fire(journal::write_check_hook::At::Classed) {
                    return Err(MetaError::NotAdmitted);
                }
                Some(commit)
            }
            _ => None,
        };
        let (rid, op) = match journal::PendingLocalOp::take() {
            Some((rid, op)) => (rid, op),
            None => (None, None),
        };
        let written = local.capture.as_ref().map(spec::Capture::written_keys);
        let written = written.unwrap_or_default();
        let table = crate::delegation::table_key();
        let table_before = (local.capture.as_ref()).and_then(|capture| capture.before(&table));
        let spec_seq = match local.capture {
            Some(capture) => {
                let usage = usage_note_take();
                counter_add_tx(tx, &self.local, KV_LOCAL_SPEC_COUNT, 1)?;
                Some(spec::record_local_tx(
                    tx,
                    self,
                    local.start,
                    local.epoch,
                    capture,
                    usage,
                )?)
            }
            None => {
                counter_add_tx(tx, &self.local, KV_UNCAPTURED_TX_COUNT, 1)?;
                None
            }
        };
        // Plan 30 §M11: the transaction's delegation origin. A delegate
        // takes the generation's next index (a persisted counter, so a
        // restart continues the stream); the root records the index the
        // delegate assigned.
        let delegated = journal::PendingDelegate::peek().is_some();
        let (gen, idx, deps, appended) = match journal::PendingDelegate::take() {
            Some(d) => {
                let appended = d.idx.is_some() && !d.own;
                let idx = match d.idx {
                    Some(i) => i,
                    None => {
                        let key = deleg_idx_key(d.gen);
                        let next = kv_get_tx(tx, &self.local, &key)?
                            .and_then(|v| v.parse::<u64>().ok())
                            .unwrap_or(0)
                            + 1;
                        kv_set_tx(tx, &self.local, &key, &next.to_string());
                        next
                    }
                };
                (d.gen, idx, d.deps, appended)
            }
            None => (0, 0, crate::session::Position::ZERO, false),
        };
        // ADR-57: holds are read-side. A node executes locally only on state
        // that has the acknowledged rows it rolled back: a deposed holder
        // forwards, a re-elected one carries the tail before its gate opens,
        // a delegate never executes in a generation it does not hold. The
        // simulation (a debug build of this assertion) proves it on the names
        // a held row created or moved; a root's append of a delegate's row
        // is the row's return, not an execution.
        #[cfg(debug_assertions)]
        if local.execution && !appended && self.any_held() {
            let records: Vec<crate::LogRecord> = journal_records(&*tx, self, local.start, end - 1)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            let keys = crate::KeySet::from_records(&records);
            let clash = keys
                .dentries
                .iter()
                .find(|(p, n)| self.member_copy_touches(&[crate::ReadKey::Dentry(*p, n.clone())]));
            debug_assert!(
                clash.is_none(),
                "a local execution touches a name an acknowledged row this node rolled back \
                 holds: {clash:?}"
            );
        }
        // The only captured row of a delegation origin in this view: what
        // `spec::DelegRows` holds is of rows gone since (it is never
        // shrunk), and it starts afresh.
        let deleg_first = gen != 0
            && spec_seq.is_some()
            && counter_add_get_tx(tx, &self.local, KV_DELEG_SPEC_COUNT, 1)? == 1;
        // Plan 43 C1-2: the row's class, decided at the journaling. The
        // core says it (`journal::PendingClass`) around every call of its
        // own; a transaction under a delegation origin is `Lone` at C1 (C2
        // makes the delegate's `DelegateNodeGroup`, C3 moves the root's appended
        // rows); the FUSE fast path's threads publish nothing of their own
        // and take the class the core last published with the gate, which
        // is what their wait follows.
        let class = match (journal::PendingClass::current(), class_at_journal) {
            (Some(c), _) | (None, Some(c)) => c,
            (None, None) if delegated => RowCommit::LONE,
            // (The published rule is not checked against the configuration
            // in force: it is the rule the core published at the end of its
            // previous event, so its version is what that event had applied.
            // A configuration the core has not read yet is the lag the
            // fast path has by design (a gated row waits for the closed
            // configuration, a `Singleton` one for `lone_ok`); the sim's
            // row-version oracle judges a root row by event for the same
            // reason, there being no per-position history of the lease to
            // judge it by, as there is of a `DelegateNodeGroup`.)
            (None, None) => {
                journal::note_from_session();
                self.session().published_class()
            }
        };
        // Plan 46 M1.1 step 4 (review): the root's append of a delegate's
        // stream row is stamped with the generation's `DelegateNodeGroup` version
        // as this transaction reads it.
        // So is a stream holder's `DropHeld` row (an archive row of the
        // stream: `held::stream_drop_class`).
        let class = match (class, gen != 0 && journal::PendingClass::stream_version()) {
            (RowCommit::Singleton { .. }, true) => RowCommit::Singleton {
                config_version: crate::delegation::read_group_tx(&*tx, self, gen)?
                    .map_or(0, |g| g.version),
            },
            (
                RowCommit::Group {
                    on: GroupOn::Archive,
                    ..
                },
                true,
            ) => RowCommit::group(
                crate::delegation::read_group_tx(&*tx, self, gen)?.map_or(0, |g| g.version),
                GroupOn::Archive,
            ),
            (class, _) => class,
        };
        journal::note_journaled(journal::JournaledRow {
            first: local.start,
            last: end - 1,
            class,
            epoch: local.epoch,
        });
        let observed = journal::PendingObserved::take();
        let looked = observed.is_some();
        let mut observed = observed.unwrap_or_default();
        if gen == 0
            && self
                .ended_dirs_any
                .load(std::sync::atomic::Ordering::Acquire)
        {
            let records: Vec<crate::LogRecord> = journal_records(&*tx, self, local.start, end - 1)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            let refusal = |rec: &crate::LogRecord| matches!(rec, crate::LogRecord::Refused { .. });
            let ended = if !looked && records.iter().any(refusal) {
                // (Re-shipped at a takeover, or its op does not decode.)
                self.every_ended_dir(tx)?
            } else {
                self.observe_ended_dirs(tx, &records, &observed, &written)?
            };
            observed.extend(ended);
            self.note_moves(tx, local.start, &records)?;
        }
        put_journal_tx(
            tx,
            self,
            local.start,
            &JournalTx {
                last: end - 1,
                spec_seq,
                epoch: local.epoch,
                gen,
                idx,
                appended,
                class,
                rid,
                op,
                deps,
                observed,
                lock_tag: journal::PendingLockTag::current().unwrap_or_default(),
                left_queue: false,
            },
        )?;
        put_journal_origin(tx, self, gen, idx, local.start);
        if let Some(before) = table_before {
            self.note_ended_dirs(tx, local.start, before)?;
        }
        if appended {
            // (Raised before the commit: an over-estimate only costs a seek.)
            self.holder_append_tip
                .fetch_max(end - 1, std::sync::atomic::Ordering::SeqCst);
        }
        if gen != 0 {
            spec::note_deleg_tx(self, local.start, gen, deleg_first);
        }
        Ok(())
    }

    /// Plan 30 §M11: execute `op` here as the delegate of generation
    /// `gen` (the caller checked ownership and the grant): journaled with
    /// the generation's next stream index and the requester's `deps`.
    /// Returns the records and the index.
    ///
    /// `tag`, `now`: the op's fencing token, checked at `now` on this
    /// node's clock ([`crate::mutate::execute_tagged`]).
    pub fn delegate_execute(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        gen: u64,
        deps: crate::session::Position,
        tag: &crate::locks::LockTag,
        now: constellation_types::clock::Now,
    ) -> Result<(Vec<LogRecord>, u64), MetaError> {
        self.refuse_in_cut(op, gen)?;
        let _d = journal::PendingDelegate::set(gen, None, deps);
        let records = crate::mutate::execute_tagged(self, op, rid, tag, now)?;
        let idx = self.delegate_idx(gen)?;
        Ok((records, idx))
    }

    /// [`Self::delegate_execute`] on the delegate's FUSE fast path:
    /// `still_admitted` is asked again once the op's transaction holds the
    /// store's writer lock ([`crate::mutate::execute_admitted`]).
    #[allow(clippy::too_many_arguments)]
    pub fn delegate_execute_admitted(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        gen: u64,
        deps: crate::session::Position,
        tag: &crate::locks::LockTag,
        now: constellation_types::clock::Now,
        still_admitted: Box<dyn Fn() -> bool>,
    ) -> Result<(Vec<LogRecord>, u64), MetaError> {
        let admission = journal::WriteAdmission::delegation(still_admitted);
        let _admission = journal::PendingAdmission::set(admission);
        let _class = journal::ClassAtJournal::set();
        let _appends = super::premise::AppendGuardScope::any();
        self.delegate_execute(op, rid, gen, deps, tag, now)
    }

    /// Plan 43 C1-2 (D4): re-tag the journal transaction that holds journal
    /// seq `seq` (its first, or any later one) with `class`, in one write
    /// transaction: a row whose own client was answered with the gate off
    /// (`Lone`) must strand as the answer said. A row that is gone (shipped
    /// rows are durable anyway) or already of that class is left alone.
    /// `to` names the rule to re-tag to: a `Singleton` or `Archive` target
    /// keeps the configuration version the row carries; any other target
    /// (`Final`, a `Hold` group, a root or delegate group) is taken as it
    /// stands, its own version replacing the row's. Returns whether a row changed.
    pub fn reclass_journal_tx(&self, seq: u64, to: RowCommit) -> Result<bool, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        if reclass_fault::take() {
            return Err(MetaError::Io(std::io::Error::other(
                "injected re-tag fault (testing only)",
            )));
        }
        let mut tx = self.db.write_tx();
        let owner = match tx.range(&self.journal_tx, ..=tx_key(seq)).next_back() {
            Some(guard) => {
                let (k, v) = guard.into_inner()?;
                Some((
                    decode_tx_key(&k)?,
                    crate::record::from_bytes_exact::<JournalTx>(&v)?,
                ))
            }
            None => None,
        };
        let Some((first, mut row)) = owner.filter(|(_, row)| row.last >= seq) else {
            return Ok(false);
        };
        let class = match to {
            RowCommit::Singleton { config_version } => row.class.as_singleton(config_version),
            RowCommit::Group {
                config_version,
                on: GroupOn::Archive,
            } => row.class.as_archive(config_version),
            other => other,
        };
        if row.class == class {
            return Ok(false);
        }
        row.class = class;
        put_journal_tx(&mut tx, self, first, &row)?;
        tx.commit()?;
        #[cfg(any(test, feature = "test-util"))]
        {
            reclass_fault::CHANGED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            reclass_fault::fire_after();
        }
        Ok(true)
    }

    /// Testing only (the simulation's row-version oracle): how many re-tags
    /// ([`Self::reclass_journal_tx`]) have changed a row, in any store of
    /// the process. A change since the last read is the cue to judge the
    /// journal again: a re-tag moves no tip.
    #[cfg(any(test, feature = "test-util"))]
    pub fn reclass_changes() -> u64 {
        reclass_fault::CHANGED.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Plan 43 C1-3: whether an unshipped journal transaction was executed
    /// under lease epoch `epoch`.
    pub fn journal_has_epoch_rows(&self, epoch: u64) -> Result<bool, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_read_fault()?;
        let r = self.db.read_tx();
        Ok(read_journal_tx_heads(&r, self)?
            .iter()
            .any(|(_, h)| h.epoch == epoch))
    }

    /// Plan 43 C1-2: the class of the journal transaction that holds
    /// journal seq `seq` (`None`: no such unshipped transaction).
    pub fn journal_tx_class(&self, seq: u64) -> Result<Option<RowCommit>, MetaError> {
        super::read_faults::check("journal_tx_class")?;
        let r = self.db.read_tx();
        match r.range(&self.journal_tx, ..=tx_key(seq)).next_back() {
            Some(guard) => {
                let (_, v) = guard.into_inner()?;
                let head: JournalTxHead = postcard::from_bytes(&v)?;
                Ok((head.last >= seq).then_some(head.class))
            }
            None => Ok(None),
        }
    }

    /// Plan 43 C1-2: the classes of the unshipped journal transactions that
    /// carry `rid`, oldest first (the simulation's claim check reads the
    /// answering row's class; a shipped row is gone from the journal).
    pub fn journal_classes_of_rid(&self, rid: Rid) -> Result<Vec<RowCommit>, MetaError> {
        Ok(self
            .journal_rows_of_rid(rid)?
            .into_iter()
            .map(|(_, c)| c)
            .collect())
    }

    /// Plan 43 C1-2: `(first journal seq, class)` of the unshipped
    /// transactions that carry `rid`, oldest first.
    pub fn journal_rows_of_rid(&self, rid: Rid) -> Result<Vec<(u64, RowCommit)>, MetaError> {
        super::read_faults::check("journal_rows_of_rid")?;
        let r = self.db.read_tx();
        let rows = read_journal_txs(&r, self)?;
        let by_rid: Vec<(u64, RowCommit)> = rows
            .iter()
            .filter(|(_, row)| row.rid == Some(rid))
            .map(|(first, row)| (*first, row.class))
            .collect();
        if !by_rid.is_empty() {
            return Ok(by_rid);
        }
        // A journaled refusal records no rid of its own in its row (only
        // its `Refused` record names it).
        let mut out = Vec::new();
        for (first, row) in &rows {
            let named = journal_records(&r, self, *first, row.last)?.iter().any(|(_, rec)| {
                matches!(rec, LogRecord::Refused { rid: x, .. } | LogRecord::Completed { rid: x } if *x == rid)
            });
            if named {
                out.push((*first, row.class));
            }
        }
        Ok(out)
    }

    /// The generations of the unshipped journal's rows that this node
    /// assigned stream indices in (its own rows as their delegate; a root's
    /// append of another delegate's row assigns none), read from the
    /// transaction heads alone.
    pub fn journal_own_gens(&self) -> Result<Vec<u64>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        self.take_journal_read_fault()?;
        let r = self.db.read_tx();
        let mut gens: Vec<u64> = read_journal_txs(&r, self)?
            .into_iter()
            .map(|(_, row)| row.gen)
            .filter(|g| *g != 0)
            .collect();
        gens.sort_unstable();
        gens.dedup();
        let mut own = Vec::new();
        for gen in gens {
            if kv_get_tx(&r, &self.local, &deleg_idx_key(gen))?
                .and_then(|v| v.parse::<u64>().ok())
                .is_some_and(|i| i > 0)
            {
                own.push(gen);
            }
        }
        Ok(own)
    }

    /// Plan 46 M0.4: the shipper's guard. A journal row of origin `(gen, idx)`
    /// that this node assigned (`idx` at most what it assigned under `gen`),
    /// whose generation the table does not list and that has no void cut,
    /// would reach the log under a generation the log never granted (an
    /// unstranded row of a grant the takeover took out). Every claim with a
    /// takeover strands such rows; this counts a path that missed one
    /// ([`Meta::unjustified_ships`], `status.ack.unjustified_ships`; the
    /// simulation fails a run that moved it) and trips a debug assertion. It
    /// refuses nothing: a root's append of another delegate's rows (no index
    /// assigned here) and rows after the node's own recall (a void cut) are
    /// not caught, and a missed path must not block the journal head.
    pub(crate) fn check_shippable_origins(
        &self,
        batch: &[(u64, LogRecord)],
    ) -> Result<(), MetaError> {
        if batch.is_empty() {
            return Ok(());
        }
        // The batch's own origins, from its `journal_tx` heads (a walk of the
        // heads between its ends, past the acked watermark): the cost is the
        // batch's. Not an emptiness probe of `journal_origin`: every shipped
        // delegate row leaves a tombstone there until compaction, and a probe
        // from the keyspace's start stepped over all of them on every ship (a
        // root appending a delegate's stream: its segment build grew from
        // about 70 to 800 us over a run, most of its core step).
        let seqs: Vec<u64> = batch.iter().map(|(s, _)| *s).collect();
        let mut origins = self.journal_origins(&seqs)?;
        origins.retain(|(g, _)| *g != 0);
        origins.sort_unstable();
        origins.dedup();
        if origins.is_empty() {
            return Ok(());
        }
        let r = self.db.read_tx();
        let listed: std::collections::BTreeSet<u64> =
            crate::delegation::read_table_tx(&r, self)?.gens().collect();
        for (gen, idx) in origins {
            if listed.contains(&gen) {
                continue;
            }
            let assigned = kv_get_tx(&r, &self.local, &deleg_idx_key(gen))?
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if assigned < idx || kv_get_tx(&r, &self.local, &deleg_void_cut_key(gen))?.is_some() {
                continue;
            }
            self.ship_unjustified
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            tracing::error!(
                gen,
                idx,
                "about to ship a delegate row of a generation the table does not list and that                  has no void cut: the log never granted it (a takeover missed its strand)"
            );
            debug_assert!(
                false,
                "shipping own delegate row ({gen}, {idx}) of an unlisted generation without a void cut"
            );
        }
        Ok(())
    }

    /// Ships counted by [`Self::check_shippable_origins`] (must stay 0).
    pub fn unjustified_ships(&self) -> u64 {
        self.ship_unjustified
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The highest stream index this node assigned under `gen` (0: none).
    pub fn delegate_idx(&self, gen: u64) -> Result<u64, MetaError> {
        super::read_faults::check("delegate_idx")?;
        let r = self.db.read_tx();
        Ok(kv_number_tx(&r, &self.local, &deleg_idx_key(gen))?.unwrap_or(0))
    }

    /// Testing only (the simulation's oracles): every unretired journal row
    /// of generation `gen` as `(idx, class, rid)`, in index order.
    #[cfg(any(test, feature = "test-util"))]
    pub fn delegate_rows_for_audit(
        &self,
        gen: u64,
    ) -> Result<Vec<(u64, RowCommit, Option<Rid>)>, MetaError> {
        let r = self.db.read_tx();
        let mut rows: Vec<(u64, RowCommit, Option<Rid>)> = read_journal_txs(&r, self)?
            .into_iter()
            .filter(|(_, row)| row.gen == gen)
            .map(|(_, row)| (row.idx, row.class, row.rid))
            .collect();
        rows.sort_by_key(|(idx, ..)| *idx);
        Ok(rows)
    }

    /// Testing only (the simulation's row-version oracle): every unretired
    /// journal transaction, in journal order.
    #[cfg(any(test, feature = "test-util"))]
    pub fn journal_rows_for_audit(&self) -> Result<Vec<AuditRow>, MetaError> {
        let r = self.db.read_tx();
        Ok(read_journal_txs(&r, self)?
            .into_iter()
            .map(|(first, row)| AuditRow {
                first,
                epoch: row.epoch,
                gen: row.gen,
                idx: row.idx,
                class: row.class,
            })
            .collect())
    }

    /// Whether this node's takeover gate ended its own generation `gen`
    /// (`Meta::strand_for_takeover` marks every own generation, in the
    /// strand's transaction): the rows it executed as the delegate were
    /// re-appended under the generation or replayed by rid, and the node
    /// never executes in it again. Never cleared (generations are not
    /// reused, ADR-43). The stream has no hole: its counter is the log's
    /// ([`local::end_own_streams_at_log_tx`]).
    pub fn deleg_ended_at_gate(&self, gen: u64) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        deleg_ended_at_gate_tx(&r, &self.local, gen)
    }

    /// Whether this node's takeover gate left own rows of generation `gen` to
    /// the replay by rid (`ReshipReport::own_halted_gens`, marked in the
    /// re-ship's transaction): a claim journals no release row for it.
    pub fn deleg_claim_replayed(&self, gen: u64) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &deleg_claim_replayed_key(gen))?.is_some())
    }

    /// Tests: mark `gen` as [`Self::deleg_claim_replayed`].
    #[cfg(any(test, feature = "test-util"))]
    pub fn mark_claim_replayed_for_tests(&self, gen: u64) {
        let mut tx = self.db.write_tx();
        mark_deleg_claim_replayed_tx(&mut tx, &self.local, gen);
        tx.commit().unwrap();
    }

    /// ADR-132: this node's own stream `gen` had a backup in play while this
    /// node was the root: nothing in it is confirmed on this disk alone again,
    /// whoever is the root. An unreadable mark is the caller's to take as set.
    pub fn deleg_backed(&self, gen: u64) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &deleg_backed_key(gen))?.is_some())
    }

    /// Set the mark of [`Self::deleg_backed`]. Synced before this returns: no
    /// backup is listed before. Never cleared (generations are not reused,
    /// ADR-43).
    pub fn mark_deleg_backed(&self, gen: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(&mut tx, &self.local, &deleg_backed_key(gen), "1");
        tx.commit()?;
        self.sync()
    }

    /// Plan 43 C2e follow-up: this node, the delegate of `gen`, holds a grant
    /// of it on boot `boot`, synced before it executes under it. A process
    /// that restarts on the same boot finds its journal as the last one left
    /// it (commits reach the OS on commit, `Meta::sync`); one that restarts
    /// after a reboot may have lost its unsynced end, rows it acknowledged,
    /// and does not take the generation up again
    /// ([`Meta::deleg_held_boot`]).
    pub fn deleg_note_held(&self, gen: u64, boot: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        kv_set_tx(
            &mut tx,
            &self.local,
            &deleg_held_key(gen),
            &boot.to_string(),
        );
        tx.commit()?;
        self.sync()
    }

    /// The boot this node last held a grant of `gen` on (`None`: never).
    pub fn deleg_held_boot(&self, gen: u64) -> Result<Option<u64>, MetaError> {
        let r = self.db.read_tx();
        Ok(kv_get_tx(&r, &self.local, &deleg_held_key(gen))?.and_then(|v| v.parse::<u64>().ok()))
    }

    /// Phase 2b: the highest index of `gen` in the log as this replica
    /// holds it (see [`deleg_log_idx_key`]).
    pub fn log_stream_idx(&self, gen: u64) -> Result<u64, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_log_stream_idx_fault(gen)?;
        let r = self.db.read_tx();
        Ok(kv_number_tx(&r, &self.local, &deleg_log_idx_key(gen))?.unwrap_or(0))
    }

    /// Plan 43 C2: the cut the log's `DelegateNodeEnded` record of generation `gen`
    /// carried, as this replica applied it from the log: `None` for a
    /// generation not ended by one (live, or ended as an orphan: never granted
    /// in the log).
    pub fn void_cut(&self, gen: u64) -> Result<Option<u64>, MetaError> {
        let r = self.db.read_tx();
        kv_number_tx(&r, &self.local, &deleg_void_cut_key(gen))
    }

    /// Every generation this replica keeps a log index
    /// ([`deleg_log_idx_key`]) or a void cut ([`deleg_void_cut_key`]) of:
    /// what the restart seeds the session from ([`Meta::open`]). Numbers
    /// are sparse (ADR-43), so the keys are scanned, not a range walked.
    pub(crate) fn persisted_generations(
        &self,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        let r = self.db.read_tx();
        let mut out = std::collections::BTreeSet::new();
        for prefix in [DELEG_LOG_IDX_PREFIX, DELEG_VOID_CUT_PREFIX] {
            for guard in r.prefix(&self.local, prefix.as_bytes()) {
                let (k, _) = guard.into_inner()?;
                if let Some(gen) = std::str::from_utf8(&k)
                    .ok()
                    .and_then(|k| k.strip_prefix(prefix))
                    .and_then(|g| g.parse::<u64>().ok())
                {
                    out.insert(gen);
                }
            }
        }
        Ok(out)
    }

    /// WP6.2b: this node released its own stream `gen` whole and the log
    /// has not ended it yet (the node-local mark). `Err`: unreadable; the
    /// caller fails closed.
    pub fn released_whole(&self, gen: u64) -> Result<bool, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        self.take_released_mark_fault()?;
        let r = self.db.read_tx();
        released_whole_tx(&r, &self.local, gen)
    }

    /// WP6.2b (review MUST 6): mark the generation released whole without a
    /// release row, in a transaction of its own: a recall answered rowless
    /// for a stream this process never installed, whose hand-back would
    /// otherwise live in memory only. Cleared by the log's end as the row's
    /// mark is. The mark is *synced* before this returns (a commit reaches
    /// the OS, not the disk; a reboot between the answer and the log's end
    /// would lose it, and no `deleg_held` record exists for a stream never
    /// installed to say so, as [`Self::deleg_note_held`] and
    /// `next_delegation_gen` sync what they act on). The caller answers the
    /// recall only once this has returned `Ok`; on `Err` it answers nothing
    /// and the root's repeat tries again.
    ///
    /// A mark already present is not written again (a repeated recall), but
    /// still synced: the attempt that wrote it may have failed its sync.
    pub fn mark_released_whole(&self, gen: u64) -> Result<(), MetaError> {
        let present = {
            let r = self.db.read_tx();
            released_whole_tx(&r, &self.local, gen)?
        };
        if !present {
            #[cfg(any(test, feature = "test-util"))]
            self.take_released_mark_write_fault()?;
            let mut tx = self.db.write_tx();
            // Raised before the commit (it only gates clears: a flag up
            // with no key costs one seek, and the next scan lowers it).
            self.released_whole_any.store(true, Ordering::Release);
            mark_released_whole_tx(&mut tx, &self.local, gen);
            tx.commit()?;
        }
        #[cfg(any(test, feature = "test-util"))]
        self.take_released_mark_sync_fault()?;
        self.sync()
    }

    /// At open: raise [`Meta::released_whole_any`] when a mark was left by a
    /// previous process.
    pub(crate) fn load_released_whole_flag(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        if r.prefix(&self.local, DELEG_RELEASED_WHOLE_PREFIX.as_bytes())
            .next()
            .is_some()
        {
            self.released_whole_any.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// The generations carrying a released-whole mark.
    pub(crate) fn released_whole_gens_tx(
        &self,
        r: &impl Readable,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        let mut out = std::collections::BTreeSet::new();
        for guard in r.prefix(&self.local, DELEG_RELEASED_WHOLE_PREFIX.as_bytes()) {
            let (k, _) = guard.into_inner()?;
            if let Some(gen) = std::str::from_utf8(&k)
                .ok()
                .and_then(|k| k.strip_prefix(DELEG_RELEASED_WHOLE_PREFIX))
                .and_then(|g| g.parse::<u64>().ok())
            {
                out.insert(gen);
            }
        }
        Ok(out)
    }

    /// WP6.2b: the generations whose own end this node journaled (the
    /// root's own stream, ADR-55) and ships in `journal_seqs` leave the
    /// marks: the ack of a shipped row is where that end is in the log.
    /// Never at the journal-time end, which may strand.
    ///
    /// The shipped rows are read only while a `DelegateNodeEnded` this node
    /// journaled is still unacked (`KV_DELEGATE_ENDS_UNACKED`, raised where
    /// `journal::append_tx` journals one, lowered here at its ack, in
    /// `journal::ack_upto`, and where a strand takes the row back out): with
    /// none (the common ship) the ack reads no row. The count is a superset
    /// of the marked generations' ends (a mark may be written after the end
    /// is journaled), so it never skips a needed clear. It moves in the transaction of
    /// the row it counts, so an aborted one leaves it as it was.
    ///
    /// The marks are scanned only while the flag may be up. A scan that
    /// finds none lowers it: under the writer lock no raise and no scan
    /// overlap, so the flag is down only when no key exists, an abort of
    /// this transaction or not.
    pub(crate) fn clear_marks_of_shipped_ends_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        journal_seqs: &[u64],
    ) -> Result<(), MetaError> {
        if crate::store::counter_get(&*tx, &self.local, crate::store::KV_DELEGATE_ENDS_UNACKED)?
            == 0
        {
            return Ok(());
        }
        let marked = if self.released_whole_any.load(Ordering::Acquire) {
            let marked = self.released_whole_gens_tx(&*tx)?;
            if marked.is_empty() {
                self.released_whole_any.store(false, Ordering::Release);
            }
            marked
        } else {
            Default::default()
        };
        let mut ended = 0i64;
        for seq in journal_seqs {
            let Some(v) = tx.get(&self.journal_ks, journal::seq_key(*seq))? else {
                continue;
            };
            #[cfg(any(test, feature = "test-util"))]
            self.clear_rows_decoded
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if let LogRecord::DelegateNodeEnded { gen, .. } = LogRecord::from_postcard(&v)? {
                ended += 1;
                if marked.contains(&gen) {
                    clear_released_whole_tx(tx, &self.local, gen)?;
                }
            }
        }
        crate::store::counter_add_tx(
            tx,
            &self.local,
            crate::store::KV_DELEGATE_ENDS_UNACKED,
            -ended,
        )
    }

    /// Tests only: how many shipped rows [`Self::clear_marks_of_shipped_ends_tx`]
    /// has read and decoded.
    #[cfg(any(test, feature = "test-util"))]
    pub fn clear_rows_decoded_for_tests(&self) -> u64 {
        self.clear_rows_decoded
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Plan 46 M1.3 step 15b (ADR-64): the subtrees this node's stream `gen`
    /// cut and has not released (empty: none). Node-local; the holder's own
    /// view of what it stopped executing in. Fails closed: a key that cannot
    /// be read or parsed counts every subtree of the stream as cut.
    pub fn own_cut_dirs(&self, gen: u64) -> std::collections::BTreeSet<Ino> {
        if !self.own_cut_any.load(Ordering::Acquire) {
            return Default::default();
        }
        // The table of the fallback is the cut's own snapshot: a later one may
        // no longer list the stream. (A stream that one does not list holds
        // no subtree to cut.)
        self.must_read(|| {
            let view = self.ownership_view();
            let dirs = match own_cut_dirs_tx(view.snapshot(), &self.local, gen) {
                Ok(dirs) => dirs,
                Err(error) => {
                    tracing::error!(%error, gen, "the own-cut key cannot be read: every subtree of the stream is taken as cut");
                    view.subtrees_of(gen).unwrap_or_default()
                }
            };
            view.done(dirs)
        })
    }

    /// The generations this node holds an own-cut key for, with their
    /// subtrees (the raw read behind [`Self::delegation_table`]'s view);
    /// `None`: a key whose value cannot be parsed, so every subtree of the
    /// stream (fail closed). An error: the scan or a key name failed.
    #[allow(clippy::type_complexity)]
    pub(crate) fn own_cuts_tx(
        &self,
        r: &impl Readable,
    ) -> Result<Vec<(u64, Option<std::collections::BTreeSet<Ino>>)>, MetaError> {
        let mut out = Vec::new();
        for guard in r.prefix(&self.local, DELEG_OWN_CUT_PREFIX.as_bytes()) {
            let (k, v) = guard.into_inner()?;
            let gen = std::str::from_utf8(&k)
                .ok()
                .and_then(|k| k.strip_prefix(DELEG_OWN_CUT_PREFIX))
                .and_then(|g| g.parse::<u64>().ok())
                .ok_or_else(|| MetaError::Invalid("an own-cut key with no generation".into()))?;
            match parse_own_cut(&String::from_utf8_lossy(&v)) {
                Some(dirs) if dirs.is_empty() => {}
                dirs => out.push((gen, dirs)),
            }
        }
        Ok(out)
    }

    /// At open: raise [`Meta::own_cut_any`] when a `deleg_own_cut` key was
    /// left by a previous process.
    pub(crate) fn load_own_cut_flag(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let mut gens = std::collections::BTreeSet::new();
        for guard in r.prefix(&self.local, DELEG_OWN_CUT_PREFIX.as_bytes()) {
            let (k, _) = guard.into_inner()?;
            if let Some(gen) = std::str::from_utf8(&k)
                .ok()
                .and_then(|k| k.strip_prefix(DELEG_OWN_CUT_PREFIX))
                .and_then(|g| g.parse::<u64>().ok())
            {
                gens.insert(gen);
            }
        }
        if !gens.is_empty() {
            self.own_cut_gens
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend(gens);
            self.own_cut_any.store(true, Ordering::Release);
        }
        Ok(())
    }

    /// ADR-64's store fence: an execution as the delegate of `gen` touching a
    /// subtree this node's stream cut is refused (`NotAdmitted`, nothing
    /// written) and counted ([`Self::take_deleg_exec_in_cut`]). The core
    /// never admits one (its view forgets the subtree at the cut); this is
    /// the belt. The keys are judged on the raw fold.
    fn refuse_in_cut(&self, op: &MutateOp, gen: u64) -> Result<(), MetaError> {
        if !self.own_cut_any.load(Ordering::Acquire) {
            return Ok(());
        }
        // It can refuse, so it never waits: a read error, or an unreadable
        // cut key, counts as touching the cut.
        let touches = self.ownership_read(|view| {
            match own_cut_dirs_tx(view.snapshot(), &self.local, gen) {
                Ok(dirs) if dirs.is_empty() => return false,
                Ok(_) => {}
                Err(error) => {
                    tracing::error!(%error, gen, "the own-cut key cannot be read: refusing the execution");
                    return true;
                }
            }
            view.table_folded().touches_cut(view, &view.keys_of(op), gen)
        });
        match touches {
            Ok(false) => Ok(()),
            Ok(true) => {
                self.deleg_exec_in_cut.fetch_add(1, Ordering::Relaxed);
                Err(MetaError::NotAdmitted)
            }
            Err(_) => Err(MetaError::NotAdmitted),
        }
    }

    /// L1: the `(epoch, idx)` of generation `gen`'s newest own row whose root
    /// append the pre-S3 stream delivered here ([`deleg_streamed_key`]);
    /// `None` when there is none, or after the log's `DelegateNodeEnded`
    /// of the generation (never after a streamed one).
    pub fn deleg_streamed(&self, gen: u64) -> Result<Option<(u64, u64)>, MetaError> {
        let r = self.db.read_tx();
        deleg_streamed_tx(&r, &self.local, gen)
    }

    /// Path B: the generations not in `live` whose transactions this
    /// journal still holds (a delegation origin, unshipped) and whose end
    /// this replica has not applied from the log ([`Meta::void_cut`]: no
    /// cut persisted). A delegate can learn such an end ahead of the log
    /// (the root's stream installs its `DelegateNodeEnded` speculatively); its rows
    /// past the cut leave the journal only when the record's segment is
    /// applied (the strand), and until then they are in this replica's
    /// state.
    pub fn deleg_gens_awaiting_end(
        &self,
        live: &std::collections::BTreeSet<u64>,
    ) -> Result<Vec<u64>, MetaError> {
        let (r, floors) = self.origin_snapshot(OriginFloors::clone);
        gens_awaiting_end(&r, self, &floors, live)
    }

    /// Raise the persisted log index of `gen` to `idx` (only raised).
    pub fn note_log_idx(&self, gen: u64, idx: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        bump_log_idx_tx(&mut tx, self, gen, idx)?;
        tx.commit()?;
        self.flush_held_releases();
        Ok(())
    }

    /// Plan 30 §M11: the root appends one of a delegate's transactions
    /// (validated by the delegate; no re-validation) into its own
    /// journal with the delegate's origin and `deps`, completing `rid`
    /// once. A rid the log or this journal already completed is skipped
    /// (`Ok(false)`).
    ///
    /// Plan 46 M1.2 step 4 (C3-1): the transaction is journaled verbatim,
    /// the records as streamed and in the order streamed (an `Atime` row,
    /// an atime-only transaction, a `Refused`, an `InboxAck` and each
    /// `Completed` included), under the delegate's `(gen, idx)`, with its
    /// rid and no op. The apply is tolerant: a record that does not apply
    /// is journaled all the same and counted
    /// ([`Meta::take_deleg_append_skipped`]).
    ///
    /// Plan 45 §12 O1: a rid this root holds a live shadow of (it
    /// forwarded the op to the delegate and installed the reply) is
    /// neither skipped nor applied over the shadow: the shadow is taken
    /// out by rid and the transaction journaled in its place, with what
    /// the root installed after it redone on top
    /// (`spec::unwind_shadow_for_append_tx`). A shadow writes no
    /// `completed` row, so the dedup above never saw it, and the records
    /// re-applied over later speculation of the same names: a second
    /// exchange of the pair swapped back, a `create a` after `rename a b`
    /// moved over `b`. A refusal of such a rid strands the shadow
    /// (M2, `Meta::journal_refusal_over_shadow`).
    pub fn apply_delegate_tx(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        gen: u64,
        idx: u64,
        deps: crate::session::Position,
    ) -> Result<bool, MetaError> {
        // Plan 46 M1.1 step 4: the root's append of a delegate's row is
        // stamped with the configuration of the generation in force where
        // it is journaled: the `DelegateNodeGroup` version this replica has applied
        // (the same `Singleton` tag as before: the replay and member-copy
        // rules read it, M2.1), not a version-0 placeholder.
        let _class = journal::PendingClass::current()
            .is_none()
            .then(|| journal::PendingClass::set_stream_version(RowCommit::LONE));
        // A delegate's refusal (see `delegate_refusal`) is a `Refused`
        // row of its own: journaled here the same way, under the
        // stream's origin.
        if let [LogRecord::Refused { rid: r, code }] = records {
            if self.completed_position(*r)?.is_some() {
                // The rid ran: the row is skipped, not lost, and its index is
                // appended all the same. (A rid refused here already is
                // journaled once more: a refusal of the root's own that never
                // ships would leave the index over a row the log lacks, which
                // the delegate does not stream again.)
                self.note_log_idx(gen, idx)?;
                return Ok(false);
            }
            // Plan 45 §12 M2: a live shadow of the refused rid (the root
            // forwarded the op and installed the delegate's acceptance,
            // which `repair drop-held` on the delegate then let go) is
            // stranded by rid in the same transaction.
            let _d = journal::PendingDelegate::set(gen, Some(idx), deps);
            self.journal_refusal_over_shadow(*r, *code)?;
            self.note_log_idx(gen, idx)?;
            return Ok(true);
        }
        if let Some(rid) = rid {
            match self.completed_outcome(rid)? {
                Some(CompletedOutcome::Executed { .. }) => {
                    self.note_log_idx(gen, idx)?;
                    return Ok(false);
                }
                // The log refused the rid, and its requester may have been
                // told: a stream row that runs it contradicts that. ADR-47
                // excludes one; should one arrive all the same, nothing is
                // appended, so the generation stops at this row.
                Some(CompletedOutcome::Refused { code })
                    if !self.over_refusal_appends.load(Ordering::Relaxed)
                        && records
                            .iter()
                            .any(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid)) =>
                {
                    let first = self
                        .over_refusal_rows
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert((gen, idx));
                    if first {
                        self.deleg_append_over_refusal
                            .fetch_add(1, Ordering::Relaxed);
                        tracing::error!(
                            ?rid,
                            %code,
                            gen = %crate::delegation::GenLabel::of(gen),
                            idx,
                            "a delegate's stream runs an op the log refused: nothing from this \
                             row on is appended. Change nothing, keep every node's data folder, don't \
                             restart or unmount anything until you have saved the logs, and follow docs/how-to-guides/operations/stuck-changes.md"
                        );
                    }
                    return Err(MetaError::Invalid(
                        "stream row contradicts a logged refusal".into(),
                    ));
                }
                Some(CompletedOutcome::Refused { .. }) | None => {}
            }
        }
        let _d = journal::PendingDelegate::set(gen, Some(idx), deps);
        self.apply_records_journaled_inner(records, rid, Journaled::Appended)?;
        // ADR-59 part B: a stream holder's `DropHeld` (the row at the seed's
        // index) fills the stream's other rolled-back positions; the root
        // counts them as it counts the append (before raising the index, so
        // the raise passes the fills right above it).
        let fills: Vec<(u64, u64)> = records
            .iter()
            .flat_map(|rec| rec.stream_fills().iter().copied())
            .collect();
        if !fills.is_empty() {
            let mut tx = self.db.write_tx();
            self.note_drop_fills_tx(&mut tx, &fills)?;
            tx.commit()?;
            self.note_drop_fills(&fills);
        }
        self.note_log_idx(gen, idx)?;
        Ok(true)
    }

    /// Plan 30 §M9 × §M11: a takeover re-journals one of its
    /// predecessor's backed-up transactions ([`Self::apply_adopted_records`])
    /// under the delegation origin `(gen, idx)` the predecessor journaled
    /// it with (`gen` 0: the predecessor's own row). The successor's
    /// segment then names the origin, as the predecessor's would have:
    /// the delegate retires its row by it and every replica's
    /// per-generation index (this node's `log_stream_idx`, the inherited
    /// cursor, included) advances.
    pub fn apply_adopted_records_from(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        (gen, idx): (u64, u64),
    ) -> Result<(), MetaError> {
        if gen == 0 {
            return self.apply_adopted_records(records, rid);
        }
        {
            let _d = journal::PendingDelegate::set(gen, Some(idx), crate::session::Position::ZERO);
            self.apply_adopted_records(records, rid)?;
        }
        self.note_log_idx(gen, idx)
    }

    /// Plan 46 M1.2 step 10: the delegate of `gen` journals `records` (a
    /// `SubtreeReleased` per released subtree, or one `StreamReleased`) as
    /// the next transaction of its stream, with no rid and no op: the root
    /// appends it like any other row, and the table of every replica that
    /// applies it forgets the subtrees. Returns the stream index.
    pub fn delegate_release(
        &self,
        records: &[LogRecord],
        gen: u64,
        deps: crate::session::Position,
    ) -> Result<u64, MetaError> {
        // The one write the gate fence of `begin_local` lets through on a
        // generation the takeover gate ended: `set_release` refuses anything
        // but release records, before a row.
        let _d = journal::PendingDelegate::set_release(gen, deps, records)?;
        self.note_sticky_release(records, gen)?;
        // WP6.2b: a whole release marks the stream in this transaction.
        let whole = records
            .iter()
            .any(|r| matches!(r, LogRecord::StreamReleased { .. }));
        let _w = whole.then(|| journal::PendingOwnRelease::set(gen));
        // Fenced before the writer lock is asked for, so that a write queued
        // for it is refused whether it is served before the row or after.
        let fenced = whole && self.fence_stream(gen);
        let done = self.apply_records_journaled_inner(records, None, Journaled::Plain);
        if done.is_err() && fenced {
            self.unfence_stream(gen);
        }
        done?;
        // (The row is in the stream now: it ends it, and the fence stays even
        // if its index can't be read.)
        self.delegate_idx(gen)
    }

    /// Which subtrees that `records` release are sticky, before the row makes the
    /// table forget them ([`StickyReleased`]). In a transaction of its own:
    /// without the row the note says nothing.
    fn note_sticky_release(&self, records: &[LogRecord], gen: u64) -> Result<(), MetaError> {
        let table = self.delegation_table_folded();
        let sticky: std::collections::BTreeSet<Ino> = table
            .streams()
            .filter(|s| s.gen == gen)
            .flat_map(|s| s.subtrees)
            .filter(|(_, kind)| *kind == crate::record::SubtreeKind::Sticky)
            .map(|(dir, _)| dir)
            .collect();
        if sticky.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        note_sticky_release_tx(&mut tx, &self.local, records, gen, &sticky)?;
        Ok(tx.commit()?)
    }

    /// The end of this node's stream `gen` for a release that writes no row
    /// (its cut). Under the writer lock: fences `gen` against any later
    /// execution (`Meta::begin_local`), writes the released-whole mark (what
    /// keeps a restarted process from taking the stream up again,
    /// [`Meta::released_whole`]) and only then reads the index of its last
    /// execution. So every write in its transaction, tagged or not, has
    /// committed at or below the index, and every one still queued for the
    /// lock is refused unwritten and goes through the core: nothing lands
    /// above an end that is reported and whose lock grants are handed back.
    /// The mark is synced; `Err` from the commit, the sync or the read
    /// (nothing is released and the fence is lifted here, as nothing else
    /// lifts it before a restart): the
    /// caller answers nothing and the root asks again. Blocks for the
    /// transaction that holds the lock, as every journal write of the core
    /// does, and for one sync. Must not be called inside a write transaction
    /// of this thread. `set_settle_at_release_for_tests(false)`, the
    /// control, reads the index first and fences nothing.
    pub fn end_stream_at_release(&self, gen: u64) -> Result<u64, MetaError> {
        if !self.locks.settles_at_release() {
            let early = self.delegate_idx(gen)?;
            self.mark_released_whole(gen)?;
            return Ok(early);
        }
        #[cfg(any(test, feature = "test-util"))]
        self.take_released_mark_write_fault()?;
        let pinned = self.locks.has_pins();
        let mut tx = self.db.write_tx();
        if pinned {
            self.locks.with_stats(|s| s.settle_waits += 1);
        }
        let fenced = self.fence_stream(gen);
        // Raised before the commit, as `mark_released_whole` does.
        self.released_whole_any.store(true, Ordering::Release);
        mark_released_whole_tx(&mut tx, &self.local, gen);
        let done = tx.commit().map_err(MetaError::from).and_then(|()| {
            #[cfg(any(test, feature = "test-util"))]
            self.take_released_mark_sync_fault()?;
            self.sync()?;
            self.delegate_idx(gen)
        });
        if done.is_err() && fenced {
            self.unfence_stream(gen);
        }
        done
    }

    /// `true`: newly fenced.
    fn fence_stream(&self, gen: u64) -> bool {
        self.fenced_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(gen)
    }

    fn unfence_stream(&self, gen: u64) {
        self.fenced_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&gen);
    }

    pub(crate) fn stream_fenced(&self, gen: u64) -> bool {
        self.fenced_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&gen)
    }

    /// Plan 46 M1.3 step 15b (ADR-64): the delegate of `gen` journals its
    /// `ReleaseCut` for `dirs` as the next transaction of its stream, with
    /// no rid and no op: it stopped executing under them after index `at`.
    /// The table of every replica that applies the row marks the subtrees
    /// cut; here, in the same transaction, the node-local `deleg_own_cut`
    /// key is written, which takes the subtrees out of this node's own view
    /// ([`Self::delegation_table`]) from this commit on. Returns the stream
    /// index.
    ///
    /// `node` is the holder's id, which the store does not know. A cut is not
    /// a release: it goes through the gate fence of `begin_local` like any
    /// execution, so a generation the takeover gate ended refuses it
    /// (`MetaError::NotAdmitted`, nothing written; such a stream releases
    /// rowless).
    pub fn delegate_cut(
        &self,
        node: u64,
        gen: u64,
        dirs: &[Ino],
        at: u64,
        deps: crate::session::Position,
    ) -> Result<u64, MetaError> {
        let mut dirs = dirs.to_vec();
        dirs.sort_unstable();
        dirs.dedup();
        let record = LogRecord::ReleaseCut {
            node,
            gen,
            dirs,
            at,
        };
        let _d = journal::PendingDelegate::set_without_op(gen, deps);
        let _c = journal::PendingOwnCut::set(gen);
        // Raised before the commit: a reader that sees it clear is one the
        // commit has not reached.
        self.own_cut_any.store(true, Ordering::Release);
        self.apply_records_journaled_inner(&[record], None, Journaled::Plain)?;
        self.delegate_idx(gen)
    }

    /// Plan 30 §M11: a delegate's refusal of `rid` (plan 30 §M9's
    /// journaled `Refused` row), as the next transaction of stream
    /// `gen` — the root appends it like any other, so a retry by rid
    /// anywhere finds the same code. Returns the stream index.
    pub fn delegate_refusal(
        &self,
        rid: Rid,
        code: constellation_types::Code,
        gen: u64,
        deps: crate::session::Position,
    ) -> Result<u64, MetaError> {
        let _d = journal::PendingDelegate::set_without_op(gen, deps);
        self.journal_refusal(rid, code, None)?;
        self.delegate_idx(gen)
    }

    /// Plan 30 §M11: this node's unretired transactions of delegation
    /// stream `gen` from index `from_idx` on, oldest first, at most
    /// `max_rows` journal rows (whole transactions).
    ///
    /// The batch stops before the first transaction whose manifest names
    /// a chunk still pending here (`store::remote`: a non-owner forwarded
    /// it under `--write-mode back`, or this node's own write-back): the
    /// root appends what it is sent without re-validating, and so does
    /// the root with a sealed backup's tail, so neither the stream nor
    /// the backup may carry a manifest before its chunks are in S3. The
    /// stream's order is kept: what follows waits too.
    pub fn delegate_txs_from(
        &self,
        gen: u64,
        from_idx: u64,
        max_rows: usize,
    ) -> Result<Vec<DelegateTx>, MetaError> {
        super::read_faults::check("delegate_txs_from")?;
        let r = self.db.read_tx();
        let mut pending = crate::store::remote::PendingView::new(&r, self)?;
        let gate = self.ship_gate();
        let mut out = Vec::new();
        let mut rows = 0usize;
        // ADR-59 part B: the drops this node decided as the stream's holder.
        // The rows their records name are never sent (each record stands at
        // its seed's index, and fills the rest), and nothing above the lowest
        // record until its apply strands them (then the next lowest governs).
        let mut named: std::collections::BTreeSet<u64> = std::collections::BTreeSet::new();
        let mut lowest: Option<u64> = None;
        for (g, at, rows) in super::held::stream_drops_tx(&r, self)? {
            if g == gen {
                named.extend(rows);
                lowest = Some(lowest.map_or(at, |low| low.min(at)));
            }
        }
        // In index order from `from_idx`, read by origin
        // (`journal_origin`): the cost is the batch's, not the whole
        // outstanding stream's (a delegate far ahead of the log read
        // every one of its rows, ops and all, for every batch).
        let txs: Box<dyn Iterator<Item = Result<(u64, u64), MetaError>>> = if gen == 0 {
            Box::new(
                self.journal_txs_of_gen_scan(&r, 0, from_idx)?
                    .into_iter()
                    .map(Ok),
            )
        } else {
            Box::new(journal_origins_from(&r, self, gen, from_idx)?)
        };
        for found in txs {
            let (_, first) = found?;
            let Some(row) = get_journal_tx(&r, self, first)? else {
                continue;
            };
            if row.gen != gen || row.idx < from_idx {
                continue;
            }
            if named.contains(&first) {
                continue;
            }
            if lowest.is_some_and(|at| row.idx > at) {
                break;
            }
            self.note_local_rows_read(1);
            let records: Vec<LogRecord> = journal_records(&r, self, first, row.last)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            if pending.names_pending(&records)? {
                break;
            }
            // In S3 once is not in S3 now (`store::ship_gate`).
            if let Some(gate) = &gate {
                let spec_seq = get_journal_tx_head(&r, self, first)?.and_then(|h| h.spec_seq);
                if !self.gate_stream_tx(&r, &**gate, (first, spec_seq), &records)? {
                    break;
                }
            }
            rows += records.len();
            out.push(DelegateTx {
                idx: row.idx,
                rid: row.rid,
                records,
                deps: row.deps,
            });
            if rows >= max_rows {
                break;
            }
        }
        Ok(out)
    }

    /// `(idx, first)` of every transaction of generation `gen` at index
    /// `from_idx` or above, by a walk of the whole journal, in index order
    /// (journal order within one index): what [`Self::delegate_txs_from`]
    /// reads for `gen` 0, which `journal_origin` does not index.
    fn journal_txs_of_gen_scan(
        &self,
        r: &impl Readable,
        gen: u64,
        from_idx: u64,
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        let mut txs: Vec<(u64, u64)> = read_journal_tx_heads(r, self)?
            .into_iter()
            .filter(|(_, h)| h.gen == gen && h.idx >= from_idx)
            .map(|(first, h)| (h.idx, first))
            .collect();
        txs.sort_by_key(|(idx, _)| *idx);
        Ok(txs)
    }

    /// Plan 30 §M11: the delegation origin of each journal row in
    /// `seqs` (`(0, 0)` for this node's own rows), for the segment
    /// envelope.
    ///
    /// A transaction's journal seqs are one run, so a seq's is the one
    /// starting at or below it (past the acked watermark) if it reaches
    /// that far. Ascending `seqs` over a dense run (a ship: whole
    /// transactions from the journal's head) are matched in one walk of
    /// the heads between their ends; others take a seek per transaction
    /// they fall in. Never a walk of every outstanding head per seq.
    pub fn journal_origins(&self, seqs: &[u64]) -> Result<Vec<(u64, u64)>, MetaError> {
        super::read_faults::check("journal_origins")?;
        let r = self.db.read_tx();
        let from = journal::acked_watermark(&r, &self.local)?.saturating_add(1);
        let origin = |found: Option<(u64, JournalTxHead)>, seq: u64| {
            found
                .filter(|(first, h)| *first <= seq && seq <= h.last)
                .map(|(_, h)| (h.gen, h.idx))
                .unwrap_or((0, 0))
        };
        let decode = |guard: fjall::Guard| -> Result<(u64, JournalTxHead), MetaError> {
            let (k, v) = guard.into_inner()?;
            self.note_local_rows_read(1);
            Ok((decode_tx_key(&k)?, postcard::from_bytes(&v)?))
        };
        // The transaction starting at or below `seq`, past the watermark.
        let floor = |seq: u64| -> Result<Option<(u64, JournalTxHead)>, MetaError> {
            if seq < from {
                return Ok(None);
            }
            r.range(&self.journal_tx, tx_key(from)..=tx_key(seq))
                .next_back()
                .map(decode)
                .transpose()
        };
        let mut out = Vec::with_capacity(seqs.len());
        let (Some(&lo), Some(&hi)) = (seqs.first(), seqs.last()) else {
            return Ok(out);
        };
        let ascending = seqs.windows(2).all(|w| w[0] <= w[1]);
        if ascending && hi - lo < 2 * seqs.len() as u64 {
            // `at`: the transaction starting at or below the current seq;
            // `next`: the first one after it.
            let mut at = floor(lo)?;
            let start = at.map_or(from.max(lo), |(first, _)| first.saturating_add(1));
            // Nothing after `at` when it starts at `hi` (an empty range,
            // not an inverted one).
            let mut heads = (start <= hi)
                .then(|| r.range(&self.journal_tx, tx_key(start)..=tx_key(hi)))
                .into_iter()
                .flatten();
            let mut next = heads.next().map(decode).transpose()?;
            for &seq in seqs {
                while let Some(n) = next.filter(|(first, _)| *first <= seq) {
                    at = Some(n);
                    next = heads.next().map(decode).transpose()?;
                }
                out.push(origin(at, seq));
            }
            return Ok(out);
        }
        let mut at: Option<(u64, JournalTxHead)> = None;
        for &seq in seqs {
            if !at.is_some_and(|(first, h)| first <= seq && seq <= h.last) {
                at = floor(seq)?;
            }
            out.push(origin(at, seq));
        }
        Ok(out)
    }

    /// The `deps` of this delegate's transactions of `gen` still in the
    /// journal from index `from` on, in index order: where a dependency
    /// lost with another generation first appears (`Core::deleg_find_lost`).
    /// Each row's `journal_tx` entry is decoded (its op with it, which
    /// precedes the `deps`), not its records. The caller reads only the
    /// rows no batch has read yet.
    pub fn delegate_deps_from(
        &self,
        gen: u64,
        from: u64,
    ) -> Result<Vec<(u64, crate::session::Position)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for found in journal_origins_from(&r, self, gen, from)? {
            let (idx, first) = found?;
            if let Some(row) = get_journal_tx(&r, self, first)? {
                if row.gen == gen {
                    out.push((idx, row.deps));
                }
            }
        }
        Ok(out)
    }

    /// Plan 43 C3: [`Meta::holder_append_tip`]'s value: an upper bound of
    /// the journal seqs of this node's delegation rows journaled as a lease
    /// holder (0: none). One atomic load.
    pub fn holder_append_tip(&self) -> u64 {
        self.holder_append_tip
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Whether every row this node appended as the root has shipped (a store
    /// error: no).
    pub fn appends_shipped(&self) -> bool {
        self.journal_acked_seq()
            .is_ok_and(|shipped| self.holder_append_tip() <= shipped)
    }

    /// Plan 43 C3: this node's unshipped transactions of delegation origin
    /// `gen` journaled as a root (`appended`), as `(idx, last journal seq)` in
    /// index order: one range read over `journal_origin`, a head per row.
    pub fn holder_appends(&self, gen: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        self.holder_appends_from(gen, 0)
    }

    /// [`Self::holder_appends`] from stream index `from` on: one seek past
    /// the rows below it (the generation's shipped history, whose deleted
    /// `journal_origin` keys a scan from 0 walks).
    pub fn holder_appends_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        if gen == 0 {
            return Ok(Vec::new());
        }
        self.holder_scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (r, floor) = self.origin_snapshot(|floors| floors.get(&gen).map(|f| f.floor));
        let mut out = Vec::new();
        let Some(floor) = floor else {
            debug_assert!(
                matches!(first_origin_idx(&r, self, gen, 0), Ok(None)),
                "generation {gen} has keys and no floor"
            );
            return Ok(out);
        };
        #[cfg(test)]
        probe::WALKS.with(|w| w.borrow_mut().push((gen, from.max(floor))));
        for found in journal_origins_from(&r, self, gen, from.max(floor))? {
            let (idx, first) = found?;
            if let Some(head) = get_journal_tx_head(&r, self, first)? {
                if head.appended {
                    out.push((idx, head.last));
                }
            }
        }
        Ok(out)
    }

    /// ADR-87: this node's unshipped transactions of delegation origin `gen`
    /// from stream index `from` on, appended or not, as `(idx, last journal
    /// seq)` in index order. [`Self::holder_appends_from`] lists only the
    /// root's appends of a delegate's rows; a stream this node holds itself
    /// (the root's own, ADR-55) journals its rows unappended, and the
    /// epoch group's reach into it is read from these.
    pub fn stream_rows_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        if gen == 0 {
            return Ok(Vec::new());
        }
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for found in journal_origins_from(&r, self, gen, from)? {
            let (idx, first) = found?;
            if let Some(head) = get_journal_tx_head(&r, self, first)? {
                out.push((idx, head.last));
            }
        }
        Ok(out)
    }

    /// The tip, lowered to the unshipped journal's heads: after a strand took
    /// rows out, so a node whose appends are gone is on the one-load fast
    /// path again. Appends are journaled on the core's thread, which is also
    /// the caller. The store is a `compare_exchange` against the value read
    /// before the journal scan, so a raise from another thread in between
    /// wins and leaves the tip high: a high tip only costs a scan, a lost
    /// raise would hide an unshipped append from `unshipped_append_cap`.
    pub(crate) fn lower_holder_append_tip(&self) -> Result<(), MetaError> {
        use std::sync::atomic::Ordering::SeqCst;
        let old = self.holder_append_tip.load(SeqCst);
        let r = self.db.read_tx();
        let tip = read_journal_tx_heads(&r, self)?
            .into_iter()
            .filter(|(_, h)| h.gen != 0 && h.appended)
            .map(|(_, h)| h.last)
            .max()
            .unwrap_or(0);
        let _ = self
            .holder_append_tip
            .compare_exchange(old, tip, SeqCst, SeqCst);
        Ok(())
    }

    /// At open: the tip from the unshipped journal's heads.
    pub(crate) fn refresh_holder_append_tip(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let tip = read_journal_tx_heads(&r, self)?
            .into_iter()
            .filter(|(_, h)| h.gen != 0 && h.appended)
            .map(|(_, h)| h.last)
            .max()
            .unwrap_or(0);
        self.note_possible_cause(tip);
        self.holder_append_tip
            .fetch_max(tip, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Plan 43 C3: the last journal seq of this node's unshipped
    /// transaction of delegation origin `(gen, idx)` that it journaled as a
    /// root (`appended`: the root's append of the row, a takeover
    /// gate's re-applied tail or re-append of its own rows), if any. Such a
    /// row raised [`Meta::log_stream_idx`] here without the log or the
    /// delegation's group holding it: what commits it is this node's root
    /// tenure. One seek (`journal_origin`).
    pub fn holder_append_of(&self, gen: u64, idx: u64) -> Result<Option<u64>, MetaError> {
        if gen == 0 {
            return Ok(None);
        }
        let r = self.db.read_tx();
        for found in journal_origins_from(&r, self, gen, idx)? {
            let (i, first) = found?;
            if i != idx {
                break;
            }
            if let Some(head) = get_journal_tx_head(&r, self, first)? {
                if head.appended {
                    return Ok(Some(head.last));
                }
            }
        }
        Ok(None)
    }

    /// Plan 30 §M11 phase 2b: whether transaction `(gen, idx)` of this
    /// delegate's stream is still in the journal (not yet carried by a
    /// segment the replica applied). One seek (`journal_origin`) for a
    /// delegation origin.
    pub fn delegate_tx_pending(&self, gen: u64, idx: u64) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        if gen == 0 {
            return Ok(read_journal_tx_heads(&r, self)?
                .iter()
                .any(|(_, h)| h.gen == gen && h.idx == idx));
        }
        let first = journal_origins_from(&r, self, gen, idx)?.next();
        match first {
            Some(found) => Ok(found?.0 == idx),
            None => Ok(false),
        }
    }

    /// Plan 30 §M11: whether the unshipped journal holds any transaction
    /// that is not a delegate-stream row (only those take the lease path
    /// before a forward, M5 round 3).
    pub fn journal_has_undelegated(&self) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        Ok(read_journal_tx_heads(&r, self)?
            .iter()
            .any(|(_, h)| h.gen == 0))
    }

    /// ADR-55 (M1): the highest journal seq a transaction that is not a
    /// delegate-stream row (the root's own) may start at: at or below the
    /// shipped watermark, none is unshipped.
    pub fn journal_root_bound(&self) -> u64 {
        self.root_tx_hint.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Read [`Self::journal_root_bound`] from the journal (at the open).
    pub(crate) fn init_root_tx_hint(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let top = read_journal_tx_heads(&r, self)?
            .iter()
            .filter(|(_, h)| h.gen == 0)
            .map(|(first, _)| *first)
            .max()
            .unwrap_or(0);
        self.note_possible_cause(top);
        self.root_tx_hint
            .fetch_max(top, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// ADR-55 (R-H): the transactions that are not delegate-stream rows,
    /// still in the journal and starting at or below `upto`, each as its
    /// first journal seq and the keys its records touch, plus those it
    /// observed without writing ([`JournalTx::observed`]: a refusal's
    /// `Refused` row names no key, its op's keys are these). Such a row is
    /// the root's own: a deposition rolls it back, so a stream row on one
    /// of its keys must not be journaled before it is in the log, and a
    /// settle of its rid routed to another node's stream of those keys
    /// finds no outcome there.
    pub fn journal_root_rows_through(
        &self,
        upto: u64,
    ) -> Result<Vec<(u64, crate::replay::TouchSet)>, MetaError> {
        let r = self.db.read_tx();
        let from = journal::acked_watermark(&r, &self.local)?.saturating_add(1);
        let mut out = Vec::new();
        if from > upto {
            return Ok(out);
        }
        for guard in r.range(&self.journal_tx, tx_key(from)..=tx_key(upto)) {
            let (k, v) = guard.into_inner()?;
            self.note_local_rows_read(1);
            let h: JournalTxHead = postcard::from_bytes(&v)?;
            if h.gen != 0 {
                continue;
            }
            let first = decode_tx_key(&k)?;
            out.push((first, self.keys_of_row(&r, first, &v)?));
        }
        Ok(out)
    }

    /// As [`Self::journal_root_rows_through`], the transactions, of any stream,
    /// that start at one of `firsts`.
    pub fn journal_rows_at(
        &self,
        firsts: &BTreeSet<u64>,
    ) -> Result<Vec<(u64, crate::replay::TouchSet)>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for &first in firsts {
            // (It shipped meanwhile, or its keys are not known: not decided.)
            let row = r.get(&self.journal_tx, tx_key(first))?.ok_or_else(|| {
                MetaError::Invalid(format!("no transaction is journaled at {first}"))
            })?;
            self.note_local_rows_read(1);
            out.push((first, self.keys_of_row(&r, first, &row)?));
        }
        Ok(out)
    }

    /// The keys that the transaction at `first` touches or observed; `row` is
    /// its [`JournalTx`].
    fn keys_of_row(
        &self,
        r: &impl Readable,
        first: u64,
        row: &[u8],
    ) -> Result<crate::replay::TouchSet, MetaError> {
        let row: JournalTx = crate::record::from_bytes_exact(row)?;
        let mut records = Vec::new();
        for guard in r.range(
            &self.journal_ks,
            journal::seq_key(first)..=journal::seq_key(row.last.max(first)),
        ) {
            let (k, v) = guard.into_inner()?;
            records.push(journal::decode_row(&k, &v)?.1);
        }
        let mut keys = TouchSet::from_records(records.iter());
        add_observed_keys(&mut keys, &row.observed);
        Ok(keys)
    }

    /// Plan 30 §M11: the journal seqs of this node's transactions whose
    /// origins are in `origins` (a segment carried them: they retire).
    ///
    /// An origin names one transaction: a delegate numbers its stream
    /// from a persisted counter, and a root appends index `cursor + 1`
    /// only. The scan ends once every origin this journal may hold
    /// ([`spec::deleg_origins_held`]) is found: a segment brings a
    /// delegate's rows back oldest first, so they are at the head of its
    /// journal, and the cost is theirs, not the whole stream's.
    pub(crate) fn journal_seqs_of_origins(
        &self,
        tx: &SingleWriterWriteTx,
        origins: &[(u64, u64)],
    ) -> Result<Vec<(u64, u64, Option<u64>)>, MetaError> {
        if origins.iter().all(|(g, _)| *g == 0) {
            return Ok(Vec::new());
        }
        let mut wanted = spec::deleg_origins_held(tx, self, origins)?;
        let mut out = Vec::new();
        if wanted.is_empty() {
            return Ok(out);
        }
        // ADR-59 part B: a stream holder's drop record shares its position
        // with the seed it names; the segment carries the record, never the
        // seed.
        let named: std::collections::BTreeSet<u64> = super::held::stream_drops_tx(tx, self)?
            .into_iter()
            .flat_map(|(_, _, named)| named)
            .collect();
        let from = journal::acked_watermark(tx, &self.local)?.saturating_add(1);
        for guard in tx.range(&self.journal_tx, tx_key(from)..) {
            let (k, v) = guard.into_inner()?;
            let h: JournalTxHead = postcard::from_bytes(&v)?;
            self.note_local_rows_read(1);
            let first = decode_tx_key(&k)?;
            if named.contains(&first) {
                continue;
            }
            if h.gen != 0 && wanted.remove(&(h.gen, h.idx)) {
                out.push((decode_tx_key(&k)?, h.last, h.spec_seq));
                if wanted.is_empty() {
                    break;
                }
            }
        }
        Ok(out)
    }

    /// The largest prefix of `batch` (journal rows in order, starting at a
    /// transaction boundary) that is at most `want` rows long and ends on a
    /// transaction boundary — or, when even the first transaction is longer
    /// than `want`, that whole first transaction (a byte cap bounds
    /// batching; it cannot be allowed to wedge the stream). Rows without a
    /// `journal_tx` row count as one-row transactions.
    pub fn whole_tx_prefix(
        &self,
        batch: &[(u64, LogRecord)],
        want: usize,
    ) -> Result<usize, MetaError> {
        let want = want.min(batch.len());
        if want == 0 || want == batch.len() {
            return Ok(want);
        }
        let r = self.db.read_tx();
        let last_seq = batch[want - 1].0;
        // The transaction containing the cut row, if any: the one with the
        // greatest first seq at or below it.
        let owner = match r.range(&self.journal_tx, ..=tx_key(last_seq)).next_back() {
            Some(guard) => {
                let (k, v) = guard.into_inner()?;
                let row: JournalTxHead = postcard::from_bytes(&v)?;
                Some((decode_tx_key(&k)?, row.last))
            }
            None => None,
        };
        match owner {
            Some((first, last)) if first <= last_seq && last > last_seq => {
                // Mid-transaction: cut before it, or — when it is the first
                // one — after it.
                let before = batch.iter().take_while(|(seq, _)| *seq < first).count();
                if before > 0 {
                    Ok(before)
                } else {
                    Ok(batch.iter().take_while(|(seq, _)| *seq <= last).count())
                }
            }
            _ => Ok(want),
        }
    }

    /// Up to `max` journal rows from the head, extended to the end of the
    /// transaction the last one belongs to (so a caller that ships the
    /// whole batch ships whole transactions).
    pub(crate) fn take_journal_whole_txs(
        &self,
        max: usize,
    ) -> Result<Vec<(u64, LogRecord)>, MetaError> {
        let r = self.db.read_tx();
        let mut batch = journal::take(&r, &self.journal_ks, &self.local, max)?;
        let Some(&(last_seq, _)) = batch.last() else {
            return Ok(batch);
        };
        if let Some(guard) = r.range(&self.journal_tx, ..=tx_key(last_seq)).next_back() {
            let (k, v) = guard.into_inner()?;
            let row: JournalTxHead = postcard::from_bytes(&v)?;
            if decode_tx_key(&k)? <= last_seq && row.last > last_seq {
                batch.extend(journal_records(&r, self, last_seq + 1, row.last)?);
            }
        }
        Ok(batch)
    }

    /// The dentries and inos this node's *uncaptured* unshipped journal
    /// touches: what a tailed foreign record that collides with local work
    /// is suppressed against (`replay::TouchSet`, the pre-M3b leaseless
    /// convergence rule). Captured transactions are not included: a tailed
    /// segment is instead inserted *before* them, exactly
    /// (`Meta::apply_segment`), so nothing needs suppressing.
    ///
    /// Plan 30 §M3b cost: one counter read when nothing uncaptured is
    /// journaled (every holder with capture on, every follower), so a
    /// tailed segment never walks the journal.
    pub fn pending_touches(&self) -> Result<TouchSet, MetaError> {
        self.pending_touches_besides(&[])
    }

    /// [`Self::pending_touches`] of the rows other than `shipped`: a segment to be applied
    /// carries those itself.
    pub fn pending_touches_besides(&self, shipped: &[u64]) -> Result<TouchSet, MetaError> {
        let r = self.db.read_tx();
        if counter_get(&r, &self.local, KV_UNCAPTURED_TX_COUNT)? == 0 {
            return Ok(TouchSet::default());
        }
        let captured: Vec<(u64, u64)> = read_journal_tx_heads(&r, self)?
            .into_iter()
            .filter(|(_, row)| row.spec_seq.is_some())
            .map(|(first, row)| (first, row.last))
            .collect();
        let shipped: std::collections::HashSet<u64> = shipped.iter().copied().collect();
        let rows = journal::take(&r, &self.journal_ks, &self.local, usize::MAX)?;
        Ok(TouchSet::from_records(
            rows.iter()
                .filter(|(seq, _)| !shipped.contains(seq))
                .filter(|(seq, _)| !captured.iter().any(|(f, l)| f <= seq && seq <= l))
                .map(|(_, rec)| rec),
        ))
    }

    /// How many of this node's journaled transactions are outstanding
    /// `Local` speculation (captured and not yet shipped): one counter
    /// read.
    pub fn local_speculation_count(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        counter_get(&r, &self.local, KV_LOCAL_SPEC_COUNT)
    }

    /// How many unshipped transactions were journaled without
    /// before-images (a non-holder's write outside speculation): one
    /// counter read. With any, the ship plan holds everything after the
    /// first held or deferred transaction (`store::held`'s opaque rule)
    /// and the publisher defers. A continuation epoch's hold owner
    /// captures like any holder, so an epoch journal counts none.
    pub fn uncaptured_tx_count(&self) -> Result<u64, MetaError> {
        let r = self.db.read_tx();
        counter_get(&r, &self.local, KV_UNCAPTURED_TX_COUNT)
    }

    /// Plan 30 §M3b: execute a stranded transaction that had no op of its
    /// own (`MutateOp::Records`): apply its records through the replay path
    /// — the same skip-on-conflict rules every tailing replica uses — and
    /// journal what applied, in one transaction.
    pub fn apply_records_journaled(&self, records: &[LogRecord]) -> Result<(), MetaError> {
        self.apply_records_journaled_completing(records, None)
    }

    /// [`Self::apply_records_journaled`] that also journals `Completed {
    /// rid }` for `rid` (and records the completion), as `execute` does
    /// for an op: plan 30 §M9's takeover re-applies the predecessor's
    /// backup tail this way, so the log carries every acknowledged op's
    /// completion exactly once and every requester's dedup finds it.
    pub fn apply_records_journaled_completing(
        &self,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
    ) -> Result<(), MetaError> {
        self.apply_records_journaled_inner(records, rid, Journaled::Plain)
    }

    /// Plan 30 §M9 × §M4: [`Self::apply_records_journaled_completing`]
    /// for a transaction adopted from the predecessor's backup tail.
    /// Every chunk an adopted manifest names is enrolled as a
    /// pending upload for its inode in the same transaction, because this
    /// node cannot know whether the predecessor uploaded it: a write-back
    /// close acknowledges before its chunks reach S3, and a holder's own
    /// manifest commit is backed up (and so adopted) as soon as it is
    /// journaled. The ordinary machinery then decides per chunk — the
    /// upload pass acknowledges one that is durable in S3 (a HEAD), and
    /// records one that is neither in S3 nor in the local cache as
    /// unrecoverable, which holds the manifest's transaction and its
    /// dependents back (M4: `status` shows them held, `repair drop-held`
    /// turns them into a conflict copy); until a chunk is settled the
    /// ship planner defers the transaction (M7). So the log never names a
    /// chunk the bucket lacks, and neither does a published commit (held
    /// work is `Local` speculation the publisher substitutes). A spilled
    /// manifest enrolls its list blob and is marked for expansion (see
    /// [`Self::adopted_spills`]): its chunk list is only known once the
    /// blob can be read.
    pub fn apply_adopted_records(
        &self,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
    ) -> Result<(), MetaError> {
        self.apply_records_journaled_inner(records, rid, Journaled::Adopted)
    }

    /// [`Self::apply_adopted_records`] for a grant's records, decided once
    /// more under the delegation gate: `refuse` runs with the gate held
    /// exclusively, so no root fast-path op (`Meta::root_fast_path`, the one
    /// writer outside the core) can journal between its answer and the
    /// records. `Ok(false)`: refused, nothing journaled. `refuse` must not
    /// take the gate (it is not reentrant).
    pub fn apply_adopted_records_unless(
        &self,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
        refuse: &mut dyn FnMut() -> bool,
    ) -> Result<bool, MetaError> {
        let _gate = self.hold_deleg_gate();
        if refuse() {
            return Ok(false);
        }
        self.journal_records_committed(records, rid, Journaled::Adopted)?;
        Ok(true)
    }

    fn apply_records_journaled_inner(
        &self,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
        how: Journaled,
    ) -> Result<(), MetaError> {
        // Plan 30 §M12: a grant or a recall changes who may execute
        // what; the root's fast path checks that under the shared side
        // (`Meta::deleg_gate`). Taken before the write transaction, in
        // the same order as the fast path (gate, then the database).
        let _gate = records
            .iter()
            .any(|r| {
                matches!(
                    r,
                    LogRecord::DelegateNode { .. }
                        | LogRecord::SubtreeReleased { .. }
                        | LogRecord::StreamReleased { .. }
                        | LogRecord::ReleaseCut { .. }
                        | LogRecord::DelegateNodeEnded { .. }
                )
            })
            .then(|| self.hold_deleg_gate());
        self.journal_records_committed(records, rid, how)
    }

    /// The body of [`Self::apply_records_journaled_inner`], the gate (if
    /// the records need it) held by the caller: journal and commit.
    fn journal_records_committed(
        &self,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
        how: Journaled,
    ) -> Result<(), MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_journal_fault()?;
        let mut tx = self.db.write_tx();
        let done = self.journal_records_tx(&mut tx, records, rid, how)?;
        tx.commit()?;
        self.lower_deleg_any();
        done.staged.drain_into(self.usage_tracker());
        done.moved.drain_into(self.usage_tracker());
        // The rows journaled here are unshipped work of this tenure, like
        // `mutate::execute`'s: plan 30 §M5's forward-reply `base`, §M8's
        // ReadIndex positions and §M9's holder-read durability wait all
        // ask what the unshipped journal touched.
        self.note_unshipped(&done.applied);
        Ok(())
    }

    /// One transaction of a sealed tail, journaled verbatim under its
    /// delegation origin `(gen, idx)` (`(0, 0)`: the predecessor's own row)
    /// inside the caller's transaction ([`Meta::reship_at_takeover`]): the
    /// store half of [`Self::apply_adopted_records_from`], strict.
    pub(crate) fn journal_tail_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        records: &[LogRecord],
        rid: Option<Rid>,
        (gen, idx): (u64, u64),
        deps: crate::session::Position,
    ) -> Result<JournaledTx, MetaError> {
        let _d = (gen != 0).then(|| journal::PendingDelegate::set(gen, Some(idx), deps));
        let done = self.journal_records_tx(tx, records, rid, Journaled::Tail)?;
        if gen != 0 {
            bump_log_idx_tx(tx, self, gen, idx)?;
        }
        Ok(done)
    }

    /// [`Self::apply_adopted_records_from`] inside the caller's transaction
    /// ([`Meta::reship_at_takeover`]): `records` journaled as an adopted
    /// transaction under the delegation origin `(gen, idx)`, and the log
    /// index of `gen` raised to `idx`. The caller commits, drains the usage
    /// trackers, notes the unshipped rows and the session's stream.
    pub(crate) fn journal_adopted_from_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        records: &[LogRecord],
        rid: Option<Rid>,
        (gen, idx): (u64, u64),
    ) -> Result<JournaledTx, MetaError> {
        let done = {
            let _d = (gen != 0).then(|| {
                journal::PendingDelegate::set(gen, Some(idx), crate::session::Position::ZERO)
            });
            self.journal_records_tx(tx, records, rid, Journaled::Adopted)?
        };
        bump_log_idx_tx(tx, self, gen, idx)?;
        Ok(done)
    }

    /// The body of [`Self::apply_records_journaled_inner`] inside a
    /// transaction the caller owns: the takeover's re-ship
    /// ([`Meta::reship_at_takeover`]) journals a whole tail in one. The
    /// caller takes the delegation gate (when `records` name a grant or a
    /// recall), commits, drains the usage trackers and notes the unshipped
    /// rows.
    fn journal_records_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        records: &[LogRecord],
        rid: Option<crate::Rid>,
        how: Journaled,
    ) -> Result<JournaledTx, MetaError> {
        let adopted = matches!(how, Journaled::Adopted | Journaled::Tail);
        // A `Refused` is noted with its journal row
        // (`Meta::note_refusal_journaled_tx`), and this one would get none.
        if how == Journaled::Plain
            && records
                .iter()
                .any(|r| matches!(r, LogRecord::Refused { .. }))
        {
            return Err(MetaError::Invalid(
                "a refusal applied without a journal row".into(),
            ));
        }
        if how == Journaled::Adopted {
            // An adopted transaction decides one rid, the one this node's
            // journal re-stamps (`completed` at its own seq). Applying the
            // records writes every outcome at position 0, "the log's"
            // (`member::row_in_applied_log_tx` trusts that): a second
            // outcome, or one of another rid, would stay there with no log
            // behind it. Refused, nothing journaled. (A transaction with a
            // `Completed` and no rid is not refused: the requeue of a rolled
            // back drop runs it, and its rid is armed by the journal.)
            let mut outcomes = records.iter().filter_map(|r| match r {
                LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => Some(*rid),
                _ => None,
            });
            let first = outcomes.next();
            if outcomes.next().is_some() || first.zip(rid).is_some_and(|(o, r)| o != r) {
                return Err(MetaError::Invalid(
                    "an adopted transaction carries an outcome besides its rid's".into(),
                ));
            }
        }
        // ADR-59 part B (D2): a replay or an adoption of a re-shipped row whose
        // `TailOf` identity a `DropHeld` of the log retired (the drop rolled it
        // back and this is its redo, or the record came after it was queued)
        // is a fresh execution: it does not journal the retired identity, which
        // the ship plan would hold for good. (A verbatim tail re-ship is
        // checked against the retired set by the gate, before it gets here.)
        let fresh;
        let records = match records.first() {
            Some(LogRecord::TailOf { epoch, jseq, last })
                if matches!(how, Journaled::Plain | Journaled::Adopted)
                    && drop_says_tx(&*tx, self, *epoch, (*jseq, *last), rid, records)?
                        != DropSays::Nothing =>
            {
                fresh = records[1..].to_vec();
                &fresh[..]
            }
            _ => records,
        };
        // With a rid, the transaction is that op's (plan 30 §M9): a
        // stranding replays it *by rid* — where `completed` dedups —
        // never as anonymous records under a derived rid, which would
        // re-apply a stale effect out of order. A delegate's row the root
        // appends (plan 46 M1.2 step 4) is journaled as streamed, with its
        // rid and no op: it is not one this node can execute again.
        let verbatim = matches!(how, Journaled::Appended | Journaled::Tail);
        let rid_only = how == Journaled::Appended;
        let _op = rid.map(|rid| {
            if rid_only {
                journal::PendingLocalOp::set_rid_only(Some(rid))
            } else {
                journal::PendingLocalOp::set(
                    Some(rid),
                    &crate::mutate::MutateOp::Records {
                        records: records.to_vec(),
                    },
                )
            }
        });
        // Plan 43 C1-2: a predecessor's tail was committed by its group
        // (the sealer held it, write-all), whatever this tenure waits for.
        // (A control row the core journals through the same path — a grant,
        // a recall — carries the class the core set.)
        let _class = (adopted && journal::PendingClass::current().is_none())
            .then(|| journal::PendingClass::set(RowCommit::ROOT_GROUP));

        // Plan 45 §12 O1: the root's own live shadow of the rid it
        // appends is that transaction's effect already; it is taken out
        // by rid and the append goes in its place (see
        // `spec::unwind_shadow_for_append_tx`). Moved rows' usage is
        // staged apart from this transaction's, which its `Local` row
        // records.
        let moved = UsageTracker::staging();
        let unwind = match (how, rid) {
            (Journaled::Appended, Some(rid)) => {
                spec::unwind_shadow_for_append_tx(tx, self, &moved, rid, records)?
            }
            _ => None,
        };
        let mut local = self.begin_local(&*tx)?;
        local.execution = how == Journaled::Plain;
        if verbatim {
            // (Another node's rows, journaled as they are: they have their rid.)
            journal::OwnRid::begin(None);
        }
        let mut before = BTreeMap::new();
        if adopted {
            for write in records.iter().flat_map(LogRecord::manifests) {
                let rec = ns::get_inode_record(&*tx, &self.ns, write.ino)?;
                let manifest = rec
                    .and_then(|rec| rec.manifest)
                    .map(|payload| ns::resolve_payload(&*tx, &self.blobs, &payload))
                    .transpose()?;
                before.insert(write.ino, manifest);
            }
        }
        let staged = UsageTracker::staging();
        let (skipped, applied) = {
            let cx = ApplyCx {
                dirty: local.dirty(self),
                durable: true,
                logged: false,
            };
            if how == Journaled::Tail {
                // Strict: the tail extends the archive prefix this replica
                // holds, so every record applies exactly. One that does not
                // is a broken premise, reported with nothing journaled
                // (c3-spec V1); the caller drops the whole transaction.
                let mut applied = Vec::with_capacity(records.len());
                for rec in records {
                    // `apply_one` takes a durable create of a present inode
                    // for the record applied again and returns `Done`; the
                    // tail's rows whose rid is done here were skipped
                    // before this point, so here it is a divergence.
                    if crate::replay::creates_existing_ino(tx, self, rec)? {
                        let mut shown = format!("{rec:?}");
                        shown.truncate(240);
                        return Err(MetaError::TailDiverged {
                            prev: 0,
                            first: 0,
                            last: 0,
                            why: format!("the inode it creates already exists: {shown}"),
                        });
                    }
                    if let Some(why) = crate::replay::apply_record(tx, self, cx, rec, &staged)? {
                        let mut shown = format!("{rec:?}");
                        shown.truncate(240);
                        return Err(MetaError::TailDiverged {
                            prev: 0,
                            first: 0,
                            last: 0,
                            why: format!("{why}: {shown}"),
                        });
                    }
                    applied.push(rec.clone());
                }
                (0, applied)
            } else {
                apply_batch_tx(tx, self, cx, records, &TouchSet::default(), &staged, true)?
            }
        };
        if verbatim {
            // The streamed records exactly, in order: an `Atime` row, an
            // atime-only transaction, a `Refused` and an `InboxAck` row
            // included, each `Completed` where the delegate journaled it.
            // The apply above is tolerant (every replica applies the same
            // records by the same rules), and a record it skipped is
            // counted: the sim fails a seed that has one.
            if skipped > 0 && how == Journaled::Appended {
                self.deleg_append_skipped
                    .fetch_add(skipped as u64, std::sync::atomic::Ordering::Relaxed);
            }
            // The rid completes only if the stream says so (the old append
            // always completed it): a row with a rid and no `Completed` or
            // `Refused` for it would leave the rid open. One without a rid that
            // can run again completes its own (`Self::finish_local`, where it
            // was run).
            let completed = match rid {
                Some(r) => applied.iter().any(|rec| {
                    matches!(rec, LogRecord::Completed { rid: x }
                        | LogRecord::Refused { rid: x, .. } if *x == r)
                }),
                None => {
                    !records.iter().any(spec::runs_again) || spec::completed_rid(records).is_some()
                }
            };
            if !completed {
                self.deleg_append_uncompleted
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            debug_assert!(
                completed || rid.is_none(),
                "a delegate's row with a rid carries no Completed or Refused for it"
            );
            debug_assert!(
                journal::PendingCompletion::take().is_none(),
                "a verbatim append carries its own completions"
            );
            for rec in &applied {
                match rec {
                    LogRecord::Completed { rid } => {
                        journal::append_completion_tx(
                            tx,
                            &self.journal_ks,
                            &self.local,
                            &self.completed,
                            &self.recent_pos,
                            *rid,
                        )?;
                    }
                    LogRecord::Refused { rid, code } => {
                        let seq = journal::append_tx(
                            tx,
                            &self.journal_ks,
                            &self.local,
                            &self.completed,
                            rec,
                        )?;
                        self.note_refusal_journaled_tx(tx, *rid, *code, seq)?;
                    }
                    _ => {
                        journal::append_tx(
                            tx,
                            &self.journal_ks,
                            &self.local,
                            &self.completed,
                            rec,
                        )?;
                    }
                }
            }
        }
        let rows: Vec<&LogRecord> = applied
            .iter()
            .filter(|rec| {
                !verbatim
                    && !matches!(
                        rec,
                        LogRecord::Completed { .. }
                            | LogRecord::Atime { .. }
                            | LogRecord::Refused { .. }
                            | LogRecord::InboxAck { .. }
                            | LogRecord::RequesterFloor { .. }
                            | LogRecord::Unvouched { .. }
                    )
            })
            .collect();
        let n = rows.len();
        for (i, rec) in rows.into_iter().enumerate() {
            // With a rid of its own, the completion rides the last row
            // (as in `execute`); without one, whatever `execute` armed for
            // the calling op is left alone.
            let _armed = (rid.is_some() && i + 1 == n)
                .then(|| journal::PendingCompletion::set(rid, &self.recent_pos));
            journal::append_tx(tx, &self.journal_ks, &self.local, &self.completed, rec)?;
        }
        if n == 0 && !verbatim {
            // The rid is this transaction's own, or the one `execute`
            // armed for the `MutateOp::Records` op it runs (which no row
            // took above): a replay by rid whose records all lost to a
            // newer state, or a folded truncate's no-op replay
            // (`authority::core::replay`'s `as_folded`), completes its rid all the same, and
            // every other copy of the op queued by that rid dedups to it.
            if let Some(rid) = rid.or_else(journal::PendingCompletion::take) {
                // Nothing of it applied (every record lost to a newer
                // state), but the op completed here: the log must still
                // say so, once.
                journal::append_completion_tx(
                    tx,
                    &self.journal_ks,
                    &self.local,
                    &self.completed,
                    &self.recent_pos,
                    rid,
                )?;
            }
        }
        if adopted && !verbatim {
            // Plan 30 §M9: the predecessor's outcome rows ride its tail
            // too — a journaled refusal (the rid's outcome, which every
            // later execution of it must dedup to) and an inbox position's
            // acknowledgement (the watermark a later drain skips by). They
            // touch no key, so the loop above does not journal them; left
            // out, the log never carried them (backup seed 607661: the
            // re-shipped tail had the rename but not the two `Refused`
            // rows that had observed it). Applied above already (the
            // `completed` row, the watermark); journaled here, after the
            // transaction's own rows, in order.
            for rec in records {
                match rec {
                    LogRecord::Refused { rid, code } => {
                        let seq = journal::append_tx(
                            tx,
                            &self.journal_ks,
                            &self.local,
                            &self.completed,
                            rec,
                        )?;
                        self.note_refusal_journaled_tx(tx, *rid, *code, seq)?;
                    }
                    LogRecord::InboxAck { .. } => {
                        journal::append_tx(
                            tx,
                            &self.journal_ks,
                            &self.local,
                            &self.completed,
                            rec,
                        )?;
                    }
                    _ => {}
                }
            }
        }
        if adopted {
            for write in applied.iter().flat_map(LogRecord::manifests) {
                crate::store::held::enroll_adopted_manifest_tx(
                    tx,
                    self,
                    write.ino,
                    before.get(&write.ino).and_then(Option::as_deref),
                    write.manifest,
                )?;
            }
        }
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(tx, &self.local, bytes, files)?;
        self.finish_local(tx, local)?;
        if let Some(unwind) = unwind {
            spec::redo_after_append_tx(tx, self, &moved, unwind)?;
        }
        let (bytes, files) = moved.raw_delta();
        adjust_usage_tx(tx, &self.local, bytes, files)?;
        Ok(JournaledTx {
            staged,
            moved,
            applied,
        })
    }
}

// ------------------------------------------------------------ publishing

/// The earliest captured before-image of every `ns` key this node's
/// outstanding `Local` speculation touches. Overlaid on `ns`, it gives the
/// log-prefix state at `applied_seq` (see [`Meta::publish_basis_at`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LogPrefixView {
    before: BTreeMap<Vec<u8>, Option<Vec<u8>>>,
    /// ADR-59: the keys of `before` that every outstanding `Local` row
    /// wrote only by a directory's commutative merge, so that a shipped
    /// row's merge of the key can be applied to its value.
    merge_only: BTreeSet<Vec<u8>>,
}

impl LogPrefixView {
    /// `Some(value)` when `key` carries unshipped local speculation: the
    /// log-prefix value to publish instead of the current one (`None`
    /// inside = the key did not exist).
    pub fn get(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        self.before.get(key).map(|v| v.as_deref())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.before.contains_key(key)
    }

    pub fn is_empty(&self) -> bool {
        self.before.is_empty()
    }

    pub fn len(&self) -> usize {
        self.before.len()
    }

    /// Every substituted key and its log-prefix value, in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], Option<&[u8]>)> {
        self.before
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_deref()))
    }

    /// Record `key`'s before-image unless an earlier row already did.
    /// `merged`: this outstanding row wrote `key` only by merge; one
    /// exclusive write of it by any outstanding row ends that.
    pub(crate) fn note(&mut self, key: &[u8], before: &Option<Vec<u8>>, merged: bool) {
        match self.before.entry(key.to_vec()) {
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(before.clone());
                if merged {
                    self.merge_only.insert(key.to_vec());
                }
            }
            std::collections::btree_map::Entry::Occupied(_) => {
                if !merged {
                    self.merge_only.remove(key);
                }
            }
        }
    }

    /// ADR-59: a transaction of this node that shipped past the
    /// outstanding rows wrote `keys` (`merge`: those it wrote only by
    /// merge). For each of them the view holds, the log prefix is the
    /// view's value with the transaction's merge applied. False if that
    /// cannot be said: a key of the view that the transaction wrote
    /// exclusively, or that an outstanding row wrote exclusively, or a
    /// directory-name copy whose inode the view does not carry.
    pub(crate) fn merge_shipped<'k>(
        &mut self,
        keys: impl Iterator<Item = &'k Vec<u8>>,
        merge: &[(Vec<u8>, spec::MergeEntry)],
    ) -> bool {
        let mut entries = Vec::new();
        for key in keys {
            if !self.before.contains_key(key) {
                continue;
            }
            let Ok(at) = merge.binary_search_by(|(k, _)| k.cmp(key)) else {
                return false;
            };
            if !self.merge_only.contains(key) {
                return false;
            }
            entries.push((key, merge[at].1));
        }
        // Records first, then the copies that follow them.
        for (key, entry) in &entries {
            let spec::MergeEntry::Inode(delta) = entry else {
                continue;
            };
            let Some(Some(raw)) = self.before.get(*key) else {
                return false;
            };
            let Ok(mut rec) = InodeRecord::decode(raw) else {
                return false;
            };
            delta.apply_to(&mut rec.attrs);
            self.before.insert((*key).clone(), Some(rec.encode()));
        }
        for (key, entry) in &entries {
            let spec::MergeEntry::Copy { ino } = entry else {
                continue;
            };
            let Some(Some(raw)) = self.before.get(&keys::inode(*ino)) else {
                return false;
            };
            let Ok(rec) = InodeRecord::decode(raw) else {
                return false;
            };
            let copy = constellation_mtree::record::DentryRecord::for_inode(*ino, &rec.attrs);
            self.before.insert((*key).clone(), Some(copy.encode()));
        }
        true
    }

    fn range(
        &self,
        start: &[u8],
        end: &[u8],
    ) -> impl Iterator<Item = (&Vec<u8>, &Option<Vec<u8>>)> {
        self.before.range(start.to_vec()..end.to_vec())
    }
}

/// What a publish may build its commit from (`Meta::publish_basis_at`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublishBasis {
    /// `ns` as it stands is the log-prefix state at `applied_seq` (nothing
    /// outstanding).
    AsIs,
    /// `ns` with this overlay is the log-prefix state: the holder's
    /// unshipped journal, substituted by its before-images.
    Substituted(LogPrefixView),
    /// No commit can reflect this replica right now: requester speculation
    /// (a shadow or hint) is outstanding, or this node's unshipped journal
    /// holds a transaction journaled without before-images (a non-holder's
    /// write outside speculation).
    Defer,
}

impl Meta {
    /// Plan 30 §M3b's publish rule, read under the publisher's snapshot so
    /// the overlay, the dirty set and `applied_seq` describe one instant.
    pub fn publish_basis_at(&self, snap: &Snapshot) -> Result<PublishBasis, MetaError> {
        if counter_get(snap, &self.local, KV_SPEC_LIVE_COUNT)? > 0 {
            return Ok(PublishBasis::Defer);
        }
        if counter_get(snap, &self.local, KV_UNCAPTURED_TX_COUNT)? > 0 {
            // Unshipped work with no before-images: no commit can be the
            // log prefix. (This used to publish `ns` as it stands when
            // `holder_epoch` was 0, taking such writes for a non-holder's
            // pre-M3b leftovers; flex-crash seed 11719 published a
            // continuation epoch's journal, then uncaptured, as the prefix
            // at the last shipped seq. A hold owner captures now, under the
            // epoch it will ship: what is left is a write the engine's
            // lease view admitted while the core had just cleared the
            // holder epoch, at a release or a deposition.)
            if self.publish_unshipped.load(Ordering::Relaxed) && self.holder_epoch() == 0 {
                return Ok(PublishBasis::AsIs);
            }
            return Ok(PublishBasis::Defer);
        }
        if counter_get(snap, &self.local, KV_LOCAL_SPEC_COUNT)? == 0 {
            return Ok(PublishBasis::AsIs);
        }
        let from = journal::acked_watermark(snap, &self.local)?.saturating_add(1);
        let Some(first) = first_captured_from(snap, self, from)? else {
            return Ok(PublishBasis::AsIs);
        };
        match spec::local_before_images_from(snap, self, first)? {
            Some(view) => Ok(PublishBasis::Substituted(view)),
            None => Ok(PublishBasis::Defer),
        }
    }

    /// Plan 30 §M4 item 3: whether `ns` under `snap` is exactly the log
    /// prefix at its `applied_seq` — nothing speculative outstanding and
    /// nothing of this node's own journaled. Only then may a follower
    /// treat a commit that covers its applied position as covering every
    /// key it has dirty (`cli::mtree_publish::TreePublisher::follow_head`).
    pub fn is_log_prefix_at(&self, snap: &Snapshot) -> Result<bool, MetaError> {
        Ok(counter_get(snap, &self.local, KV_SPEC_LIVE_COUNT)? == 0
            && counter_get(snap, &self.local, KV_LOCAL_SPEC_COUNT)? == 0
            && counter_get(snap, &self.local, KV_UNCAPTURED_TX_COUNT)? == 0
            && journal::take(snap, &self.journal_ks, &self.local, 1)?.is_empty())
    }

    /// `ns`'s value at `key` under `view` (see [`LogPrefixView::get`]).
    pub fn ns_get_via_at(
        &self,
        r: &impl Readable,
        view: &LogPrefixView,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, MetaError> {
        match view.get(key) {
            Some(before) => Ok(before.map(<[u8]>::to_vec)),
            None => self.ns_get_at(r, key),
        }
    }

    /// [`Meta::tree_inode_at`] under `view`: the inode record, and its
    /// spilled xattrs, as they stand at the log prefix.
    pub fn tree_inode_via_at(
        &self,
        r: &impl Readable,
        view: &LogPrefixView,
        ino: Ino,
    ) -> Result<Option<TreeInode>, MetaError> {
        if view.is_empty() {
            return self.tree_inode_at(r, ino);
        }
        let Some(raw) = self.ns_get_via_at(r, view, &keys::inode(ino))? else {
            return Ok(None);
        };
        let rec = InodeRecord::decode(&raw)?;
        let attr = ns::attrs_to_fileattr(
            ino,
            &rec.attrs,
            crate::store::atime::get_atime(r, &self.atime, ino)?,
        );
        let target = match &rec.symlink_target {
            Some(p) => {
                Some(String::from_utf8_lossy(&ns::resolve_payload(r, &self.blobs, p)?).into_owned())
            }
            None => None,
        };
        let manifest = match &rec.manifest {
            Some(p) => Some(ns::resolve_payload(r, &self.blobs, p)?),
            None => None,
        };
        let xattrs = if !rec.xattrs.is_empty() {
            rec.xattrs
                .iter()
                .map(|(n, v)| (String::from_utf8_lossy(n).into_owned(), v.clone()))
                .collect()
        } else {
            let range = keys::xattrs_of(ino);
            let mut merged: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            for guard in r.range(&self.ns, range.start().to_vec()..range.end().to_vec()) {
                let (k, v) = guard.into_inner()?;
                merged.insert(k.to_vec(), v.to_vec());
            }
            for (k, before) in view.range(range.start(), range.end()) {
                match before {
                    Some(v) => {
                        merged.insert(k.clone(), v.clone());
                    }
                    None => {
                        merged.remove(k);
                    }
                }
            }
            let mut out = Vec::with_capacity(merged.len());
            for (k, v) in merged {
                if let keys::Key::Xattr { name, .. } = keys::Key::parse(&k)? {
                    let value = ns::resolve_payload(r, &self.blobs, &Payload::decode(&v)?)?;
                    out.push((String::from_utf8_lossy(name).into_owned(), value));
                }
            }
            out
        };
        Ok(Some(TreeInode {
            attr,
            target,
            manifest,
            xattrs,
        }))
    }
}

/// Plan 30 §M3b's hot-path rule, pinned: no per-write, per-ack, per-segment
/// or per-`status` path may scan a keyspace from its start (the LSM keeps
/// the retired history there as tombstones until compaction) or scan the
/// outstanding backlog to answer a count. The tests "poison" the regions
/// those paths must not visit with undecodable rows: a path that reads
/// one fails to decode it and errors, so a pass is proof it never looked.
#[cfg(test)]
mod tests {
    use crate::mutate::{execute, MutateOp};
    use crate::rid::Rid;
    use crate::store::Meta;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;

    const GARBAGE: &[u8] = b"\xff\xff\xff\xff not a postcard row";

    #[test]
    fn row_commit_bits_round_trip() {
        use crate::store::local::{GroupOn, RowCommit};
        let max = (1u64 << 60) - 1;
        for v in [0, 1, 7, max] {
            for rc in [
                RowCommit::Singleton { config_version: v },
                RowCommit::group(v, GroupOn::Archive),
                RowCommit::group(v, GroupOn::Root),
                RowCommit::group(v, GroupOn::Delegate),
            ] {
                assert_eq!(RowCommit::from_bits(rc.to_bits()), rc);
            }
        }
        assert_eq!(
            RowCommit::from_bits(RowCommit::Final.to_bits()),
            RowCommit::Final
        );
    }

    #[test]
    #[should_panic(expected = "unknown row commit tag")]
    fn row_commit_unknown_tag_panics() {
        crate::store::local::RowCommit::from_bits(9 << 60);
    }

    #[test]
    #[should_panic(expected = "exceeds 60 bits")]
    fn row_commit_version_too_big_panics() {
        crate::store::local::RowCommit::Singleton {
            config_version: 1 << 60,
        }
        .to_bits();
    }

    fn create(meta: &Meta, n: u64) {
        execute(
            meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: format!("f{n}"),
                ino: (3 << 40) | n,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(Rid {
                node: 3,
                incarnation: 1,
                seq: n,
            }),
        )
        .unwrap();
    }

    fn ship_all(meta: &Meta, segment: u64) {
        let seqs: Vec<u64> = meta
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        meta.ack_journal_rows_at(&seqs, segment).unwrap();
    }

    fn poison(meta: &Meta, ks: &fjall::SingleWriterTxKeyspace, key: u64) {
        let mut tx = meta.db.write_tx();
        tx.insert(ks, key.to_be_bytes().to_vec(), GARBAGE.to_vec());
        tx.commit().unwrap();
    }

    /// Plan 43 C1-2: a journal row records the class it was journaled
    /// under — the class the core sets around its call, else the one the
    /// session publishes with the gate — and the head decodes it.
    #[test]
    fn a_journal_row_records_its_class_and_the_head_reads_it() {
        use crate::session::SessionState;
        use crate::store::journal::PendingClass;
        use crate::store::local::{read_journal_tx_heads, RowCommit};
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        // Nothing published, nothing set: a lone row.
        create(&meta, 1);
        // The session publishes the gate with a class: the fast path's rows.
        let session: &SessionState = meta.session();
        session.set_durable(true, 0, false, RowCommit::ROOT_GROUP, false);
        create(&meta, 2);
        // The core's own class wins, scoped to its call.
        {
            let _c = PendingClass::set(RowCommit::ARCHIVE);
            create(&meta, 3);
            {
                let _inner = PendingClass::set(RowCommit::FINAL);
                create(&meta, 4);
            }
            create(&meta, 5);
        }
        create(&meta, 6);
        let r = meta.db.read_tx();
        let heads = read_journal_tx_heads(&r, &meta).unwrap();
        let classes: Vec<RowCommit> = heads.iter().map(|(_, h)| h.class).collect();
        // (Each create journals one transaction; read the rids' classes.)
        assert_eq!(
            classes,
            vec![
                RowCommit::LONE,
                RowCommit::ROOT_GROUP,
                RowCommit::ARCHIVE,
                RowCommit::FINAL,
                RowCommit::ARCHIVE,
                RowCommit::ROOT_GROUP,
            ]
        );
        // The classes that wait for something are the gated ones (Q12).
        assert!(RowCommit::ARCHIVE.gated() && RowCommit::ROOT_GROUP.gated());
        assert!(RowCommit::DELEG_GROUP.gated());
        assert!(!RowCommit::LONE.gated() && !RowCommit::FINAL.gated());
        // Only the fast path's threads fall back to the published class
        // (counted: the core's own thread must never).
        assert_eq!(crate::rows_from_session_on_this_thread(), 3);
        // The full row reads the same and the lookup by rid finds it.
        let rid = Rid {
            node: 3,
            incarnation: 1,
            seq: 3,
        };
        assert_eq!(
            meta.journal_classes_of_rid(rid).unwrap(),
            vec![RowCommit::ARCHIVE]
        );
    }

    /// Plan 43 C1-2 (D4): re-tagging a row rewrites its class and nothing
    /// else, finds the row by any journal seq it holds, and leaves a
    /// shipped (gone) row and a row of that class alone.
    #[test]
    fn reclass_rewrites_only_the_class() {
        use crate::store::journal::PendingClass;
        use crate::store::local::{get_journal_tx, read_journal_txs, RowCommit};
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        {
            let _c = PendingClass::set(RowCommit::ROOT_GROUP);
            create(&meta, 1);
            create(&meta, 2);
        }
        let before = {
            let r = meta.db.read_tx();
            read_journal_txs(&r, &meta).unwrap()
        };
        assert_eq!(before.len(), 2);
        let (first2, row2) = (before[1].0, before[1].1.clone());
        // Any seq the row holds finds it (its last, here).
        assert!(meta.reclass_journal_tx(row2.last, RowCommit::LONE).unwrap());
        let r = meta.db.read_tx();
        let after = read_journal_txs(&r, &meta).unwrap();
        assert_eq!(after[0].1.class, RowCommit::ROOT_GROUP, "the other row");
        let mut expect = row2.clone();
        expect.class = RowCommit::LONE;
        assert_eq!(
            format!("{:?}", get_journal_tx(&r, &meta, first2).unwrap().unwrap()),
            format!("{expect:?}"),
            "only the class changed"
        );
        drop(r);
        // Again: nothing changes.
        assert!(!meta.reclass_journal_tx(first2, RowCommit::LONE).unwrap());
        // A seq past every row finds none.
        assert!(!meta
            .reclass_journal_tx(row2.last + 100, RowCommit::LONE)
            .unwrap());
        // A shipped row is gone: a no-op.
        ship_all(&meta, 1);
        assert!(!meta.reclass_journal_tx(first2, RowCommit::ARCHIVE).unwrap());
    }

    /// Plan 46 M1.1 step 3: a row carries the version of the configuration
    /// it was journaled under, across a change of configuration: the row
    /// journaled before the change keeps its version, a row journaled after
    /// carries the new one, a re-tag changes the rule but not the version
    /// (a `Final` row has none and takes the re-tag's), and the version
    /// survives the session's one-word publication.
    #[test]
    fn a_rows_version_survives_a_change_of_configuration_and_a_retag() {
        use crate::store::journal::PendingClass;
        use crate::store::local::{read_journal_txs, GroupOn, RowCommit};
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        for (n, rule) in [
            (1, RowCommit::group(7, GroupOn::Root)),
            (2, RowCommit::group(8, GroupOn::Root)),
            (3, RowCommit::Singleton { config_version: 9 }),
            (4, RowCommit::Final),
        ] {
            let _c = PendingClass::set(rule);
            create(&meta, n);
        }
        let rows = |meta: &Meta| {
            let r = meta.db.read_tx();
            read_journal_txs(&r, meta)
                .unwrap()
                .into_iter()
                .map(|(first, row)| (first, row.class))
                .collect::<Vec<_>>()
        };
        let before = rows(&meta);
        assert_eq!(
            before.iter().map(|r| r.1).collect::<Vec<_>>(),
            vec![
                RowCommit::group(7, GroupOn::Root),
                RowCommit::group(8, GroupOn::Root),
                RowCommit::Singleton { config_version: 9 },
                RowCommit::Final,
            ]
        );
        // Re-tagged singleton / archive: the rule changes, the version stays.
        assert!(meta
            .reclass_journal_tx(before[0].0, RowCommit::LONE)
            .unwrap());
        assert!(meta
            .reclass_journal_tx(before[1].0, RowCommit::ARCHIVE)
            .unwrap());
        // A `Final` row has no version: the re-tag's applies.
        let hold = RowCommit::Singleton { config_version: 11 };
        assert!(meta.reclass_journal_tx(before[3].0, hold).unwrap());
        let after: Vec<_> = rows(&meta).into_iter().map(|r| r.1).collect();
        assert_eq!(
            after,
            vec![
                RowCommit::Singleton { config_version: 7 },
                RowCommit::group(8, GroupOn::Archive),
                RowCommit::Singleton { config_version: 9 },
                RowCommit::Singleton { config_version: 11 },
            ]
        );
        for rule in after.iter().chain([&RowCommit::Final]) {
            assert_eq!(RowCommit::from_bits(rule.to_bits()), *rule);
        }
        meta.session().set_durable(true, 3, false, after[1], false);
        assert_eq!(meta.session().published_class(), after[1]);
    }

    /// `status` (`speculation_counts`, `has_outstanding_speculation`,
    /// `local_speculation_count`) reads three counters, not the rows: an
    /// undecodable row in every counted keyspace changes nothing.
    #[test]
    fn status_counts_read_counters_not_rows() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        for n in 1..=3 {
            create(&meta, n);
        }
        for ks in [&meta.journal_tx, &meta.spec_live, &meta.pending_replay] {
            poison(&meta, ks, u64::MAX);
        }
        let counts = meta.speculation_counts().unwrap();
        assert_eq!(
            (counts.outstanding, counts.pending_replay, counts.local),
            (0, 0, 3)
        );
        assert!(!meta.has_outstanding_speculation());
        assert_eq!(meta.local_speculation_count().unwrap(), 3);
        assert!(meta.pending_replays().unwrap().is_empty());
    }

    /// Shipping many transactions, then more: the ack's retirement and
    /// compaction, the journal reads, and every tailed segment's checks
    /// start past what already shipped. The shipped history (everything
    /// below the acked watermark and the spec floor) is poisoned; the next
    /// write, ship and tailed segment still work, and the poison is never
    /// deleted (compaction did not range over it).
    #[test]
    fn ship_path_cost_is_what_shipped_not_the_history() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let mut segment = 0;
        for n in 1..=50 {
            create(&meta, n);
            segment += 1;
            ship_all(&meta, segment);
        }
        assert_eq!(meta.speculation_counts().unwrap().local, 0);
        // Key 0 is below every journal seq, `journal_tx` key and spec seq
        // ever handed out, and so below every watermark and floor.
        for ks in [&meta.journal_ks, &meta.journal_tx, &meta.spec] {
            poison(&meta, ks, 0);
        }
        for n in 51..=60 {
            create(&meta, n);
        }
        assert_eq!(
            meta.journal_len().unwrap(),
            20,
            "10 creates, op + Completed"
        );
        assert_eq!(meta.take_journal_grouped(3).unwrap()[0].1.len(), 4);
        assert!(meta.pending_touches().unwrap().inos.is_empty());
        let basis = meta
            .read_consistent(|snap| meta.publish_basis_at(snap))
            .unwrap();
        assert!(matches!(basis, crate::store::PublishBasis::Substituted(_)));
        segment += 1;
        ship_all(&meta, segment);
        assert_eq!(meta.speculation_counts().unwrap().local, 0);
        meta.set_holder_epoch(0);
        segment += 1;
        meta.apply_segment(segment, 1, &[], &crate::replay::TouchSet::default())
            .unwrap();
        let r = meta.db.read_tx();
        for ks in [&meta.journal_ks, &meta.journal_tx, &meta.spec] {
            assert_eq!(
                fjall::Readable::get(&r, ks, 0u64.to_be_bytes())
                    .unwrap()
                    .as_deref(),
                Some(GARBAGE),
                "a ship-path scan reached below its floor"
            );
        }
    }

    /// Plan 30 §M4 round 2: with nothing poisoned or held, the ship plan,
    /// the upload pass's bookkeeping, the retirement and the ack do no
    /// held-set work at all — M3b's ship path, unchanged. A malformed
    /// `poisoned/` mark is planted behind the counter's back: any path that
    /// scans the marks while the counter reads zero fails to decode it. The
    /// held-work counter stays at zero across many writes and ships, and
    /// moves once something is held (non-vacuity).
    #[test]
    fn ship_path_does_no_held_set_work_when_nothing_is_held() {
        use std::sync::atomic::Ordering;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        {
            let mut tx = meta.db.write_tx();
            tx.insert(&meta.local, b"poisoned/garbage".to_vec(), Vec::new());
            tx.commit().unwrap();
        }
        let mut segment = 0;
        for n in 1..=30 {
            create(&meta, n);
            meta.note_unrecoverable_chunks(&[], false).unwrap();
            meta.note_unrecoverable_chunks(&[], true).unwrap();
            let rows: Vec<u64> = meta
                .take_journal_grouped(usize::MAX)
                .unwrap()
                .into_iter()
                .flat_map(|(_, b)| b)
                .map(|(s, _)| s)
                .collect();
            assert_eq!(rows.len(), 2, "op + Completed");
            segment += 1;
            meta.ack_journal_rows_at(&rows, segment).unwrap();
        }
        assert_eq!(meta.journal_len().unwrap(), 0);
        assert_eq!(meta.speculation_counts().unwrap().local, 0);
        assert_eq!(meta.held_work.load(Ordering::Relaxed), 0);
        assert!(meta.unrecoverable_chunks().unwrap().is_empty());

        // Non-vacuity: once a chunk is recorded unrecoverable and a
        // manifest names it, the held-set paths run.
        let mut tx = meta.db.write_tx();
        tx.remove(&meta.local, b"poisoned/garbage".to_vec());
        tx.commit().unwrap();
        let lost = replicix_chunkfmt::ChunkHash::of(b"gone");
        let ino = (3 << 40) | 1;
        meta.set_manifest_dirty(ino, None, b"not a manifest", 4, None, None, &[lost])
            .unwrap();
        create(&meta, 31);
        meta.note_unrecoverable_chunks(&[(lost, ino)], true)
            .unwrap();
        let rows: Vec<u64> = meta
            .take_journal_grouped(usize::MAX)
            .unwrap()
            .into_iter()
            .flat_map(|(_, b)| b)
            .map(|(s, _)| s)
            .collect();
        segment += 1;
        meta.ack_journal_rows_at(&rows, segment).unwrap();
        assert!(meta.held_work.load(Ordering::Relaxed) >= 2, "plan and ack");
        assert_eq!(meta.held_summary().transactions, 1);
    }

    /// Retiring a ship's transactions deletes exactly their `spec` rows and
    /// leaves the unshipped ones' — compaction is proportional to what
    /// shipped, and the floor lands on the oldest outstanding row.
    #[test]
    fn a_partial_ship_compacts_exactly_the_shipped_rows() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        for n in 1..=4 {
            create(&meta, n);
        }
        let spec_rows = |meta: &Meta| {
            let r = meta.db.read_tx();
            fjall::Readable::iter(&r, &meta.spec).count()
        };
        assert_eq!(spec_rows(&meta), 4);
        // Ship the first two transactions (two rows each).
        let head: Vec<u64> = meta
            .take_journal(4)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        meta.ack_journal_rows_at(&head, 1).unwrap();
        assert_eq!(spec_rows(&meta), 2);
        assert_eq!(meta.speculation_counts().unwrap().local, 2);
    }
}

#[cfg(test)]
mod root_substitution_tests {
    use super::*;
    use crate::mutate::{execute, MutateOp};
    use crate::rid::Rid;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_types::clock::Now;

    /// Plan 30 M5 round 3: a substituted (log-prefix) publish with the
    /// root directory behind an unshipped local transaction must publish
    /// the root as it was *shipped* — owner included — never the genesis
    /// root. A fresh node bootstrapping from such a commit otherwise
    /// comes up with a `0:0` root and refuses its own user's writes
    /// (`fresh-node-bootstrap`).
    #[test]
    fn a_substituted_publish_keeps_the_shipped_root_owner() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        meta.setattr(ROOT_INO, None, Some(1000), Some(1000), None, None, None)
            .unwrap();
        let seqs: Vec<u64> = meta
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        meta.ack_journal_rows_at(&seqs, 1).unwrap();
        // An unshipped create in the root (its mtime moves): captured.
        execute(
            &meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino: (3 << 40) | 1,
                mode: 0o644,
                uid: 1000,
                gid: 1000,
            },
            Some(Rid {
                node: 3,
                incarnation: 1,
                seq: 1,
            }),
        )
        .unwrap();
        let (basis, root) = meta
            .read_consistent(|snap| -> Result<_, MetaError> {
                let basis = meta.publish_basis_at(snap)?;
                let view = match &basis {
                    PublishBasis::Substituted(view) => view.clone(),
                    _ => LogPrefixView::default(),
                };
                let root = meta.tree_inode_via_at(snap, &view, ROOT_INO)?;
                Ok((basis, root))
            })
            .unwrap();
        assert!(
            matches!(basis, PublishBasis::Substituted(_)),
            "the create is unshipped and captured: {basis:?}"
        );
        let root = root.expect("the root is in the published tree");
        assert_eq!(
            (root.attr.uid, root.attr.gid),
            (1000, 1000),
            "the log-prefix root carries the shipped owner"
        );
    }

    /// Plan 46 M1.1 step 4 (fail-before: the row is stamped with the
    /// published version whatever the store records): the delegate fast path
    /// stamps the rule the core published, and only while the version it names
    /// is the one the store records under the writer lock. A `DelegateNodeGroup`
    /// record applied between the publication and the journal refuses the op
    /// unwritten (the core stamps it), and the row is journaled once the core
    /// publishes the new version.
    #[test]
    fn the_fast_path_refuses_a_row_when_the_configuration_changed_since_the_publication() {
        use crate::session::DelegDurable;
        use crate::store::journal::{clear_last_journaled, take_last_journaled};
        let meta = Meta::open_in_memory().unwrap();
        let publish = |version| {
            meta.session().set_deleg_durable(
                5,
                Some(DelegDurable {
                    commit: RowCommit::group(version, GroupOn::Delegate),
                    through: 0,
                    lost: false,
                }),
            );
        };
        let mut n = 0;
        let mut fast = || {
            n += 1;
            clear_last_journaled();
            meta.delegate_execute_admitted(
                &MutateOp::Create {
                    parent: ROOT_INO,
                    name: format!("f{n}"),
                    ino: (3 << 40) | n,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(Rid {
                    node: 3,
                    incarnation: 1,
                    seq: n,
                }),
                5,
                Default::default(),
                &crate::locks::LockTag::NONE,
                Now::same(0),
                Box::new(|| true),
            )
        };
        publish(0);
        assert!(fast().is_ok());
        assert_eq!(
            take_last_journaled().unwrap().class,
            RowCommit::group(0, GroupOn::Delegate)
        );
        // The store applies a `DelegateNodeGroup` record (version 1): the published
        // rule is of version 0, and the op is refused unwritten.
        meta.apply_records(&[LogRecord::DelegateNodeGroup {
            node: 1,
            gen: 5,
            version: 1,
            backups: vec![2],
        }])
        .unwrap();
        assert!(matches!(fast(), Err(MetaError::NotAdmitted)));
        assert_eq!(meta.delegate_idx(5).unwrap(), 1, "nothing was journaled");
        // The core publishes the version the store records: stamped with it.
        publish(1);
        assert!(fast().is_ok());
        assert_eq!(
            take_last_journaled().unwrap().class,
            RowCommit::group(1, GroupOn::Delegate)
        );
    }

    fn leave_rec(node: u64, req: u64, leaving: bool) -> LogRecord {
        LogRecord::NodeLeaving { node, req, leaving }
    }

    /// WP6.3: a `NodeLeaving` row is a key of the `ns` funnel like the group row,
    /// so a root that is deposed before the row ships strands it with the rest of
    /// its journal, and the previous row's value is back (and a node it had no row
    /// for has none). Fails if the record were applied outside the funnel: the
    /// stranded row would stay in `deleg_leaves()`.
    #[test]
    fn a_stranded_leave_row_puts_the_previous_row_back() {
        use crate::delegation::LeaveRow;
        let meta = Meta::open_in_memory().unwrap();
        meta.apply_segment(
            1,
            1,
            &[leave_rec(3, 5, true)],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        let before = meta.ns_dump().unwrap();
        meta.set_holder_epoch(1);
        meta.apply_records_journaled(&[leave_rec(3, 6, false), leave_rec(4, 1, true)])
            .unwrap();
        let rows = meta.deleg_leaves().unwrap();
        assert_eq!(
            rows.get(&3),
            Some(&LeaveRow {
                req: 6,
                leaving: false
            })
        );
        assert_eq!(rows.get(&4).map(|r| r.leaving), Some(true));
        meta.set_holder_epoch(0);
        assert!(meta.strand_below_epoch(2).unwrap().any());
        let rows = meta.deleg_leaves().unwrap();
        assert_eq!(
            rows.get(&3),
            Some(&LeaveRow {
                req: 5,
                leaving: true
            }),
            "the previous row is back"
        );
        assert!(!rows.contains_key(&4), "a row with no predecessor is gone");
        assert_eq!(
            meta.ns_dump().unwrap(),
            before,
            "the strand left ns changed"
        );
    }

    /// WP6.3: a replica built from another's namespace (a snapshot bootstrap, a
    /// rebuild) carries its leave rows.
    #[test]
    fn a_bootstrapped_replica_returns_the_leave_rows() {
        use crate::delegation::LeaveRow;
        let src = Meta::open_in_memory().unwrap();
        src.apply_segment(
            1,
            1,
            &[leave_rec(3, 5, true), leave_rec(4, 8, false)],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        let fresh = Meta::open_in_memory().unwrap();
        assert!(fresh.deleg_leaves().unwrap().is_empty());
        fresh
            .replace_ns_from_rebuilt(&src, &Default::default())
            .unwrap();
        let rows = fresh.deleg_leaves().unwrap();
        assert_eq!(
            rows.into_iter().collect::<Vec<_>>(),
            vec![
                (
                    3,
                    LeaveRow {
                        req: 5,
                        leaving: true
                    }
                ),
                (
                    4,
                    LeaveRow {
                        req: 8,
                        leaving: false
                    }
                ),
            ]
        );
    }

    /// WP6.3: the latest row in log order wins, whatever its request: true(5),
    /// false(6), true(7) reads true/7.
    #[test]
    fn the_latest_leave_row_in_log_order_wins() {
        use crate::delegation::LeaveRow;
        let meta = Meta::open_in_memory().unwrap();
        for (seq, rec) in [
            (1, leave_rec(3, 5, true)),
            (2, leave_rec(3, 6, false)),
            (3, leave_rec(3, 7, true)),
        ] {
            meta.apply_segment(seq, 1, &[rec], &crate::replay::TouchSet::default())
                .unwrap();
        }
        assert_eq!(
            meta.deleg_leaves().unwrap().get(&3),
            Some(&LeaveRow {
                req: 7,
                leaving: true
            })
        );
    }

    /// The simulation's row-version oracle (fail-before: `None` for a row
    /// journaled before the generation's first `DelegateNodeGroup` record, which the
    /// oracle then judged against the version applied by the end of the
    /// event, `long-delegated-backup` seed 1938 under slow lease reads): the
    /// version in force at a row's journal position is 0 ("no group") until
    /// the first record is applied, and `None` only for a generation with no
    /// recorded version.
    #[test]
    fn the_group_version_at_a_position_before_the_first_record_is_zero() {
        use crate::session::DelegDurable;
        use crate::store::journal::{clear_last_journaled, take_last_journaled};
        let meta = Meta::open_in_memory().unwrap();
        let mut n = 0;
        let mut fast = |version| {
            meta.session().set_deleg_durable(
                5,
                Some(DelegDurable {
                    commit: RowCommit::group(version, GroupOn::Delegate),
                    through: 0,
                    lost: false,
                }),
            );
            n += 1;
            clear_last_journaled();
            meta.delegate_execute_admitted(
                &MutateOp::Create {
                    parent: ROOT_INO,
                    name: format!("f{n}"),
                    ino: (3 << 40) | n,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(Rid {
                    node: 3,
                    incarnation: 1,
                    seq: n,
                }),
                5,
                Default::default(),
                &crate::locks::LockTag::NONE,
                Now::same(0),
                Box::new(|| true),
            )
            .unwrap();
            take_last_journaled().unwrap().first
        };
        let before = fast(0);
        assert_eq!(meta.deleg_group_at(5, before), None, "nothing recorded");
        meta.apply_records(&[LogRecord::DelegateNodeGroup {
            node: 1,
            gen: 5,
            version: 1,
            backups: vec![2],
        }])
        .unwrap();
        let after = fast(1);
        assert_eq!(meta.deleg_group_at(5, before), Some(0));
        assert_eq!(meta.deleg_group_at(5, after), Some(1));
        assert_eq!(meta.deleg_group_at(6, after), None);
    }

    /// ADR-60: the gate fence lets one write through on a generation the
    /// takeover gate ended, the release row of a claim, and nothing else: an
    /// op (`delegate_execute`) is still refused `NotAdmitted`, and
    /// `delegate_release` itself refuses any record that is not a release
    /// (`Invalid`), an op's records alone, mixed with a release, or none,
    /// with nothing written. On the parent the release row is refused too.
    #[test]
    fn a_gate_ended_generation_takes_a_release_row_and_nothing_else() {
        let meta = Meta::open_in_memory().unwrap();
        let tag = crate::locks::LockTag::NONE;
        let create = |name: &str, n: u64| MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: (3 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let rid = |seq| Rid {
            node: 3,
            incarnation: 1,
            seq,
        };
        meta.strand_for_takeover(2, &[5], None).unwrap();
        assert!(meta.deleg_ended_at_gate(5).unwrap());
        // The release row is not an execution: a stream release journals as
        // the stream's next row on the ended generation, but nothing else
        // gets through the exemption.
        let release = |gen| {
            [LogRecord::StreamReleased {
                node: 1,
                gen,
                through: 0,
            }]
        };
        let journal = meta.journal_len().unwrap();
        let idx = meta
            .delegate_release(&release(5), 5, Default::default())
            .unwrap_or_else(|e| panic!("the release row was refused: {e:?}"));
        assert_eq!(idx, 1, "the stream's next row");
        assert!(meta.journal_len().unwrap() > journal);
        // Still fenced after it: an op under the ended generation, and any
        // record that is not a release through `delegate_release`.
        let journal = meta.journal_len().unwrap();
        let refused = meta.delegate_execute(
            &create("f4", 4),
            Some(rid(4)),
            5,
            Default::default(),
            &tag,
            Now::same(0),
        );
        assert!(
            matches!(refused, Err(MetaError::NotAdmitted)),
            "{refused:?}"
        );
        let (op_records, _) = Meta::open_in_memory()
            .unwrap()
            .delegate_execute(
                &create("f4", 4),
                Some(rid(4)),
                5,
                Default::default(),
                &tag,
                Now::same(0),
            )
            .unwrap();
        let mixed: Vec<LogRecord> = release(5).into_iter().chain(op_records.clone()).collect();
        for records in [op_records, mixed, Vec::new()] {
            let refused = meta.delegate_release(&records, 5, Default::default());
            assert!(
                matches!(refused, Err(MetaError::Invalid(_))),
                "{records:?}: {refused:?}"
            );
        }
        assert_eq!(meta.journal_len().unwrap(), journal, "nothing was written");
        assert!(meta.lookup(ROOT_INO, "f4").unwrap().is_none());
    }

    /// ADR-64 fixture: a store holding `/d` and `/e` as one placed stream
    /// `(1, 5)`.
    /// A node unmounted before the log had the end of its delegation. The end is
    /// told from a change by its records, and it does nothing once the directory
    /// has been given to another node: not on the node's own disk, where the log
    /// takes it away, and not in a log that gets it late.
    #[test]
    fn a_release_left_behind_ends_nothing_but_its_own_generation() {
        use crate::record::{SubtreeGrant, SubtreeKind};
        let (meta, d, e) = cut_fixture();
        let end = |dir| LogRecord::SubtreeReleased {
            node: 1,
            gen: 5,
            dir,
            at: 0,
        };
        assert!(!meta.release_unlogged().unwrap());
        meta.delegate_release(&[end(d)], 5, Default::default())
            .unwrap();
        let left = meta.unshipped().unwrap();
        assert!(left.only_releases(), "{left:?}");
        assert_eq!((left.journal, left.releases), (1, 1));
        assert!(meta.release_unlogged().unwrap());
        // A refusal in the same stream is somebody's outcome, no release.
        let rid = Rid {
            node: 3,
            incarnation: 1,
            seq: 1,
        };
        meta.delegate_refusal(
            rid,
            constellation_types::Code::ReadOnly,
            5,
            Default::default(),
        )
        .unwrap();
        let left = meta.unshipped().unwrap();
        assert!(!left.only_releases(), "{left:?}");
        assert_eq!(left.releases, 1);

        let (meta, ..) = cut_fixture();
        meta.delegate_release(&[end(d), end(e)], 5, Default::default())
            .unwrap();
        let regrant = [
            LogRecord::DelegateNodeEnded {
                node: 1,
                gen: 5,
                through: 0,
            },
            LogRecord::DelegateNode {
                node: 2,
                gen: 6,
                dirs: vec![SubtreeGrant {
                    dir: d,
                    kind: SubtreeKind::Placed,
                }],
            },
        ];
        meta.apply_segment(1, 1, &regrant, &crate::replay::TouchSet::default())
            .unwrap();
        let holder = |meta: &Meta| meta.delegation_table().get(d).map(|t| (t.node, t.gen));
        assert_eq!(holder(&meta), Some((2, 6)));
        let left = meta.unshipped().unwrap();
        assert!(left.own_is_empty(), "the log took the row away: {left:?}");

        let (late, ..) = cut_fixture();
        late.apply_records(&regrant).unwrap();
        late.apply_records(&[LogRecord::ReleaseCut {
            node: 1,
            gen: 5,
            dirs: vec![d],
            at: 0,
        }])
        .unwrap();
        late.apply_records(&[end(d)]).unwrap();
        late.apply_records(&[LogRecord::StreamReleased {
            node: 1,
            gen: 5,
            through: 1,
        }])
        .unwrap();
        assert_eq!(holder(&late), Some((2, 6)));
    }

    /// A release row that is left says of which kind the subtree was: a sticky
    /// grant ends with that row only. Also for one that was cut first; and no
    /// longer once the log has ended the stream.
    #[test]
    fn a_release_of_a_sticky_subtree_left_behind_is_known_as_one() {
        use crate::record::{SubtreeGrant, SubtreeKind};
        for whole in [false, true] {
            let (meta, d, e) = cut_fixture();
            let grant = |dir, kind| SubtreeGrant { dir, kind };
            let grants = [
                LogRecord::DelegateNodeEnded {
                    node: 1,
                    gen: 5,
                    through: 0,
                },
                LogRecord::DelegateNode {
                    node: 1,
                    gen: 6,
                    dirs: vec![grant(d, SubtreeKind::Sticky), grant(e, SubtreeKind::Placed)],
                },
            ];
            meta.apply_segment(1, 1, &grants, &crate::replay::TouchSet::default())
                .unwrap();
            let end = |dir| LogRecord::SubtreeReleased {
                node: 1,
                gen: 6,
                dir,
                at: 0,
            };
            let release = |rows: &[LogRecord]| {
                meta.delegate_release(rows, 6, Default::default()).unwrap();
                assert!(meta.unshipped().unwrap().only_releases());
                meta.sticky_releases_unlogged().unwrap()
            };
            let both = std::collections::BTreeSet::from([d]);
            if whole {
                let row = LogRecord::StreamReleased {
                    node: 1,
                    gen: 6,
                    through: 1,
                };
                assert_eq!(release(&[row]), both);
            } else {
                assert!(release(&[end(e)]).is_empty(), "a placed one");
                meta.delegate_cut(1, 6, &[d], 1, Default::default())
                    .unwrap();
                assert!(meta.sticky_releases_unlogged().unwrap().is_empty());
                assert_eq!(release(&[end(d)]), both);
            }
            let ended = LogRecord::DelegateNodeEnded {
                node: 1,
                gen: 6,
                through: 3,
            };
            meta.apply_segment(2, 1, &[ended], &crate::replay::TouchSet::default())
                .unwrap();
            assert!(meta.sticky_releases_unlogged().unwrap().is_empty());
            let noted = sticky_released_tx(&meta.db.read_tx(), &meta.local, 6).unwrap();
            assert!(noted.single.is_empty() && noted.whole.is_empty());
        }
    }

    fn cut_fixture() -> (Meta, Ino, Ino) {
        let meta = Meta::open_in_memory().unwrap();
        let (d, e) = ((3 << 40) | 900, (3 << 40) | 901);
        let mkdir = |name: &str, ino: u64| LogRecord::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        meta.apply_records(&[
            mkdir("d", d),
            mkdir("e", e),
            LogRecord::DelegateNode {
                node: 1,
                gen: 5,
                dirs: vec![
                    crate::record::SubtreeGrant {
                        dir: d,
                        kind: crate::record::SubtreeKind::Placed,
                    },
                    crate::record::SubtreeGrant {
                        dir: e,
                        kind: crate::record::SubtreeKind::Placed,
                    },
                ],
            },
        ])
        .unwrap();
        (meta, d, e)
    }

    fn name_key(parent: Ino, name: &str) -> TouchSet {
        let mut k = TouchSet::default();
        k.dentries.insert((parent, name.to_string()));
        k
    }

    /// ADR-64: the holder's own view forgets the subtrees its `ReleaseCut`
    /// row cut, from the commit of that row, while the raw fold (and every
    /// other replica) still lists them as the stream's with the cut mark; its
    /// release row clears the mark and the node-local key; a replica that
    /// merely applies the row writes no key.
    #[test]
    fn the_holders_view_forgets_its_own_cut_subtrees() {
        use crate::delegation::Ownership;
        let (meta, d, e) = cut_fixture();
        assert_eq!(meta.delegation_table(), meta.delegation_table_folded());
        assert!(meta.own_cut_dirs(5).is_empty());
        let idx = meta
            .delegate_cut(1, 5, &[d], 0, Default::default())
            .unwrap();
        assert_eq!(idx, 1, "the stream's next row");
        assert!(meta.delegate_tx_pending(5, 1).unwrap());
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([d]));
        // The raw fold: still the stream's, marked cut.
        let folded = meta.delegation_table_folded();
        assert_eq!(folded.get(d).map(|x| x.stream()), Some((1, 5)));
        assert_eq!(folded.cut_of(d), Some((1, 5)));
        assert!(folded.get(e).is_some() && folded.cut_of(e).is_none());
        // The view: `/d` is gone, `/e` is not.
        let view = meta.delegation_table();
        assert!(view.get(d).is_none() && view.cut_of(d).is_none());
        assert!(view.get(e).is_some());
        assert!(view.has_gen(5), "the stream lives on");
        assert_eq!(
            meta.resolve_ownership(&name_key(d, "x")),
            Ownership::Root,
            "the holder resolves its cut subtree to the root"
        );
        assert!(matches!(
            meta.resolve_ownership(&name_key(e, "x")),
            Ownership::Delegated(_)
        ));
        assert!(
            !meta.settle_at_cut(&name_key(d, "x")),
            "the holder's own view has no mark"
        );
        assert!(folded.settle_at_cut(&meta, &name_key(d, "x")));
        // Another replica applying the row marks the table and writes no key.
        let (other, od, _) = cut_fixture();
        other
            .apply_records(&[LogRecord::ReleaseCut {
                node: 1,
                gen: 5,
                dirs: vec![od],
                at: 0,
            }])
            .unwrap();
        assert_eq!(other.delegation_table_folded().cut_of(od), Some((1, 5)));
        assert!(other.own_cut_dirs(5).is_empty());
        assert_eq!(other.delegation_table(), other.delegation_table_folded());
        // The release row of `/d` clears the mark and the key; `/e` is cut
        // next and the stream's whole release clears that.
        meta.delegate_release(
            &[LogRecord::SubtreeReleased {
                node: 1,
                gen: 5,
                dir: d,
                at: 0,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        assert!(meta.own_cut_dirs(5).is_empty());
        assert!(meta.delegation_table_folded().cut_of(d).is_none());
        meta.delegate_cut(1, 5, &[e], 1, Default::default())
            .unwrap();
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([e]));
        meta.delegate_release(
            &[LogRecord::StreamReleased {
                node: 1,
                gen: 5,
                through: 3,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        assert!(meta.own_cut_dirs(5).is_empty());
        assert_eq!(meta.delegation_table(), meta.delegation_table_folded());
    }

    /// ADR-64 (review S-4, S-5): a key whose value cannot be parsed counts
    /// every subtree of its stream as cut, in the view and in the fence's
    /// input; and the flag comes down with the last key, so a node that cut
    /// once reads the keys no more.
    #[test]
    fn an_unreadable_own_cut_key_fails_closed_and_the_flag_comes_down() {
        use std::sync::atomic::Ordering;
        let (meta, d, e) = cut_fixture();
        assert!(!meta.own_cut_any.load(Ordering::Acquire));
        meta.delegate_cut(1, 5, &[d], 0, Default::default())
            .unwrap();
        assert!(meta.own_cut_any.load(Ordering::Acquire));
        // A damaged value: the whole stream is taken as cut.
        meta.kv_set("deleg_own_cut:5", "garbage").unwrap();
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([d, e]));
        let view = meta.delegation_table();
        assert!(view.get(d).is_none() && view.get(e).is_none());
        assert!(meta.delegation_table_folded().get(e).is_some());
        // The key as written: only `/d`.
        meta.kv_set("deleg_own_cut:5", &d.to_string()).unwrap();
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([d]));
        meta.delegate_release(
            &[LogRecord::SubtreeReleased {
                node: 1,
                gen: 5,
                dir: d,
                at: 0,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        assert!(
            !meta.own_cut_any.load(Ordering::Acquire),
            "the flag stays up after the last cut ended"
        );
        // A later cut raises it again.
        meta.delegate_cut(1, 5, &[e], 1, Default::default())
            .unwrap();
        assert!(meta.own_cut_any.load(Ordering::Acquire));
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([e]));
    }

    /// Own-cut keys that cannot be scanned are a failed ownership read, not a
    /// table with this node's streams gone: a root that holds a stream would
    /// take the subtrees it did not cut for its own.
    #[test]
    fn an_own_cut_scan_that_fails_admits_nothing() {
        let (meta, d, e) = cut_fixture();
        meta.delegate_cut(1, 5, &[d], 0, Default::default())
            .unwrap();
        let op = crate::mutate::MutateOp::Unlink {
            parent: e,
            name: "x".into(),
        };
        assert!(meta.root_fast_path(&op).is_none(), "the stream's");
        meta.kv_set("deleg_own_cut:none", "1").unwrap();
        assert!(meta.root_fast_path(&op).is_none(), "taken for the root's");
        let fault = meta.ownership_read(|v| v.table()).unwrap_err();
        assert!(fault.to_string().contains("the own-cut keys"), "{fault}");
    }

    /// ADR-64's store fence: after the cut an execution touching the cut
    /// subtree is refused `NotAdmitted` with nothing written and counted;
    /// one in the stream's other subtree, or the root's, goes through.
    #[test]
    fn a_cut_subtree_refuses_an_execution_in_the_store() {
        let (meta, d, e) = cut_fixture();
        let tag = crate::locks::LockTag::NONE;
        let create = |parent: Ino, name: &str, n: u64| MutateOp::Create {
            parent,
            name: name.into(),
            ino: (3 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let run = |op: &MutateOp, seq: u64| {
            meta.delegate_execute(
                op,
                Some(Rid {
                    node: 3,
                    incarnation: 1,
                    seq,
                }),
                5,
                Default::default(),
                &tag,
                Now::same(0),
            )
        };
        run(&create(d, "before", 1), 1).unwrap();
        meta.delegate_cut(1, 5, &[d], 2, Default::default())
            .unwrap();
        assert_eq!(meta.take_deleg_exec_in_cut(), 0);
        let journal = meta.journal_len().unwrap();
        let refused = run(&create(d, "after", 2), 2);
        assert!(
            matches!(refused, Err(MetaError::NotAdmitted)),
            "{refused:?}"
        );
        assert_eq!(meta.journal_len().unwrap(), journal, "nothing was written");
        assert!(meta.lookup(d, "after").unwrap().is_none());
        assert_eq!(meta.take_deleg_exec_in_cut(), 1);
        run(&create(e, "other", 3), 3).unwrap();
        assert_eq!(meta.take_deleg_exec_in_cut(), 0);
        // Once released the subtree is the root's: the delegate no longer
        // holds it, and the fence has nothing to say (the core refuses).
        meta.delegate_release(
            &[LogRecord::SubtreeReleased {
                node: 1,
                gen: 5,
                dir: d,
                at: 2,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        run(&create(d, "later", 4), 4).unwrap();
        assert_eq!(meta.take_deleg_exec_in_cut(), 0);
    }

    fn whole_release(gen: u64) -> LogRecord {
        LogRecord::StreamReleased {
            node: 1,
            gen,
            through: 3,
        }
    }

    fn stream_end(gen: u64) -> LogRecord {
        LogRecord::DelegateNodeEnded {
            node: 1,
            gen,
            through: 3,
        }
    }

    /// WP6.2b: the holder's own `StreamReleased`, journaled, writes the
    /// released-whole mark in its transaction; a cut, a `SubtreeReleased`,
    /// and every other replica's apply of the row write none.
    #[test]
    fn a_whole_release_writes_the_released_whole_mark_with_its_row() {
        let (meta, d, e) = cut_fixture();
        assert!(!meta.released_whole(5).unwrap());
        meta.delegate_cut(1, 5, &[e], 1, Default::default())
            .unwrap();
        meta.delegate_release(
            &[LogRecord::SubtreeReleased {
                node: 1,
                gen: 5,
                dir: d,
                at: 0,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        assert!(!meta.released_whole(5).unwrap(), "a cut or a part marks");
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        assert!(meta.released_whole(5).unwrap());
        // Another replica: the log's apply of the row writes no mark.
        let (other, _, _) = cut_fixture();
        other.apply_records(&[whole_release(5)]).unwrap();
        assert!(!other.released_whole(5).unwrap());
        // The root's own journaling of a row naming the generation neither.
        let (root, _, _) = cut_fixture();
        root.apply_records_journaled(&[whole_release(5)]).unwrap();
        assert!(!root.released_whole(5).unwrap());
    }

    /// W7(3): the end of a stream released without a row is a fence: no
    /// execution of any kind journals into the generation afterwards, and
    /// the mark is there for a restarted process.
    #[test]
    fn an_end_without_a_row_fences_every_execution() {
        let (meta, d, e) = cut_fixture();
        let tag = crate::locks::LockTag::default();
        let create = |name: &str| MutateOp::Create {
            parent: d,
            name: name.into(),
            ino: meta.allocate_ino(d).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let rid = |seq| Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        let run = |name: &str, seq, gen| {
            meta.delegate_execute(
                &create(name),
                Some(rid(seq)),
                gen,
                Default::default(),
                &tag,
                Now::same(0),
            )
        };
        run("a", 1, 5).unwrap();
        // A sync that fails releases nothing and leaves no fence.
        meta.fail_released_whole_syncs_for_tests(1);
        assert!(meta.end_stream_at_release(5).is_err());
        assert!(!meta.stream_fenced(5));
        // Nor does an end that cannot be read.
        crate::fail_reads_on_this_thread_for_tests("delegate_idx", 0, 1);
        assert!(meta.end_stream_at_release(5).is_err());
        run("b", 2, 5).unwrap();
        assert_eq!(meta.end_stream_at_release(5).unwrap(), 2);
        assert!(meta.released_whole(5).unwrap());
        let journal = meta.journal_len().unwrap();
        let fenced = |r: Result<(), MetaError>| {
            assert!(matches!(r, Err(MetaError::NotAdmitted)), "{r:?}");
            assert_eq!(meta.journal_len().unwrap(), journal);
            assert_eq!(meta.delegate_idx(5).unwrap(), 2);
        };
        fenced(run("c", 3, 5).map(drop));
        fenced(
            meta.delegate_execute_admitted(
                &create("c"),
                Some(rid(3)),
                5,
                Default::default(),
                &tag,
                Now::same(0),
                Box::new(|| true),
            )
            .map(drop),
        );
        fenced(
            meta.delegate_refusal(
                rid(3),
                constellation_types::Code::Exists,
                5,
                Default::default(),
            )
            .map(drop),
        );
        fenced(
            meta.delegate_cut(1, 5, &[e], 2, Default::default())
                .map(drop),
        );
        // Another generation is not fenced.
        run("c", 3, 9).unwrap();
    }

    /// The same for a release by its row; a release of a part leaves the
    /// generation running.
    #[test]
    fn a_whole_release_row_fences_and_a_part_does_not() {
        let (meta, d, e) = cut_fixture();
        let run = |name: &str| {
            meta.delegate_execute(
                &MutateOp::Create {
                    parent: e,
                    name: name.into(),
                    ino: meta.allocate_ino(e).unwrap(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                None,
                5,
                Default::default(),
                &Default::default(),
                Now::same(0),
            )
        };
        meta.delegate_release(
            &[LogRecord::SubtreeReleased {
                node: 1,
                gen: 5,
                dir: d,
                at: 0,
            }],
            5,
            Default::default(),
        )
        .unwrap();
        run("a").unwrap();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        let journal = meta.journal_len().unwrap();
        let refused = run("b");
        assert!(
            matches!(refused, Err(MetaError::NotAdmitted)),
            "{refused:?}"
        );
        assert_eq!(meta.journal_len().unwrap(), journal);
    }

    /// WP6.2b: the mark is durable: a store reopened over the same disk
    /// still reads it (no flag raised in memory gates the read), until the
    /// log's end clears it.
    #[test]
    fn the_mark_survives_a_reopen_until_the_logs_end() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        {
            let meta = Meta::open(&db).unwrap();
            let d = (3 << 40) | 900;
            meta.apply_records(&[
                LogRecord::Mkdir {
                    parent: constellation_fs_core::types::ROOT_INO,
                    name: "d".into(),
                    ino: d,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::delegate_one(1, 5, d, crate::record::SubtreeKind::Sticky),
            ])
            .unwrap();
            meta.delegate_release(&[whole_release(5)], 5, Default::default())
                .unwrap();
            assert!(meta.released_whole(5).unwrap());
        }
        let meta = Meta::open(&db).unwrap();
        assert!(meta.released_whole(5).unwrap(), "the mark did not survive");
        meta.apply_segment(1, 1, &[stream_end(5)], &TouchSet::default())
            .unwrap();
        assert!(!meta.released_whole(5).unwrap());
        let meta = {
            drop(meta);
            Meta::open(&db).unwrap()
        };
        assert!(
            !meta.released_whole(5).unwrap(),
            "the clear was not durable"
        );
    }

    /// An end that failed behind its durable mark leaves the stream open: a
    /// write after it is above the mark, and a reopened store has the mark, the
    /// row and an index that covers it.
    #[test]
    fn a_write_after_an_end_that_failed_survives_a_reopen_above_the_mark() {
        for read_fails in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("m.db");
            let d = (3 << 40) | 900;
            {
                let meta = Meta::open(&db).unwrap();
                meta.apply_records(&[
                    LogRecord::Mkdir {
                        parent: constellation_fs_core::types::ROOT_INO,
                        name: "d".into(),
                        ino: d,
                        mode: 0o755,
                        uid: 0,
                        gid: 0,
                        time_ns: 1,
                    },
                    LogRecord::delegate_one(1, 5, d, crate::record::SubtreeKind::Sticky),
                ])
                .unwrap();
                if read_fails {
                    crate::fail_reads_on_this_thread_for_tests("delegate_idx", 0, 1);
                } else {
                    meta.fail_released_whole_syncs_for_tests(1);
                }
                assert!(meta.end_stream_at_release(5).is_err());
                let op = MutateOp::Create {
                    parent: d,
                    name: "late".into(),
                    ino: meta.allocate_ino(d).unwrap(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                };
                let tag = crate::locks::LockTag::default();
                meta.delegate_execute(&op, None, 5, Default::default(), &tag, Now::same(0))
                    .unwrap();
                meta.sync().unwrap();
            }
            let meta = Meta::open(&db).unwrap();
            assert!(meta.released_whole(5).unwrap());
            assert!(meta.lookup(d, "late").unwrap().is_some());
            let rows = meta.delegate_rows_for_audit(5).unwrap();
            assert_eq!(rows.iter().map(|r| r.0).collect::<Vec<_>>(), vec![1]);
            assert_eq!(meta.end_stream_at_release(5).unwrap(), 1);
        }
    }

    /// WP6.2b (review MUST 1, 2): the mark is cleared where the log's
    /// segment ends the stream, also for an end the root's stream installed
    /// first (its row is skipped by the segment), and never by a journal-time
    /// end or a streamed-ahead one, either of which may strand.
    #[test]
    fn the_mark_is_cleared_by_the_logs_end_and_not_by_an_end_that_may_strand() {
        // A journal-time end (a root's own, not yet shipped).
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        assert!(
            meta.released_whole(5).unwrap(),
            "a journal-time end cleared the mark"
        );
        // A streamed-ahead end.
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        let end = [stream_end(5)];
        meta.install_streamed(1, 1, 1, 1, &end).unwrap();
        assert!(
            meta.released_whole(5).unwrap(),
            "a streamed end cleared the mark"
        );
        // ... and its segment, which skips the confirmed row, clears it.
        meta.apply_segment_rows(1, 1, 1, &[1], &[(0, 0)], &end, &TouchSet::default())
            .unwrap();
        assert!(
            !meta.released_whole(5).unwrap(),
            "the segment's end left the mark"
        );
        // A plain segment end.
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_segment(1, 1, &[stream_end(5)], &TouchSet::default())
            .unwrap();
        assert!(!meta.released_whole(5).unwrap());
    }

    /// WP6.2b (review MUST): the rowless mark is durable before the caller
    /// answers: committed *and* synced. A failed write persists nothing; a
    /// failed sync reports the error (the caller answers nothing, the
    /// root's repeat tries again); a repeat finds the mark and skips the
    /// write, but still syncs, as the attempt that wrote it may have failed
    /// its sync.
    #[test]
    fn the_rowless_mark_is_synced_before_it_is_reported_and_a_failure_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path().join("m.db")).unwrap();
        // A failed write: an error, nothing persisted, no sync.
        let syncs = meta.sync_count();
        meta.fail_released_whole_writes_for_tests(1);
        assert!(meta.mark_released_whole(5).is_err());
        assert!(!meta.released_whole(5).unwrap(), "a failed write marked");
        assert_eq!(meta.sync_count(), syncs);
        // A failed sync: an error (the caller must not answer), no sync done.
        meta.fail_released_whole_syncs_for_tests(1);
        assert!(meta.mark_released_whole(5).is_err());
        assert_eq!(meta.sync_count(), syncs, "a failed sync counted");
        // The retry: the mark is there, the write is skipped (a write fault
        // would fire on a write), the sync is done.
        meta.fail_released_whole_writes_for_tests(1);
        meta.mark_released_whole(5).unwrap();
        assert!(meta.released_whole(5).unwrap());
        assert_eq!(meta.sync_count(), syncs + 1, "the mark was not synced");
        // The fault was not consumed: no write was made.
        assert!(meta.mark_released_whole(6).is_err());
        meta.mark_released_whole(6).unwrap();
        assert_eq!(meta.sync_count(), syncs + 2);
    }

    /// WP6.2b (SHOULD 2): the root's own stream (ADR-55) ends through its
    /// own journal: the end ships and its row's ack is where it is in the
    /// log, so the ack clears the mark. Not the journal-time end (which may
    /// strand), nor the ack of a row that is not the end.
    #[test]
    fn the_roots_own_end_clears_the_mark_when_its_row_is_acked() {
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        assert!(
            meta.released_whole(5).unwrap(),
            "a journal-time end cleared the mark"
        );
        let rows = meta.peek_journal_after(0).unwrap();
        let end: Vec<u64> = rows
            .iter()
            .filter(|(_, r)| matches!(r, LogRecord::DelegateNodeEnded { gen: 5, .. }))
            .map(|(s, _)| *s)
            .collect();
        assert_eq!(end.len(), 1, "{rows:?}");
        meta.ack_journal_rows_at(&end, 2).unwrap();
        assert!(
            !meta.released_whole(5).unwrap(),
            "the own end's ack left the mark"
        );
        // (The flag stays up here: the scan that ran found a mark. Only a
        // scan that finds none lowers it, below.)
        assert_eq!(ends_unacked(&meta), 0);
    }

    fn ends_unacked(meta: &Meta) -> u64 {
        let r = meta.db.read_tx();
        crate::store::counter_get(&r, &meta.local, crate::store::KV_DELEGATE_ENDS_UNACKED).unwrap()
    }

    fn flag_up(meta: &Meta) -> bool {
        meta.released_whole_any
            .load(std::sync::atomic::Ordering::Acquire)
    }

    fn journaled_end_seq(meta: &Meta, gen: u64) -> Vec<u64> {
        meta.peek_journal_after(0)
            .unwrap()
            .iter()
            .filter(|(_, r)| matches!(r, LogRecord::DelegateNodeEnded { gen: g, .. } if *g == gen))
            .map(|(s, _)| *s)
            .collect()
    }

    /// WP6.2b (round 2, SHOULD A): the flag comes down only when a scan
    /// found no mark, never inside a transaction that can still abort. An
    /// ack that clears a mark and then fails leaves the mark, the flag and
    /// the count as they were; the next ack clears the mark. A flag that is
    /// up with no mark left comes down at the next scan that finds none.
    #[test]
    fn an_ack_that_fails_after_the_clear_leaves_the_flag_and_the_mark() {
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        let end = journaled_end_seq(&meta, 5);
        assert_eq!(end.len(), 1);
        assert!(flag_up(&meta));
        assert_eq!(ends_unacked(&meta), 1);
        // A row that cannot be decoded, behind the end in the ship: the
        // clear removes the mark, then the decode fails, the transaction
        // is dropped.
        let bad = end[0] + 1000;
        {
            let mut tx = meta.db.write_tx();
            tx.insert(
                &meta.journal_ks,
                journal::seq_key(bad),
                b"\xff\xff".to_vec(),
            );
            tx.commit().unwrap();
        }
        assert!(meta.ack_journal_rows_at(&[end[0], bad], 2).is_err());
        assert!(meta.released_whole(5).unwrap(), "an aborted ack cleared");
        assert!(flag_up(&meta), "an aborted ack lowered the flag");
        assert_eq!(ends_unacked(&meta), 1);
        {
            let mut tx = meta.db.write_tx();
            tx.remove(&meta.journal_ks, journal::seq_key(bad));
            tx.commit().unwrap();
        }
        // The later ack clears.
        meta.ack_journal_rows_at(&end, 2).unwrap();
        assert!(!meta.released_whole(5).unwrap());
        assert_eq!(ends_unacked(&meta), 0);

        // A flag up with no mark: the next ack that reads rows scans, finds
        // none, and lowers it.
        let (meta, _, _) = cut_fixture();
        meta.mark_released_whole(9).unwrap();
        {
            let mut tx = meta.db.write_tx();
            clear_released_whole_tx(&mut tx, &meta.local, 9).unwrap();
            tx.commit().unwrap();
        }
        assert!(flag_up(&meta));
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        let end = journaled_end_seq(&meta, 5);
        meta.ack_journal_rows_at(&end, 2).unwrap();
        assert!(
            !flag_up(&meta),
            "a scan that found no mark left the flag up"
        );
    }

    /// WP6.2b (round 2, SHOULD B): a mark left behind costs a ship nothing:
    /// the clear reads and decodes the shipped rows only while an own
    /// `DelegateNodeEnded` is journaled and not acked.
    #[test]
    fn a_left_behind_mark_costs_the_ordinary_ship_no_row_read() {
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        assert!(meta.released_whole(5).unwrap() && flag_up(&meta));
        for n in 0..20u64 {
            execute(
                &meta,
                &MutateOp::Create {
                    parent: ROOT_INO,
                    name: format!("f{n}"),
                    ino: (3 << 40) | (2000 + n),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(Rid {
                    node: 3,
                    incarnation: 1,
                    seq: n + 1,
                }),
            )
            .unwrap();
        }
        let seqs: Vec<u64> = meta
            .peek_journal_after(0)
            .unwrap()
            .iter()
            .map(|(s, _)| *s)
            .collect();
        assert!(seqs.len() >= 20, "{seqs:?}");
        assert_eq!(ends_unacked(&meta), 0);
        let before = meta.clear_rows_decoded_for_tests();
        meta.ack_journal_rows_at(&seqs, 2).unwrap();
        assert_eq!(
            meta.clear_rows_decoded_for_tests(),
            before,
            "an ordinary ship decoded rows"
        );
        assert!(meta.released_whole(5).unwrap(), "the mark is left behind");
        // The end, once journaled and shipped, is read and clears it.
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        assert_eq!(ends_unacked(&meta), 1);
        let end = journaled_end_seq(&meta, 5);
        meta.ack_journal_rows_at(&end, 3).unwrap();
        assert!(meta.clear_rows_decoded_for_tests() > before);
        assert!(!meta.released_whole(5).unwrap());
        assert_eq!(ends_unacked(&meta), 0);
    }

    /// WP6.2b: the ack that removes journal rows without a ship
    /// (`MetaStore::ack_journal`: fsck, a holder draining its journal) takes
    /// an own `DelegateNodeEnded` out of the count as a shipped ack does,
    /// and clears its mark. A count left up cost every later ordinary ship
    /// a read and decode of its rows.
    #[test]
    fn an_ack_upto_of_an_own_end_lowers_the_count_and_clears_the_mark() {
        let (meta, _, _) = cut_fixture();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        assert_eq!(ends_unacked(&meta), 1);
        assert!(meta.released_whole(5).unwrap());
        let tip = meta
            .peek_journal_after(0)
            .unwrap()
            .last()
            .map(|(s, _)| *s)
            .unwrap();
        crate::MetaStore::ack_journal(&meta, tip).unwrap();
        assert_eq!(ends_unacked(&meta), 0, "the acked end stayed counted");
        assert!(!meta.released_whole(5).unwrap(), "the mark stayed");
        // The ordinary ships that follow decode no row.
        for n in 0..5u64 {
            execute(
                &meta,
                &MutateOp::Create {
                    parent: ROOT_INO,
                    name: format!("g{n}"),
                    ino: (3 << 40) | (3000 + n),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(Rid {
                    node: 3,
                    incarnation: 1,
                    seq: n + 1,
                }),
            )
            .unwrap();
        }
        let seqs: Vec<u64> = meta
            .peek_journal_after(0)
            .unwrap()
            .iter()
            .map(|(s, _)| *s)
            .collect();
        assert!(!seqs.is_empty());
        let before = meta.clear_rows_decoded_for_tests();
        meta.ack_journal_rows_at(&seqs, 2).unwrap();
        assert_eq!(
            meta.clear_rows_decoded_for_tests(),
            before,
            "an ordinary ship decoded rows"
        );
    }

    /// WP6.2b: an `ack_upto` below an own end leaves it counted and its
    /// mark; the one that reaches it lowers the count and clears the mark.
    #[test]
    fn an_ack_upto_below_an_own_end_leaves_it_counted() {
        let (meta, _, _) = cut_fixture();
        execute(
            &meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: "before".into(),
                ino: (3 << 40) | 4000,
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(Rid {
                node: 3,
                incarnation: 1,
                seq: 1,
            }),
        )
        .unwrap();
        meta.delegate_release(&[whole_release(5)], 5, Default::default())
            .unwrap();
        meta.apply_records_journaled(&[stream_end(5)]).unwrap();
        let end = journaled_end_seq(&meta, 5);
        assert_eq!(end.len(), 1);
        assert!(end[0] > 1, "a row precedes the end");
        crate::MetaStore::ack_journal(&meta, end[0] - 1).unwrap();
        assert_eq!(ends_unacked(&meta), 1, "an ack below the end lowered it");
        assert!(meta.released_whole(5).unwrap());
        crate::MetaStore::ack_journal(&meta, end[0]).unwrap();
        assert_eq!(ends_unacked(&meta), 0);
        assert!(!meta.released_whole(5).unwrap());
    }

    /// ADR-64: no cut is journaled on a generation the takeover gate ended
    /// (such a stream releases rowless): the store fence refuses it with
    /// nothing written, and the node-local key is not set.
    #[test]
    fn a_gate_ended_generation_refuses_a_cut_row() {
        let (meta, d, _) = cut_fixture();
        meta.strand_for_takeover(2, &[5], None).unwrap();
        assert!(meta.deleg_ended_at_gate(5).unwrap());
        let journal = meta.journal_len().unwrap();
        let refused = meta.delegate_cut(1, 5, &[d], 0, Default::default());
        assert!(
            matches!(refused, Err(MetaError::NotAdmitted)),
            "{refused:?}"
        );
        assert_eq!(meta.journal_len().unwrap(), journal, "nothing was written");
        assert!(meta.own_cut_dirs(5).is_empty());
        assert!(meta.delegation_table_folded().cut_of(d).is_none());
    }

    /// An own-cut key that cannot be read cuts every subtree of the stream,
    /// which takes the table: one that fails is read again, never taken as
    /// "no subtree was cut".
    #[test]
    fn an_unreadable_own_cut_key_and_table_never_cut_nothing() {
        let (meta, d, e) = cut_fixture();
        meta.delegate_cut(1, 5, &[d], 0, Default::default())
            .unwrap();
        let mut tx = meta.db.write_tx();
        tx.insert(&meta.local, "deleg_own_cut:5", [0xff, 0xfe]);
        tx.commit().unwrap();
        meta.fail_ownership_reads_for_tests(0, 2);
        assert_eq!(meta.own_cut_dirs(5), BTreeSet::from([d, e]));
        assert_eq!(meta.read_fault_stats().errors, 2);
        // The fence refuses all of it, the uncut subtree too.
        let in_e = MutateOp::Unlink {
            parent: e,
            name: "x".into(),
        };
        assert!(matches!(
            meta.refuse_in_cut(&in_e, 5),
            Err(MetaError::NotAdmitted)
        ));
    }

    /// The store fence can refuse, so it does on a read that fails, at once:
    /// the table, or the name an op takes away.
    #[test]
    fn the_cut_fence_refuses_on_a_failed_read() {
        let (meta, d, _) = cut_fixture();
        meta.delegate_cut(1, 5, &[d], 0, Default::default())
            .unwrap();
        // Removing `/e` itself, which the stream still holds: not in the cut.
        let op = MutateOp::Rmdir {
            parent: ROOT_INO,
            name: "e".into(),
        };
        meta.refuse_in_cut(&op, 5).expect("outside the cut");
        for skip in 0..2 {
            meta.fail_ownership_reads_for_tests(skip, 1);
            let before = meta.read_fault_stats().errors;
            let refused = meta.refuse_in_cut(&op, 5);
            assert!(
                matches!(refused, Err(MetaError::NotAdmitted)),
                "read {skip}: {refused:?}"
            );
            assert_eq!(meta.read_fault_stats().errors, before + 1);
        }
        // None of them counts as an execution the core let into the cut.
        assert_eq!(meta.take_deleg_exec_in_cut(), 0);
        meta.refuse_in_cut(&op, 5).expect("outside the cut");
    }

    /// ADR-69: a restart seeds `shipped` below this node's unshipped
    /// journal rows of a generation (a root's appended row counts in the
    /// persisted log index and is not in the log), never at the index.
    #[test]
    fn shipped_is_seeded_below_the_unshipped_journal_rows() {
        let tag = crate::locks::LockTag::NONE;
        let create = |n: u64| MutateOp::Create {
            parent: ROOT_INO,
            name: format!("f{n}"),
            ino: (3 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let rid = |seq| Rid {
            node: 3,
            incarnation: 1,
            seq,
        };
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        let delegate = Meta::open_in_memory().unwrap();
        {
            let root = Meta::open(&db).unwrap();
            for n in 1..=3 {
                let (records, idx) = delegate
                    .delegate_execute(
                        &create(n),
                        Some(rid(n)),
                        9,
                        Default::default(),
                        &tag,
                        Now::same(0),
                    )
                    .unwrap();
                assert!(root
                    .apply_delegate_tx(&records, Some(rid(n)), 9, idx, Default::default())
                    .unwrap());
            }
            assert_eq!(root.log_stream_idx(9).unwrap(), 3);
        }
        let root = Meta::open(&db).unwrap();
        assert_eq!(root.log_stream_idx(9).unwrap(), 3, "the index counts them");
        assert_eq!(
            root.session().shipped_idx(9),
            0,
            "all three are unshipped journal rows"
        );
        // The stream's rows are in `streams` as they always were.
        assert_eq!(root.session().stream_applied(9), 3);
    }

    /// The store at `db` of a node that holds generation 9 on the root directory
    /// and executed `rows` creates under it, none in the log.
    fn holder_of_9(db: &std::path::Path, rows: u64) -> Meta {
        let meta = Meta::open(db).unwrap();
        meta.set_node_prefix(3).unwrap();
        let grant = LogRecord::delegate_one(3, 9, ROOT_INO, crate::record::SubtreeKind::Placed);
        meta.apply_segment(1, 1, &[grant], &Default::default())
            .unwrap();
        for n in 1..=rows {
            let op = MutateOp::Create {
                parent: ROOT_INO,
                name: format!("f{n}"),
                ino: meta.allocate_ino(ROOT_INO).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            let rid = Rid {
                node: 3,
                incarnation: 1,
                seq: n,
            };
            let deps = Default::default();
            let tag = crate::locks::LockTag::NONE;
            meta.delegate_execute(&op, Some(rid), 9, deps, &tag, Now::same(0))
                .unwrap();
        }
        meta
    }

    /// What a write submitted now names of generation 9.
    fn named_of_9(meta: &Meta) -> u64 {
        let deps = meta.session().deps().expect("no overflow");
        deps.streams.get(9).unwrap_or(0)
    }

    fn has(meta: &Meta, name: &str) -> bool {
        meta.lookup(ROOT_INO, name).unwrap().is_some()
    }

    /// A node restarted with rows of its own stream that the log does not have
    /// yet still holds the stream through them, as the core says it before the
    /// restart: a write based on one of them names it.
    #[test]
    fn a_reopened_holder_names_its_own_unshipped_rows() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        drop(holder_of_9(&db, 3));
        let meta = Meta::open(&db).unwrap();
        assert!(has(&meta, "f3"));
        assert_eq!(named_of_9(&meta), 3);
        assert_eq!(meta.session().stream_applied(9), 3);
        assert_eq!(meta.session().shipped_idx(9), 0, "none is in the log");
        assert_eq!(meta.log_stream_idx(9).unwrap(), 0);
    }

    /// Of its own rows, a restart counts those that are there: not one that was
    /// rolled back, or that a power loss took, and none above a hole.
    #[test]
    fn a_reopened_holder_does_not_name_rows_that_are_gone() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("lost.db");
        let meta = holder_of_9(&db, 3);
        assert_eq!(
            meta.truncate_unsynced_journal(&BTreeMap::from([(9, 1)]))
                .unwrap(),
            2
        );
        drop(meta);
        let meta = Meta::open(&db).unwrap();
        assert!(has(&meta, "f1") && !has(&meta, "f2") && !has(&meta, "f3"));
        assert_eq!(named_of_9(&meta), 1);

        // A takeover's gate rolls the node's own rows back and queues them: they
        // run again under another place.
        for class in [RowCommit::LONE, RowCommit::DELEG_GROUP] {
            let db = dir.path().join(format!("gate-{class:?}.db"));
            let _class = journal::PendingClass::set(class);
            let meta = holder_of_9(&db, 3);
            meta.strand_for_takeover(2, &[9], None).unwrap();
            assert_eq!(meta.pending_replays().unwrap().len(), 3);
            drop(meta);
            let meta = Meta::open(&db).unwrap();
            assert!(!has(&meta, "f1"));
            assert_eq!(named_of_9(&meta), 0, "{class:?}");
        }

        // A deposed root sets the rows aside that it had appended for the holder.
        let db = dir.path().join("root.db");
        let root = Meta::open(&db).unwrap();
        root.set_holder_epoch(1);
        let grant = LogRecord::delegate_one(3, 9, ROOT_INO, crate::record::SubtreeKind::Placed);
        root.apply_segment(1, 1, &[grant], &Default::default())
            .unwrap();
        let holder = holder_of_9(&dir.path().join("holder.db"), 3);
        for row in holder.delegate_txs_from(9, 1, usize::MAX).unwrap() {
            assert!(root
                .apply_delegate_tx(&row.records, row.rid, 9, row.idx, row.deps)
                .unwrap());
        }
        root.strand_deposed(2).unwrap();
        assert_eq!(root.deleg_backup_tail(9).unwrap().len(), 3);
        drop(root);
        let root = Meta::open(&db).unwrap();
        assert!(!has(&root, "f1"));
        assert_eq!(named_of_9(&root), 0);

        // (No path leaves a hole. Row 3 may rest on the row that is missing.)
        let db = dir.path().join("hole.db");
        let meta = holder_of_9(&db, 3);
        let heads = read_journal_tx_heads(&meta.db.read_tx(), &meta).unwrap();
        let (second, _) = heads.iter().find(|(_, h)| h.idx == 2).unwrap();
        let mut tx = meta.db.write_tx();
        tx.remove(&meta.journal_tx, tx_key(*second));
        tx.commit().unwrap();
        drop(meta);
        assert_eq!(named_of_9(&Meta::open(&db).unwrap()), 1);
    }

    /// A process takes the node's own rows back while it runs: a takeover's gate, or a
    /// rebuild. What names one of them gets the answer that it gets in a process that ran
    /// the rows itself: not held, and lost once the generation's end is in.
    #[test]
    fn a_node_does_not_hold_its_rows_once_they_are_taken_back() {
        let end = LogRecord::DelegateNodeEnded {
            node: 3,
            gen: 9,
            through: 0,
        };
        let mut third = crate::session::Streams::NONE;
        assert!(third.raise(9, 3));
        let third = crate::session::Position {
            streams: third,
            ..Default::default()
        };
        let answers = |meta: &Meta| {
            let session = meta.session();
            (session.reaches_streams(&third), session.deps_lost(&third))
        };
        for rebuild in [false, true] {
            let run = |restart: bool| {
                let dir = tempfile::tempdir().unwrap();
                let db = dir.path().join("m.db");
                let mut meta = holder_of_9(&db, 3);
                // (The core says so to the process that ran them.)
                meta.session().note_stream(9, 3);
                if restart {
                    drop(meta);
                    meta = Meta::open(&db).unwrap();
                }
                if rebuild {
                    let side = holder_of_9(&dir.path().join("side.db"), 0);
                    meta.replace_ns_from_rebuilt(&side, &Default::default())
                        .unwrap();
                } else {
                    meta.strand_for_takeover(2, &[9], None).unwrap();
                }
                assert!(!has(&meta, "f3"));
                assert_eq!(meta.pending_replays().unwrap().len(), 3);
                assert_eq!(named_of_9(&meta), 0);
                let before = answers(&meta);
                meta.apply_segment(2, 1, std::slice::from_ref(&end), &Default::default())
                    .unwrap();
                meta.session().void_stream(9, 0);
                meta.session().note_void_cut(9, 0);
                (before, answers(&meta))
            };
            let restarted = run(true);
            assert_eq!(restarted, run(false), "rebuild: {rebuild}");
            assert_eq!(restarted, ((false, false), (true, true)), "{rebuild}");
        }
    }

    /// A row that is in the journal again when the pass reports, under its old place, is
    /// still held; so are all if the pass failed, also once the log has them.
    #[test]
    fn rows_that_are_still_there_or_in_the_log_are_not_taken_back() {
        let dir = tempfile::tempdir().unwrap();
        let meta = holder_of_9(&dir.path().join("m.db"), 3);
        meta.session().note_stream(9, 3);
        let held_after_a_report = || {
            meta.report_rolled_back();
            meta.session().stream_applied(9)
        };
        // (What a pass that fails after the strand leaves.)
        meta.stage_own_rows_gone(9);
        assert_eq!(held_after_a_report(), 3);

        let rows = meta.delegate_txs_from(9, 1, usize::MAX).unwrap();
        meta.strand_for_takeover(2, &[9], None).unwrap();
        assert_eq!(meta.session().stream_applied(9), 0);
        let row = &rows[0];
        assert!(meta
            .apply_delegate_tx(&row.records, row.rid, 9, 1, row.deps)
            .unwrap());
        meta.session().note_stream(9, 3);
        meta.stage_own_rows_gone(9);
        assert_eq!(held_after_a_report(), 1);

        let meta = holder_of_9(&dir.path().join("shipped.db"), 3);
        meta.session().note_stream(9, 3);
        meta.stage_own_rows_gone(9);
        for (seq, row) in (2..).zip(meta.delegate_txs_from(9, 1, usize::MAX).unwrap()) {
            let of: Vec<_> = row.records.iter().map(|_| (9, row.idx)).collect();
            let at: Vec<_> = row.records.iter().map(|_| seq).collect();
            meta.apply_segment_rows(seq, 1, 0, &at, &of, &row.records, &Default::default())
                .unwrap();
        }
        assert_eq!(meta.journal_len().unwrap(), 0, "premise");
        meta.report_rolled_back();
        assert_eq!(meta.session().stream_applied(9), 3);
    }

    /// What is left cannot be read: the next report asks again.
    #[test]
    fn rows_are_taken_back_by_the_next_report_if_the_first_cannot_read() {
        let dir = tempfile::tempdir().unwrap();
        let meta = holder_of_9(&dir.path().join("m.db"), 3);
        meta.strand_for_takeover(2, &[9], None).unwrap();
        meta.session().note_stream(9, 3);
        meta.stage_own_rows_gone(9);
        crate::fail_log_stream_idx_reads_on_this_thread_for_tests(9, 1);
        meta.report_rolled_back();
        assert_eq!(meta.session().stream_applied(9), 3);
        meta.report_rolled_back();
        assert_eq!(meta.session().stream_applied(9), 0);
    }

    /// A power cut leaves half of the last row in the store's journal file: the store
    /// opens without that row, and names what is before it.
    #[test]
    fn a_reopened_holder_with_a_torn_last_row_names_the_rows_before_it() {
        for rows in 1..=3 {
            for torn in [1, 60] {
                let dir = tempfile::tempdir().unwrap();
                let db = dir.path().join("m.db");
                holder_of_9(&db, rows).drop_without_close_for_tests();
                // (Room past the last record is zeros.)
                let used = |file: &std::path::PathBuf| {
                    let bytes = std::fs::read(file).unwrap();
                    bytes.iter().rposition(|b| *b != 0).map_or(0, |at| at + 1)
                };
                let mut files = crate::store::journal_files(&db);
                files.retain(|file| used(file) > 0);
                files.sort();
                let last = files.last().unwrap();
                let file = std::fs::File::options().write(true).open(last).unwrap();
                file.set_len((used(last) - torn) as u64).unwrap();

                let meta = Meta::open(&db).expect("a torn end is no fault");
                for n in 1..=rows {
                    assert_eq!(has(&meta, &format!("f{n}")), n < rows, "f{n} of {rows}");
                }
                assert_eq!(named_of_9(&meta), rows - 1);
            }
        }
    }

    /// A row of the node's journal that cannot be read: the open refuses the store, says
    /// so, and changes no row. With the row back, the store opens.
    #[test]
    fn a_store_with_an_unreadable_journal_row_is_refused_and_not_changed() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        let meta = holder_of_9(&db, 3);
        let heads = read_journal_tx_heads(&meta.db.read_tx(), &meta).unwrap();
        let key = tx_key(heads[1].0);
        let put = |meta: &Meta, value: &[u8]| {
            let mut tx = meta.db.write_tx();
            tx.insert(&meta.journal_tx, key.clone(), value);
            tx.commit().unwrap();
        };
        let row = meta.db.read_tx().get(&meta.journal_tx, &key).unwrap();
        let row = row.unwrap().to_vec();
        put(&meta, &row[..1]);
        drop(meta);
        let before = crate::store::close_tests::rows(&db);
        let refused = Meta::open(&db).err().expect("opened").to_string();
        for says in ["this node's journal", "changed and removed nothing. Keep"] {
            assert!(refused.contains(says), "{refused}");
        }
        assert!(!refused.contains("removing"), "{refused}");
        assert!(crate::store::close_tests::rows(&db) == before);

        let store = fjall::SingleWriterTxDatabase::builder(&db).open().unwrap();
        let table = store
            .keyspace("journal_tx", crate::store::ns_options)
            .unwrap();
        let mut tx = store.write_tx();
        tx.insert(&table, key, row);
        tx.commit().unwrap();
        drop((table, store));
        assert_eq!(named_of_9(&Meta::open(&db).unwrap()), 3);
    }

    /// The generation ends without the node's last rows: nothing waits for them,
    /// whether the end comes after the restart or came before it.
    #[test]
    fn a_reopened_holder_names_no_row_past_the_end_of_its_generation() {
        let end = LogRecord::DelegateNodeEnded {
            node: 3,
            gen: 9,
            through: 1,
        };
        for before in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("m.db");
            let mut meta = holder_of_9(&db, 3);
            // (The second half as `Replica::apply_segment` does it.)
            let ends = |meta: &Meta| {
                meta.apply_segment(2, 1, std::slice::from_ref(&end), &Default::default())
                    .unwrap();
                meta.session().void_stream(9, 1);
                meta.session().note_void_cut(9, 1);
            };
            if before {
                ends(&meta);
            }
            drop(meta);
            meta = Meta::open(&db).unwrap();
            if !before {
                assert_eq!(named_of_9(&meta), 3);
                ends(&meta);
            }
            assert!(named_of_9(&meta) <= 1, "before the restart: {before}");
            let mut third = crate::session::Streams::NONE;
            assert!(third.raise(9, 3));
            let third = crate::session::Position {
                streams: third,
                ..Default::default()
            };
            assert!(meta.session().reaches_streams(&third), "waits for ever");
            assert!(meta.session().deps_lost(&third));
        }
    }

    /// A takeover's strand of this node's own delegate rows takes them out
    /// of the journal and sets the stream counter to the log's index (no
    /// hole: step 6); every generation this node holds is marked in the
    /// same transaction: it ends at the gate.
    /// From the mark on, under the writer lock, the node's own delegate
    /// execution under it is refused unwritten (`NotAdmitted`: the fast
    /// path admitted it before the strand, the store is the fence), while
    /// the root's append of a delegate's row and the root's own writes are
    /// not.
    #[test]
    fn a_takeover_strand_ends_every_own_generation() {
        let meta = Meta::open_in_memory().unwrap();
        let tag = crate::locks::LockTag::NONE;
        let create = |name: &str, n: u64| MutateOp::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: (3 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let rid = |seq| Rid {
            node: 3,
            incarnation: 1,
            seq,
        };
        for n in 1..=3 {
            let (_, idx) = meta
                .delegate_execute(
                    &create(&format!("f{n}"), n),
                    Some(rid(n)),
                    5,
                    Default::default(),
                    &tag,
                    Now::same(0),
                )
                .unwrap();
            assert_eq!(idx, n);
        }
        // Before the strand the generation executes.
        assert!(!meta.deleg_ended_at_gate(5).unwrap());
        let stranded = meta.strand_for_takeover(2, &[5, 9], None).unwrap();
        assert_eq!(stranded.locals, 3, "{stranded:?}");
        assert!(meta.deleg_ended_at_gate(5).unwrap());
        assert!(
            meta.deleg_ended_at_gate(9).unwrap(),
            "a generation without a row here ends at the gate too"
        );
        assert!(
            !meta.deleg_ended_at_gate(11).unwrap(),
            "not one of this node's"
        );
        assert_eq!(meta.log_stream_idx(5).unwrap(), 0);
        assert_eq!(
            meta.delegate_idx(5).unwrap(),
            meta.log_stream_idx(5).unwrap(),
            "the stream has no hole: its counter is the log's"
        );
        assert!(meta.delegate_txs_from(5, 1, usize::MAX).unwrap().is_empty());

        // The fence: the node's own execution under an ended generation is
        // refused, nothing written, no index consumed.
        let journal = meta.journal_len().unwrap();
        for gen in [5, 9] {
            let refused = meta.delegate_execute(
                &create("f4", 4),
                Some(rid(4)),
                gen,
                Default::default(),
                &tag,
                Now::same(0),
            );
            assert!(
                matches!(refused, Err(MetaError::NotAdmitted)),
                "gen {gen}: {refused:?}"
            );
            assert_eq!(meta.journal_len().unwrap(), journal);
            assert_eq!(meta.delegate_idx(5).unwrap(), 0);
            assert!(meta.lookup(ROOT_INO, "f4").unwrap().is_none());
        }
        // A generation this node still delegates is not fenced (once the stranded
        // rows are replayed: ADR-101).
        for row in meta.pending_replays().unwrap() {
            meta.forget_replay(row.queue_seq).unwrap();
        }
        meta.delegate_execute(
            &create("f4", 4),
            Some(rid(4)),
            11,
            Default::default(),
            &tag,
            Now::same(0),
        )
        .unwrap();

        // The root's append of a delegate's row of the ended generation is
        // not this node's execution: it applies.
        let delegate = Meta::open_in_memory().unwrap();
        let (records, idx) = delegate
            .delegate_execute(
                &create("f5", 5),
                Some(rid(5)),
                9,
                Default::default(),
                &tag,
                Now::same(0),
            )
            .unwrap();
        assert!(meta
            .apply_delegate_tx(&records, Some(rid(5)), 9, idx, Default::default())
            .unwrap());
        assert!(meta.lookup(ROOT_INO, "f5").unwrap().is_some());
        // And the root's own path keeps working.
        execute(&meta, &create("f6", 6), Some(rid(6))).unwrap();
        assert!(meta.lookup(ROOT_INO, "f6").unwrap().is_some());

        // Nothing stranded at all (the tail is the whole gate's work): the
        // generation still ends, or a write between the strand and the
        // tail's re-journal would precede it.
        let quiet = Meta::open_in_memory().unwrap();
        assert!(!quiet.strand_for_takeover(2, &[7], None).unwrap().any());
        assert!(quiet.deleg_ended_at_gate(7).unwrap());
        let refused = quiet.delegate_execute(
            &create("f1", 1),
            Some(rid(1)),
            7,
            Default::default(),
            &tag,
            Now::same(0),
        );
        assert!(
            matches!(refused, Err(MetaError::NotAdmitted)),
            "{refused:?}"
        );
        assert!(!quiet.strand_for_takeover(3, &[], None).unwrap().any());
    }
}

/// `local` kv: the next stream index a delegate assigns under a
/// generation.
pub(crate) fn deleg_idx_key(gen: u64) -> String {
    format!("deleg_idx:{gen}")
}

/// Whether this node assigned stream indices under `gen` (it executed rows
/// of it as its delegate), in the caller's snapshot or transaction.
pub(crate) fn deleg_idx_assigned_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<bool, MetaError> {
    Ok(kv_get_tx(r, local, &deleg_idx_key(gen))?
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|i| i > 0))
}

/// The `local` key prefixes of [`deleg_log_idx_key`] and [`deleg_void_cut_key`]:
/// scanned by the restart's seeding ([`Meta::persisted_generations`]) and
/// copied by the in-process rebuild ([`Meta::replace_ns_from_rebuilt`]).
pub(crate) const DELEG_LOG_IDX_PREFIX: &str = "deleg_log_idx:";
pub(crate) const DELEG_VOID_CUT_PREFIX: &str = "deleg_void_cut:";
/// `local` kv (plan 46 M1.3 step 15b, ADR-64): the subtrees this node's own
/// stream `gen` cut and has not released, sorted, comma-separated. Written in
/// the transaction of the `ReleaseCut` row ([`Meta::delegate_cut`]); cleared
/// by the apply of the stream's release row for that subtree, its
/// `StreamReleased` or its `DelegateNodeEnded`, wherever that runs.
pub(crate) const DELEG_OWN_CUT_PREFIX: &str = "deleg_own_cut:";

fn deleg_own_cut_key(gen: u64) -> String {
    format!("{DELEG_OWN_CUT_PREFIX}{gen}")
}

/// The subtrees of an own-cut key; `None` when any of them cannot be parsed
/// (the key is then no evidence of what was cut: callers fail closed).
fn parse_own_cut(v: &str) -> Option<std::collections::BTreeSet<Ino>> {
    v.split(',')
        .filter(|d| !d.is_empty())
        .map(|d| d.parse().ok())
        .collect()
}

pub(crate) fn own_cut_dirs_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<std::collections::BTreeSet<Ino>, MetaError> {
    match kv_get_tx(r, local, &deleg_own_cut_key(gen))? {
        Some(v) => parse_own_cut(&v).ok_or_else(|| {
            MetaError::Invalid(format!("the own-cut key of {gen} cannot be parsed"))
        }),
        None => Ok(Default::default()),
    }
}

fn put_own_cut_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
    dirs: &std::collections::BTreeSet<Ino>,
) {
    if dirs.is_empty() {
        tx.remove(local, deleg_own_cut_key(gen).into_bytes());
    } else {
        let v = dirs
            .iter()
            .map(|d| d.to_string())
            .collect::<Vec<_>>()
            .join(",");
        kv_set_tx(tx, local, &deleg_own_cut_key(gen), &v);
    }
}

/// This node's stream `gen` cut `dirs`: they join its own-cut key.
pub(crate) fn mark_own_cut_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    dirs: &[Ino],
) -> Result<(), MetaError> {
    let mut set = own_cut_dirs_tx(&*tx, &meta.local, gen)?;
    set.extend(dirs.iter().copied());
    meta.own_cut_gens
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(gen);
    meta.own_cut_any.store(true, Ordering::Release);
    put_own_cut_tx(tx, &meta.local, gen, &set);
    Ok(())
}

/// `local` kv (WP6.2b, ADR-64 amendment): this node released its own stream
/// `gen` whole. Written in the transaction of its own `StreamReleased` row
/// ([`Meta::delegate_release`]), or alone, synced, for a recall answered
/// rowless for a stream never installed ([`Meta::mark_released_whole`]).
/// Cleared where the log ends the generation: `apply_segment`'s end and
/// orphan loops, the takeover strand's orphan ends, the rebuild's void-cut
/// branch, and the ack of a shipped own end (the root's own stream,
/// ADR-55); never at a journal-time or streamed-ahead end, which may
/// strand. A restart reads it instead of the lost in-memory hand-back: the
/// stream is taken up as the remnant of its release, never with a subtree a
/// later grow added. A mark for a generation this node never sees ended
/// (a recall of a grant the root never ships) is left behind: one key each,
/// bounded by the number of recalls.
pub(crate) const DELEG_RELEASED_WHOLE_PREFIX: &str = "deleg_released_whole:";

fn deleg_released_whole_key(gen: u64) -> String {
    format!("{DELEG_RELEASED_WHOLE_PREFIX}{gen}")
}

pub(crate) fn mark_released_whole_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) {
    kv_set_tx(tx, local, &deleg_released_whole_key(gen), "1");
}

pub(crate) fn clear_released_whole_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<(), MetaError> {
    for key in [
        deleg_released_whole_key(gen),
        deleg_released_sticky_key(gen),
    ] {
        if tx.get(local, key.as_bytes())?.is_some() {
            tx.remove(local, key.into_bytes());
        }
    }
    Ok(())
}

/// `local` kv: this node's releases of sticky subtrees in one stream. The row
/// doesn't say the kind and the table forgets it with the row, but an unmount
/// that leaves the row here has to say so: a placed grant ends by itself, a
/// sticky one only with the row. Read together with the journal's rows, so what
/// is left of it after they reached the log says nothing. Goes with the
/// released-whole mark ([`clear_released_whole_tx`]).
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct StickyReleased {
    /// One by one (`SubtreeReleased`).
    pub single: std::collections::BTreeSet<Ino>,
    /// With the whole stream (`StreamReleased`).
    pub whole: std::collections::BTreeSet<Ino>,
}

fn deleg_released_sticky_key(gen: u64) -> String {
    format!("deleg_released_sticky:{gen}")
}

/// `records` release `sticky` (the sticky ones of the stream) or a part of it.
fn note_sticky_release_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    records: &[LogRecord],
    gen: u64,
    sticky: &std::collections::BTreeSet<Ino>,
) -> Result<(), MetaError> {
    let mut noted = sticky_released_tx(&*tx, local, gen)?;
    for record in records {
        match record {
            LogRecord::SubtreeReleased { dir, .. } => noted.single.extend(sticky.get(dir)),
            LogRecord::StreamReleased { .. } => noted.whole.extend(sticky),
            _ => {}
        }
    }
    let row = postcard::to_allocvec(&noted)?;
    tx.insert(local, deleg_released_sticky_key(gen).into_bytes(), row);
    Ok(())
}

pub(crate) fn sticky_released_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<StickyReleased, MetaError> {
    match r.get(local, deleg_released_sticky_key(gen).as_bytes())? {
        Some(v) => Ok(crate::record::from_bytes_exact(&v)?),
        None => Ok(StickyReleased::default()),
    }
}

pub(crate) fn released_whole_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<bool, MetaError> {
    Ok(kv_get_tx(r, local, &deleg_released_whole_key(gen))?.is_some())
}

/// The apply of stream `gen`'s release row: `dir` (`None`: every subtree)
/// leaves its own-cut key. A no-op where the key is not (every replica but
/// the holder, and the holder before any cut: one atomic load).
pub(crate) fn clear_own_cut_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    dir: Option<Ino>,
) -> Result<(), MetaError> {
    if !meta.own_cut_any.load(Ordering::Acquire) {
        return Ok(());
    }
    let mut set = own_cut_dirs_tx(&*tx, &meta.local, gen)?;
    if set.is_empty() {
        return Ok(());
    }
    match dir {
        Some(d) => {
            set.remove(&d);
        }
        None => set.clear(),
    }
    put_own_cut_tx(tx, &meta.local, gen, &set);
    if set.is_empty() {
        // The last subtree of the generation: the flag goes down with the
        // last key (a cut node would else scan the keys on every table read
        // for the life of the process). Lowered before the commit; the writer
        // is single and a mark raises it again.
        let mut gens = meta
            .own_cut_gens
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        gens.remove(&gen);
        if gens.is_empty() {
            meta.own_cut_any.store(false, Ordering::Release);
        }
    }
    Ok(())
}

/// `local` kv: the highest index of generation `gen` this replica holds
/// *from the log* (appended in the root's journal here, or applied from
/// a segment) — never a shadow's (phase 2b: a successor root's cursor,
/// a delegate's re-stream start). A row appended here counts only while
/// it is in the journal: one that leaves it unshipped takes the index
/// back below it ([`retract_log_idx_tx`], from `spec::strand_local_tx`).
pub(crate) fn deleg_log_idx_key(gen: u64) -> String {
    format!("{DELEG_LOG_IDX_PREFIX}{gen}")
}

/// `local` kv: the cut of generation `gen` the log's `DelegateNodeEnded` record
/// carried (plan 43 C2): the highest stream index its root appended before
/// the generation ended. Raise-only, except that it goes when the journal
/// row of the record that set it is stranded unshipped
/// ([`retract_void_cut_tx`]). Absent for a generation not ended by one: the
/// cut of an orphan end is what the replica holds of it from the log
/// (`deleg_log_idx_key`).
pub(crate) fn deleg_void_cut_key(gen: u64) -> String {
    format!("{DELEG_VOID_CUT_PREFIX}{gen}")
}

/// `local` kv: `epoch:idx`, the newest index of generation `gen` whose
/// root append the pre-S3 stream of root epoch `epoch` delivered here
/// while this node, the generation's delegate, still held the transaction
/// as its own `Local` row (L1). In that tenure's log such a row is earlier
/// than every transaction the stream delivers after it, so a streamed
/// transaction installed in its log place goes after it, not under it
/// (`spec::row_is_ordered_at`).
fn deleg_streamed_key(gen: u64) -> String {
    format!("deleg_streamed:{gen}")
}

/// What [`deleg_streamed_key`] holds for `gen`: `(epoch, idx)`.
pub(crate) fn deleg_streamed_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<Option<(u64, u64)>, MetaError> {
    Ok(
        kv_get_tx(r, local, &deleg_streamed_key(gen))?.and_then(|v| {
            let (e, i) = v.split_once(':')?;
            Some((e.parse().ok()?, i.parse().ok()?))
        }),
    )
}

/// The generation `gen` ended in the log: its [`deleg_streamed_key`] goes.
pub(crate) fn clear_deleg_streamed_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) {
    tx.remove(local, deleg_streamed_key(gen).into_bytes());
}

/// The root's stream of epoch `epoch` delivered its append of delegation
/// origin `(gen, idx)`: if this node holds that transaction as its own
/// outstanding `Local` row, raise [`deleg_streamed_key`] to it. True when
/// it wrote.
pub(crate) fn note_deleg_streamed_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    epoch: u64,
    (gen, idx): (u64, u64),
) -> Result<bool, MetaError> {
    if gen == 0 {
        return Ok(false);
    }
    let held = match journal_origins_from(&*tx, meta, gen, idx)?.next() {
        Some(row) => row?.0 == idx,
        None => false,
    };
    if !held {
        return Ok(false);
    }
    match deleg_streamed_tx(&*tx, &meta.local, gen)? {
        Some((e, _)) if e > epoch => return Ok(false),
        Some((e, i)) if e == epoch && i >= idx => return Ok(false),
        _ => {}
    }
    kv_set_tx(
        tx,
        &meta.local,
        &deleg_streamed_key(gen),
        &format!("{epoch}:{idx}"),
    );
    Ok(true)
}

/// `local` kv: the boot on which this node, the delegate of `gen`, was
/// granted it ([`Meta::deleg_note_held`]).
fn deleg_held_key(gen: u64) -> String {
    format!("deleg_held_boot:{gen}")
}

/// `local` kv: a backup was in play over this node's own stream `gen`
/// ([`Meta::deleg_backed`]).
fn deleg_backed_key(gen: u64) -> String {
    format!("deleg_backed:{gen}")
}

/// `local` kv: this node's takeover gate ended its own generation `gen`
/// (`Meta::strand_for_takeover`): its rows were re-appended under the
/// generation or replayed by rid; this node, its delegate, never executes
/// in it again.
fn deleg_ended_at_gate_key(gen: u64) -> String {
    format!("deleg_ended_at_gate:{gen}")
}

/// Whether the mark of [`deleg_ended_at_gate_key`] is set, in the caller's
/// snapshot or transaction.
pub(crate) fn deleg_ended_at_gate_tx(
    r: &impl Readable,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<bool, MetaError> {
    Ok(kv_get_tx(r, local, &deleg_ended_at_gate_key(gen))?.is_some())
}

/// Mark generation `gen` ended at this node's takeover gate (see
/// [`deleg_ended_at_gate_key`]).
pub(crate) fn mark_deleg_ended_at_gate_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) {
    kv_set_tx(tx, local, &deleg_ended_at_gate_key(gen), "1");
}

fn deleg_claim_replayed_key(gen: u64) -> String {
    format!("deleg_claim_replayed:{gen}")
}

/// Mark generation `gen`: the takeover gate left some of this node's own rows
/// of it to the replay by rid (they could not go back under their origin), in
/// the transaction that did so. A claim cannot journal the generation's
/// release row behind rows the log lacks, and the mark outlives a crash right
/// after the commit. Never cleared (generations are not reused, ADR-43).
pub(crate) fn mark_deleg_claim_replayed_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) {
    kv_set_tx(tx, local, &deleg_claim_replayed_key(gen), "1");
}

/// Plan 46 M1.2 step 6: the stream counters of the generations this node's
/// takeover gate ended are the log's index of each, once the gate re-appended
/// its own rows under them ([`settle_deleg_idx_at_log_tx`], for the
/// generations the gate ended only).
pub(crate) fn end_own_streams_at_log_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gens: &[u64],
) -> Result<(), MetaError> {
    for gen in gens {
        if deleg_ended_at_gate_tx(&*tx, local, *gen)? {
            settle_deleg_idx_at_log_tx(tx, local, *gen)?;
        }
    }
    Ok(())
}

/// Plan 46 M1.2 step 6 (c3-spec D7): an ended-at-the-gate generation's stream
/// counter is the log's index of it: the rows the gate did not re-append
/// left the journal and are replayed by rid, as root rows, so the stream
/// has no row past what the log holds of it (no hole) and a recall of it
/// is answered from the counter.
pub(crate) fn settle_deleg_idx_at_log_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<(), MetaError> {
    let at = kv_get_tx(tx, local, &deleg_log_idx_key(gen))?
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    kv_set_tx(tx, local, &deleg_idx_key(gen), &at.to_string());
    Ok(())
}

/// `local` key prefix of the stream positions a `DropHeld` of the log fills
/// (ADR-59 part B, drop contiguity): `deleg_fill:` + gen + idx, big-endian.
/// Kept for good (a few bytes per rolled-back stream row; a generation's
/// stream state is never cleaned): a log index taken back below a fill and
/// raised again passes it again.
pub(crate) const DELEG_FILL_PREFIX: &[u8] = b"deleg_fill:";

fn deleg_fill_key(gen: u64, idx: u64) -> Vec<u8> {
    let mut k = DELEG_FILL_PREFIX.to_vec();
    k.extend_from_slice(&gen.to_be_bytes());
    k.extend_from_slice(&idx.to_be_bytes());
    k
}

pub(crate) fn decode_deleg_fill_key(k: &[u8]) -> Result<(u64, u64), MetaError> {
    let pair = || -> Option<(u64, u64)> {
        let (gen, idx) = k.strip_prefix(DELEG_FILL_PREFIX)?.split_at_checked(8)?;
        Some((
            u64::from_be_bytes(gen.try_into().ok()?),
            u64::from_be_bytes(idx.try_into().ok()?),
        ))
    };
    pair().ok_or_else(|| MetaError::Invalid("deleg_fill key".into()))
}

/// ADR-59 part B (drop contiguity): the log carries a `DropHeld` whose no-op
/// row stands at `(gen, idx)`. Recorded; and the log index of `gen` counts it
/// as soon as it reaches `idx - 1` (here, or at the raise that brings it
/// there: [`bump_log_idx_tx`]). A fill is a row at its place in the stream's
/// order: the rows the drop redid below it land after the record.
pub(crate) fn note_stream_fill_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    idx: u64,
) -> Result<(), MetaError> {
    if gen == 0 || idx == 0 {
        return Ok(());
    }
    tx.insert(&meta.local, deleg_fill_key(gen, idx), Vec::new());
    meta.any_stream_fill
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let cur = kv_get_tx(&*tx, &meta.local, &deleg_log_idx_key(gen))?
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if cur + 1 >= idx {
        bump_log_idx_tx(tx, meta, gen, idx)?;
    }
    Ok(())
}

/// Whether a `DropHeld` of the log fills the position `(gen, idx)`.
pub(crate) fn is_stream_fill_tx(
    r: &impl Readable,
    meta: &Meta,
    gen: u64,
    idx: u64,
) -> Result<bool, MetaError> {
    Ok(r.get(&meta.local, deleg_fill_key(gen, idx))?.is_some())
}

/// The highest index reached from `idx` over the consecutive fills of `gen`
/// above it.
fn past_stream_fills(r: &impl Readable, meta: &Meta, gen: u64, idx: u64) -> Result<u64, MetaError> {
    let mut at = idx;
    if !meta
        .any_stream_fill
        .load(std::sync::atomic::Ordering::Relaxed)
    {
        return Ok(at);
    }
    while r.get(&meta.local, deleg_fill_key(gen, at + 1))?.is_some() {
        at += 1;
    }
    Ok(at)
}

impl Meta {
    /// `idx` raised over the consecutive positions of `gen` right above it
    /// that a `DropHeld` of the log fills (one atomic read when none is).
    pub fn stream_fills_past(&self, gen: u64, idx: u64) -> Result<u64, MetaError> {
        if !self
            .any_stream_fill
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Ok(idx);
        }
        super::read_faults::check("stream_fills_past")?;
        past_stream_fills(&self.db.read_tx(), self, gen, idx)
    }

    /// Every stream position a `DropHeld` of the log fills, into the
    /// session (open).
    pub(crate) fn load_stream_fills(&self) -> Result<(), MetaError> {
        let r = self.db.read_tx();
        let mut any = false;
        for guard in r.prefix(&self.local, DELEG_FILL_PREFIX) {
            let (k, _) = guard.into_inner()?;
            let Ok((gen, idx)) = decode_deleg_fill_key(&k) else {
                continue;
            };
            any = true;
            self.session.note_stream_fill(gen, idx);
        }
        self.any_stream_fill
            .store(any, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

/// Raise the persisted log index of `gen` to `idx`.
///
/// The one place that raises it, so the place the rows a deposition held
/// (`Meta::hold_row_tx`, ADR-57) come back: every held row of `gen` at or
/// below the log's index is in the log (a segment's re-ship, or this node's
/// own append as a later root), and its hold goes in this transaction.
pub(crate) fn bump_log_idx_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    idx: u64,
) -> Result<(), MetaError> {
    if gen == 0 {
        return Ok(());
    }
    let local = &meta.local;
    let key = deleg_log_idx_key(gen);
    let cur = kv_get_tx(tx, local, &key)?
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    // ADR-59 part B (drop contiguity): the fills right above are the
    // stream's rows too.
    let idx = past_stream_fills(&*tx, meta, gen, idx.max(cur))?;
    meta.release_through_tx(tx, super::backup::deleg_epoch(gen), idx.max(cur))?;
    if idx > cur {
        kv_set_tx(tx, local, &key, &idx.to_string());
        // Plan 46 M1.2 step 6: the stream counter of a generation this node's
        // gate ended is the log's index of it ([`settle_deleg_idx_at_log_tx`]),
        // so a row appended later (the gate's re-append of its own rows)
        // raises it in the very transaction that raises the log's index: a
        // failure or a crash between that commit and the gate's own settle
        // (`local::end_own_streams_at_log_tx`) leaves no counter behind the log.
        // Raised only: an own row still in the journal keeps its index.
        if deleg_ended_at_gate_tx(&*tx, local, gen)? {
            let counter = kv_get_tx(&*tx, local, &deleg_idx_key(gen))?
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0);
            if idx > counter {
                kv_set_tx(tx, local, &deleg_idx_key(gen), &idx.to_string());
            }
        }
    }
    Ok(())
}

/// Take the persisted log index of `gen` back below `idx`: the row at
/// `idx` was appended in this root's journal (`bump_log_idx_tx` counted
/// it) and now leaves the journal without a segment carrying it. Lowered
/// only when the index counted that row (`idx` at or below it). A row a segment carried retired with the segment's own
/// bump, so every journal row of `gen` sits above what the log holds,
/// and a delegate's own row still in the journal sits above it too (one
/// this node shipped itself was counted at its ack, and is no longer
/// there; a row held back while a later one ships is the exception, as on
/// every replica that applies the segment).
///
/// ADR-59 part B (drop contiguity): the fills right above `idx - 1` are in the
/// log whatever leaves the journal (a `DropHeld` of the log is the stream's
/// row there), so the index is lowered only to below the first position the
/// log does not carry. Returns the index it was set to, if it was lowered.
pub(crate) fn retract_log_idx_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    gen: u64,
    idx: u64,
) -> Result<Option<u64>, MetaError> {
    if gen == 0 || idx == 0 {
        return Ok(None);
    }
    let key = deleg_log_idx_key(gen);
    let cur = kv_get_tx(tx, &meta.local, &key)?
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    if cur < idx {
        return Ok(None);
    }
    let to = past_stream_fills(&*tx, meta, gen, idx - 1)?;
    if to >= cur {
        return Ok(None);
    }
    kv_set_tx(tx, &meta.local, &key, &to.to_string());
    Ok(Some(to))
}

/// Raise the persisted cut of the ended generation `gen` to `through`
/// (see [`deleg_void_cut_key`]).
pub(crate) fn bump_void_cut_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
    through: u64,
) -> Result<(), MetaError> {
    let key = deleg_void_cut_key(gen);
    let cur = kv_get_tx(tx, local, &key)?.and_then(|v| v.parse::<u64>().ok());
    if cur.is_none_or(|c| through > c) {
        kv_set_tx(tx, local, &key, &through.to_string());
    }
    Ok(())
}

/// A generation ended as an orphan (no cut in any record): the cut kept is what the log holds of the generation, as the
/// session voids it (`Replica::apply_segment`), so a restart, and a
/// delegate's install that waits for the end of its old generation
/// ([`Meta::deleg_gens_awaiting_end`]), find the end applied. Returns that
/// cut.
pub(crate) fn bump_void_cut_at_log_idx_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
) -> Result<u64, MetaError> {
    let log = kv_get_tx(tx, local, &deleg_log_idx_key(gen))?
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(0);
    bump_void_cut_tx(tx, local, gen, log)?;
    Ok(log)
}

/// [`Meta::deleg_gens_awaiting_end`] in the caller's write transaction
/// (it holds the writer lock, so no floor rises under it).
pub(crate) fn deleg_gens_awaiting_end_tx(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    live: &std::collections::BTreeSet<u64>,
) -> Result<Vec<u64>, MetaError> {
    let floors = meta.lock_origin_floors().clone();
    gens_awaiting_end(tx, meta, &floors, live)
}

/// `floors` as of `r`: every generation `r` holds a key of is in it.
fn gens_awaiting_end(
    r: &impl Readable,
    meta: &Meta,
    floors: &OriginFloors,
    live: &std::collections::BTreeSet<u64>,
) -> Result<Vec<u64>, MetaError> {
    debug_assert!(
        load_origin_floors(r, &meta.journal_origin).map_or(true, |on_disk| on_disk
            .keys()
            .all(|g| floors.contains_key(g))),
        "a generation has keys and no floor"
    );
    let acked = journal::acked_watermark(r, &meta.local)?;
    let mut out = Vec::new();
    // One seek per generation, from its floor: not a walk of the shipped
    // history's deleted keys, nor of every outstanding row.
    for (&gen, at) in floors {
        #[cfg(test)]
        probe::WALKS.with(|w| w.borrow_mut().push((gen, at.floor)));
        let lo = journal_origin_key(gen, at.floor, 0);
        let hi = journal_origin_key(gen, u64::MAX, u64::MAX);
        let mut held = false;
        for guard in r.range(&meta.journal_origin, lo..=hi) {
            let (_, _, first) = decode_journal_origin_key(&guard.key()?)?;
            if first > acked {
                held = true;
                break;
            }
        }
        if held
            && !live.contains(&gen)
            && kv_get_tx(r, &meta.local, &deleg_void_cut_key(gen))?.is_none()
        {
            out.push(gen);
        }
    }
    Ok(out)
}

/// Forget the persisted cut of `gen` set by a `DelegateNodeEnded { through }` that
/// this node journaled and is now stranded unshipped, so the log never
/// carries it (`spec::strand_local_tx`). The cut is removed only while it
/// is that record's: a cut that the log's own record raised is left alone.
pub(crate) fn retract_void_cut_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
    gen: u64,
    through: u64,
) -> Result<(), MetaError> {
    let key = deleg_void_cut_key(gen);
    if kv_get_tx(tx, local, &key)?.and_then(|v| v.parse::<u64>().ok()) == Some(through) {
        tx.remove(local, key.as_bytes().to_vec());
    }
    Ok(())
}

/// Plan 30 §M11: one transaction of a delegate's stream.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DelegateTx {
    pub idx: u64,
    pub rid: Option<Rid>,
    pub records: Vec<LogRecord>,
    pub deps: crate::session::Position,
}

/// Tests only (`test-util`): fail this thread's next `n` calls of
/// [`Meta::reclass_journal_tx`] with an I/O error, nothing written — a store
/// that cannot record the class a gate-off answer would claim.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_reclass_on_this_thread_for_tests(n: u32) {
    reclass_fault::LEFT.with(|c| c.set(n));
}

/// Tests only (`test-util`): a hook this thread runs once a
/// [`Meta::reclass_journal_tx`] has committed a change — where a slow store
/// write delays a gate-off answer past its lease (ADR-52).
#[cfg(any(test, feature = "test-util"))]
pub fn set_after_reclass_hook_for_tests(hook: Option<Box<dyn FnMut()>>) {
    reclass_fault::AFTER.with(|h| *h.borrow_mut() = hook);
}

#[cfg(any(test, feature = "test-util"))]
mod reclass_fault {
    type Hook = Box<dyn FnMut()>;

    thread_local! {
        pub(super) static AFTER: std::cell::RefCell<Option<Hook>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn fire_after() {
        let hook = AFTER.with(|h| h.borrow_mut().take());
        if let Some(mut hook) = hook {
            hook();
            AFTER.with(|h| *h.borrow_mut() = Some(hook));
        }
    }

    pub(super) static CHANGED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    thread_local! {
        pub(super) static LEFT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn take() -> bool {
        LEFT.with(|c| {
            let n = c.get();
            c.set(n.saturating_sub(1));
            n > 0
        })
    }
}

/// `journal_origin` against the walk of the whole journal it replaced:
/// on randomized journals (a delegate's own streams, a root's appends of
/// another's, this node's own rows, segments retiring stream rows, ships,
/// recall strands), every read by origin answers exactly what the walk
/// did.
#[cfg(test)]
mod origin_index_tests {
    use super::*;
    use crate::mutate::{execute, MutateOp};
    use crate::rid::Rid;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_types::clock::Now;
    use std::collections::HashSet;

    /// The walk `delegate_txs_from` did before `journal_origin`.
    fn txs_from_walk(meta: &Meta, gen: u64, from_idx: u64, max_rows: usize) -> Vec<DelegateTx> {
        let r = meta.db.read_tx();
        let mut pending = crate::store::remote::PendingView::new(&r, meta).unwrap();
        let mut out = Vec::new();
        let mut rows = 0usize;
        let mut txs: Vec<(u64, JournalTx)> = read_journal_txs(&r, meta)
            .unwrap()
            .into_iter()
            .filter(|(_, row)| row.gen == gen && row.idx >= from_idx)
            .collect();
        txs.sort_by_key(|(_, row)| row.idx);
        for (first, row) in txs {
            let records: Vec<LogRecord> = journal_records(&r, meta, first, row.last)
                .unwrap()
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            if pending.names_pending(&records).unwrap() {
                break;
            }
            rows += records.len();
            out.push(DelegateTx {
                idx: row.idx,
                rid: row.rid,
                records,
                deps: row.deps,
            });
            if rows >= max_rows {
                break;
            }
        }
        out.sort_by_key(|t| t.idx);
        out
    }

    /// The walk `journal_origins` did.
    fn origins_walk(meta: &Meta, seqs: &[u64]) -> Vec<(u64, u64)> {
        let r = meta.db.read_tx();
        let heads = read_journal_tx_heads(&r, meta).unwrap();
        seqs.iter()
            .map(|seq| {
                heads
                    .iter()
                    .find(|(first, h)| *first <= *seq && *seq <= h.last)
                    .map(|(_, h)| (h.gen, h.idx))
                    .unwrap_or((0, 0))
            })
            .collect()
    }

    /// The set `delegate_txs_pending` read.
    fn pending_walk(meta: &Meta) -> HashSet<(u64, u64)> {
        let r = meta.db.read_tx();
        read_journal_tx_heads(&r, meta)
            .unwrap()
            .into_iter()
            .filter(|(_, h)| h.gen != 0)
            .map(|(_, h)| (h.gen, h.idx))
            .collect()
    }

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n.max(1)
        }
    }

    fn mkdir(name: &str, ino: u64) -> LogRecord {
        LogRecord::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        }
    }

    fn create(parent: u64, name: String, ino: u64) -> MutateOp {
        MutateOp::Create {
            parent,
            name,
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        }
    }

    /// Checks every read; returns the outstanding rows of each origin.
    fn check(meta: &Meta, rng: &mut Rng, gens: &[u64], step: usize) -> HashSet<(u64, u64)> {
        let walk = pending_walk(meta);
        let top = walk.iter().map(|(_, i)| *i).max().unwrap_or(0) + 2;
        for &gen in gens {
            for from in [0, 1, rng.below(top), rng.below(top)] {
                for max in [1, 1 + rng.below(4) as usize, usize::MAX] {
                    assert_eq!(
                        meta.delegate_txs_from(gen, from, max).unwrap(),
                        txs_from_walk(meta, gen, from, max),
                        "step {step}: delegate_txs_from({gen}, {from}, {max})"
                    );
                }
            }
            for idx in 0..=top {
                assert_eq!(
                    meta.delegate_tx_pending(gen, idx).unwrap(),
                    if gen == 0 {
                        let r = meta.db.read_tx();
                        read_journal_tx_heads(&r, meta)
                            .unwrap()
                            .iter()
                            .any(|(_, h)| h.gen == 0 && h.idx == idx)
                    } else {
                        walk.contains(&(gen, idx))
                    },
                    "step {step}: delegate_tx_pending({gen}, {idx})"
                );
            }
        }
        let journal: Vec<u64> = meta
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        let tip = journal.last().copied().unwrap_or(0) + 3;
        let mut probes = vec![journal.clone()];
        if !journal.is_empty() {
            let a = rng.below(journal.len() as u64) as usize;
            let b = a + rng.below((journal.len() - a) as u64) as usize;
            probes.push(journal[a..=b].to_vec());
        }
        probes.push((0..8).map(|_| rng.below(tip)).collect());
        probes.push((0..tip).rev().collect());
        probes.push((0..tip).collect());
        let mut sparse: Vec<u64> = (0..6).map(|_| rng.below(tip)).collect();
        sparse.sort();
        probes.push(sparse);
        for seqs in probes {
            assert_eq!(
                meta.journal_origins(&seqs).unwrap(),
                origins_walk(meta, &seqs),
                "step {step}: journal_origins({seqs:?})"
            );
        }
        walk
    }

    fn run(seed: u64, steps: usize) {
        // (The walk under test reads the journal; its rows need no premise.)
        let _off = crate::AppendGuardScope::off();
        let meta = Meta::open_in_memory().unwrap();
        let tag = crate::locks::LockTag::NONE;
        let (d, d2, c, e, f) = (2 << 40, 5 << 40, 6 << 40, 3 << 40, 4 << 40);
        let mut seg = 1;
        meta.apply_segment(
            seg,
            1,
            &[
                mkdir("d", d | 1),
                mkdir("d2", d2 | 1),
                mkdir("c", c | 1),
                mkdir("e", e | 1),
                mkdir("f", f | 1),
            ],
            &TouchSet::default(),
        )
        .unwrap();
        let mut rng = Rng(seed | 1);
        let mut n = 100u64;
        let own_a = 7u64;
        let mut own_b = 9u64;
        let appended = 11u64;
        let mut appended_idx = 0u64;
        let mut gens = vec![0, own_a, own_b, appended, 99];
        let (mut seen, mut gone, mut last_held) = (HashSet::new(), HashSet::new(), HashSet::new());
        let mut oldest_a = 0;
        let rid = |seq: u64| Rid {
            node: 3,
            incarnation: 1,
            seq,
        };
        for step in 0..steps {
            n += 1;
            match rng.below(10) {
                0..=2 => {
                    meta.delegate_execute(
                        &create(d | 1, format!("a{n}"), d | n),
                        Some(rid(n)),
                        own_a,
                        Default::default(),
                        &tag,
                        Now::same(0),
                    )
                    .unwrap();
                }
                3 => {
                    meta.delegate_execute(
                        &create(d2 | 1, format!("b{n}"), d2 | n),
                        Some(rid(n)),
                        own_b,
                        Default::default(),
                        &tag,
                        Now::same(0),
                    )
                    .unwrap();
                }
                4 => {
                    // A root's append of another delegate's transaction,
                    // one to three records.
                    appended_idx += 1;
                    let mut records: Vec<LogRecord> = (0..1 + rng.below(3))
                        .map(|k| LogRecord::Create {
                            parent: c | 1,
                            name: format!("c{n}-{k}"),
                            ino: c | (n * 4 + k),
                            mode: 0o644,
                            uid: 0,
                            gid: 0,
                            time_ns: 5,
                        })
                        .collect();
                    let rid = (rng.below(2) == 0).then_some(Rid {
                        node: 4,
                        incarnation: 1,
                        seq: n,
                    });
                    // A delegate journals the completion of its rid.
                    if let Some(rid) = rid {
                        records.push(LogRecord::Completed { rid });
                    }
                    meta.apply_delegate_tx(
                        &records,
                        rid,
                        appended,
                        appended_idx,
                        crate::session::Position::ZERO,
                    )
                    .unwrap();
                }
                5 => {
                    execute(&meta, &create(e | 1, format!("e{n}"), e | n), Some(rid(n))).unwrap();
                }
                6 => {
                    // A segment brings the oldest few of the own stream back.
                    let back = txs_from_walk(&meta, own_a, 0, 1 + rng.below(4) as usize);
                    seg += 1;
                    let mut records = vec![LogRecord::Create {
                        parent: f | 1,
                        name: format!("f{n}"),
                        ino: f | n,
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                        time_ns: 5,
                    }];
                    let mut rows = vec![seg * 1000];
                    let mut origins = vec![(0, 0)];
                    for t in back {
                        for r in t.records {
                            if !matches!(r, LogRecord::Atime { .. }) {
                                rows.push(rows.last().unwrap() + 1);
                                origins.push((own_a, t.idx));
                            }
                            records.push(r);
                        }
                    }
                    let through = *rows.last().unwrap();
                    meta.apply_segment_rows(
                        seg,
                        1,
                        through,
                        &rows,
                        &origins,
                        &records,
                        &TouchSet::default(),
                    )
                    .unwrap();
                }
                7 => {
                    // A ship of the journal's head, whole transactions.
                    let batch = meta.take_journal(64).unwrap();
                    let want = 1 + rng.below(batch.len() as u64) as usize;
                    let k = meta.whole_tx_prefix(&batch, want).unwrap();
                    let seqs: Vec<u64> = batch[..k].iter().map(|(s, _)| *s).collect();
                    seg += 1;
                    meta.ack_journal_rows_at(&seqs, seg).unwrap();
                }
                8 if rng.below(4) == 0 => {
                    // A segment recalls the second generation: its rows
                    // strand, and a later one takes its place.
                    seg += 1;
                    meta.apply_segment_rows(
                        seg,
                        1,
                        seg * 1000,
                        &[seg * 1000],
                        &[(0, 0)],
                        &[LogRecord::DelegateNodeEnded {
                            node: 0,
                            gen: own_b,
                            through: meta.delegate_idx(own_b).unwrap_or(0),
                        }],
                        &TouchSet::default(),
                    )
                    .unwrap();
                    own_b += 2 + rng.below(3) * 2;
                    gens.push(own_b);
                }
                9 if rng.below(40) == 0 => {
                    // A deposition strands everything journaled.
                    meta.strand_below_epoch(1).unwrap();
                }
                _ => {}
            }
            for (gen, idx) in check(&meta, &mut rng, &gens, step) {
                seen.insert(gen);
                if gen == own_a {
                    oldest_a = oldest_a.max(idx);
                }
            }
            let now_held = pending_walk(&meta);
            gone.extend(last_held.difference(&now_held).map(|(g, _)| *g));
            last_held = now_held;
        }
        // Every kind of row was outstanding, and left, at some point.
        assert!(gens.len() > 5, "seed {seed}: no recall strand");
        for g in [own_a, appended] {
            assert!(
                seen.contains(&g) && gone.contains(&g),
                "seed {seed}: gen {g}"
            );
        }
        assert!(
            gone.iter().any(|g| ![own_a, appended].contains(g)),
            "seed {seed}: no strand"
        );
        assert!(oldest_a > 0);
    }

    #[test]
    fn reads_by_origin_match_the_walk_of_the_journal() {
        for seed in [1, 0x9e37_79b9, 42, 7_777, 31_337, 0xdead_beef] {
            run(seed, 160);
        }
    }
}

/// Plan 46 M1.2 step 4 (C3-1, c3-spec D2): the root's append of a delegate's
/// row journals the streamed records as they are.
#[cfg(test)]
mod verbatim_append_tests {
    use super::*;
    use crate::rid::Rid;
    use constellation_fs_core::types::ROOT_INO;

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 3,
            incarnation: 1,
            seq,
        }
    }

    fn create(name: &str, n: u64) -> LogRecord {
        LogRecord::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: (3 << 40) | n,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        }
    }

    /// W8 across a restart and into followers: the root refuses a rid,
    /// restarts, then appends the ex-holder's refusal of it and its run of
    /// it. The first code stands, the run is not appended, and a follower
    /// that applies the two rows at once or one by one holds that code.
    #[test]
    fn the_first_code_outlives_a_restart_and_reaches_followers() {
        use constellation_types::Code;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        {
            let meta = Meta::open(&db).unwrap();
            meta.set_holder_epoch(1);
            meta.journal_refusal(rid(1), Code::ReadOnly, None).unwrap();
            meta.sync().unwrap();
        }
        let meta = Meta::open(&db).unwrap();
        meta.set_holder_epoch(1);
        let run = [create("f", 1), LogRecord::Completed { rid: rid(1) }];
        assert!(meta
            .apply_delegate_tx(&run, Some(rid(1)), 9, 1, Default::default())
            .is_err());
        assert_eq!(meta.log_stream_idx(9).unwrap(), 0);
        assert!(crate::MetaStore::lookup(&meta, ROOT_INO, "f")
            .unwrap()
            .is_none());
        let refused = [LogRecord::Refused {
            rid: rid(1),
            code: Code::Canceled,
        }];
        assert!(meta
            .apply_delegate_tx(&refused, Some(rid(1)), 9, 1, Default::default())
            .unwrap());
        let rows: Vec<LogRecord> = journal(&meta).into_iter().flat_map(|(_, r)| r).collect();
        assert_eq!(rows.len(), 2);
        let at_once = Meta::open_in_memory().unwrap();
        at_once.apply_records(&rows).unwrap();
        let one_by_one = Meta::open_in_memory().unwrap();
        for r in &rows {
            one_by_one.apply_records(std::slice::from_ref(r)).unwrap();
        }
        for m in [&meta, &at_once, &one_by_one] {
            assert_eq!(m.refused_code(rid(1)).unwrap(), Some(Code::ReadOnly));
        }
    }

    /// Every journal row, in order, with its transaction's head.
    fn journal(meta: &Meta) -> Vec<(JournalTx, Vec<LogRecord>)> {
        let r = meta.db.read_tx();
        let mut heads = read_journal_txs(&r, meta).unwrap();
        heads.sort_by_key(|(first, _)| *first);
        heads
            .into_iter()
            .map(|(first, row)| {
                let recs = journal_records(&r, meta, first, row.last)
                    .unwrap()
                    .into_iter()
                    .map(|(_, rec)| rec)
                    .collect();
                (row, recs)
            })
            .collect()
    }

    /// The journal row (`JournalTx`) whose transaction holds `r`'s outcome.
    fn row_of(meta: &Meta, r: Rid) -> (usize, JournalTx, Vec<LogRecord>) {
        let found: Vec<_> = journal(meta)
            .into_iter()
            .enumerate()
            .filter(|(_, (_, recs))| recs.contains(&LogRecord::Completed { rid: r }))
            .collect();
        assert_eq!(found.len(), 1, "{r:?} must occur exactly once: {found:?}");
        let (at, (row, recs)) = found.into_iter().next().unwrap();
        (at, row, recs)
    }

    /// The journal seq of the row whose transaction holds `r`'s outcome.
    fn first_of(meta: &Meta, r: Rid) -> u64 {
        let rd = meta.db.read_tx();
        let rows: Vec<u64> = read_journal_txs(&rd, meta)
            .unwrap()
            .into_iter()
            .filter(|(first, row)| {
                journal_records(&rd, meta, *first, row.last)
                    .unwrap()
                    .iter()
                    .any(|(_, rec)| *rec == LogRecord::Completed { rid: r })
            })
            .map(|(first, _)| first)
            .collect();
        assert_eq!(rows.len(), 1, "{r:?}: {rows:?}");
        rows[0]
    }

    /// A committed own row of epoch 1: a create of `name` under
    /// `ROOT_GROUP` (answered once the group held it) or, with `class`, any
    /// other class.
    fn own_row(meta: &Meta, name: &str, seq: u64, class: RowCommit) {
        let _c = crate::store::journal::PendingClass::set(class);
        crate::mutate::execute(
            meta,
            &crate::mutate::MutateOp::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino: meta.allocate_ino(ROOT_INO).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(rid(seq)),
        )
        .unwrap();
    }

    /// An operator gives up the root's rows, and with them the grant that this node, the
    /// delegate, ran a change under. Its group had the change, so a program was told that it
    /// is saved, and this node still has it.
    #[test]
    fn an_abandon_that_takes_the_grant_runs_the_delegates_changes_again() {
        const GEN: u64 = (1 << 32) | 1;
        let meta = Meta::open_in_memory().unwrap();
        let grant = LogRecord::delegate_one(1, GEN, ROOT_INO, crate::record::SubtreeKind::Placed);
        meta.install_streamed_committed(1, 2, 1, 1, &[grant], true, (0, 0))
            .unwrap();
        let op = crate::mutate::MutateOp::Create {
            parent: ROOT_INO,
            name: "a".into(),
            ino: meta.allocate_ino(ROOT_INO).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        {
            let _c = crate::store::journal::PendingClass::set(RowCommit::DELEG_GROUP);
            meta.delegate_execute(
                &op,
                Some(rid(1)),
                GEN,
                Default::default(),
                &Default::default(),
                constellation_types::clock::Now::same(0),
            )
            .unwrap();
        }
        let gone = LogRecord::GroupAbandoned {
            epoch: 1,
            gen: 0,
            through_known: 0,
        };
        let applied = meta
            .apply_segment(1, 2, &[gone], &Default::default())
            .unwrap();
        assert_eq!(applied.stranded.deleg_dropped, 0);
        let queued = meta.pending_replays().unwrap();
        assert_eq!(queued.len(), 1, "{:?}", applied.stranded);
        assert_eq!(queued[0].rid, rid(1));
    }

    /// Two changes of a delegate, made while `X`, change 5 of another node's stream, was not in
    /// the log. The first rests on `rests_on` of that stream (0: on none). The log then gets
    /// `segments`. How many of them run again.
    fn run_again_after_a_lost_cause(rests_on: u64, segments: &[&[LogRecord]]) -> usize {
        const GEN: u64 = (1 << 32) | 1;
        const OTHER: u64 = (2 << 32) | 1;
        let meta = Meta::open_in_memory().unwrap();
        let grant = |node, gen, dir| {
            LogRecord::delegate_one(node, gen, dir, crate::record::SubtreeKind::Placed)
        };
        let grants = [grant(3, GEN, ROOT_INO), grant(4, OTHER, (4 << 40) | 1)];
        meta.apply_segment(1, 1, &grants, &Default::default())
            .unwrap();
        // (Its root has `X`, and lets it be read.)
        meta.session().note_stream(OTHER, 5);
        for i in 1..=2 {
            let op = crate::mutate::MutateOp::Create {
                parent: ROOT_INO,
                name: format!("r{i}"),
                ino: meta.allocate_ino(ROOT_INO).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            // (The second rests on the first, as all of one stream do.)
            let mut deps = crate::session::Position::ZERO;
            if i == 1 {
                deps = deps.with_streams_wire(&[(OTHER, rests_on)]);
            }
            let _c = crate::store::journal::PendingClass::set(RowCommit::DELEG_GROUP);
            let now = constellation_types::clock::Now::same(0);
            meta.delegate_execute(&op, Some(rid(i)), GEN, deps, &Default::default(), now)
                .unwrap();
        }
        for (seq, records) in (2..).zip(segments) {
            meta.apply_segment(seq, 1, records, &Default::default())
                .unwrap();
        }
        meta.pending_replays().unwrap().len()
    }

    /// The end of the delegate's stream is an ordinary one, below the first change whose cause
    /// is lost. A copy of its group may have answered that one, and those above it.
    #[test]
    fn changes_whose_cause_is_lost_run_again_at_an_ordinary_end() {
        let end = |node, gen, through| LogRecord::DelegateNodeEnded { node, gen, through };
        let ends = [end(4, (2 << 32) | 1, 4), end(3, (1 << 32) | 1, 0)];
        for segments in [&[&ends[..1], &ends[1..]][..], &[&ends[..]]] {
            assert_eq!(run_again_after_a_lost_cause(5, segments), 2);
            assert_eq!(
                run_again_after_a_lost_cause(4, segments),
                0,
                "nobody was told"
            );
        }
        // (The delegate had the first end from a root that lost it.)
        assert_eq!(run_again_after_a_lost_cause(5, &[&ends[1..]]), 2);
        assert_eq!(run_again_after_a_lost_cause(0, &[&ends[1..]]), 0);
    }

    /// A row that changes nothing for a program, such as a release, is no lost change: it is
    /// dropped, also if the end's cut covers it, and counted.
    #[test]
    fn a_release_row_within_the_cut_is_dropped() {
        const GEN: u64 = (1 << 32) | 1;
        let meta = Meta::open_in_memory().unwrap();
        let release = LogRecord::SubtreeReleased {
            node: 3,
            gen: GEN,
            dir: ROOT_INO,
            at: 0,
        };
        let op = crate::mutate::MutateOp::Records {
            records: vec![release],
        };
        {
            let _c = crate::store::journal::PendingClass::set(RowCommit::DELEG_GROUP);
            let now = constellation_types::clock::Now::same(0);
            let (deps, tag) = Default::default();
            meta.delegate_execute(&op, None, GEN, deps, &tag, now)
                .unwrap();
        }
        let end = LogRecord::DelegateNodeEnded {
            node: 3,
            gen: GEN,
            through: 1,
        };
        let applied = meta
            .apply_segment(1, 1, &[end], &Default::default())
            .unwrap();
        assert_eq!(applied.stranded.deleg_dropped, 1);
        assert!(meta.pending_replays().unwrap().is_empty());
    }

    /// The re-ship's `hold_ms` (the core's `reship_duration_ms_max`) reads the
    /// node's wait clock, not the host's: with the clock fixed, a writer that
    /// takes 20 ms of real time still holds 0 ms (fail-before: the host
    /// `Instant` reported >= 20, so a simulated run's fingerprint varied with
    /// machine load).
    #[test]
    fn reship_hold_ms_reads_the_wait_clock() {
        use crate::store::spec::TailArgs;
        let meta = Meta::open_in_memory().unwrap();
        meta.locks().set_clock(std::sync::Arc::new(|| {
            constellation_types::clock::Now::same(1_000)
        }));
        let tail = crate::BackupTx {
            first: 1,
            last: 1,
            records: vec![create("t", 9), LogRecord::Completed { rid: rid(9) }],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&tail)).unwrap();
        crate::store::spec::delay_next_reship_before_commit_on_this_thread_for_tests(20);
        let start = std::time::Instant::now();
        let report = meta
            .reship_at_takeover(
                None,
                Some(TailArgs {
                    epoch: 1,
                    through: 1,
                    config_version: 3,
                    class: None,
                }),
            )
            .unwrap();
        assert!(start.elapsed() >= std::time::Duration::from_millis(20));
        assert_eq!(report.hold_ms, 0, "{report:?}");
    }

    /// Review M1.2 S3 (plan 43 C3 item 3): the re-ship puts this node's own
    /// delegate rows back after the tail in its own transaction. A fault after
    /// the tail and the re-append, before the commit, leaves the journal, the
    /// replay queue, the tail and the counters as they were before the call;
    /// the retry then puts the rows back, verbatim under their origin, and
    /// queues nothing.
    #[test]
    fn reship_reappends_own_rows_in_its_own_transaction() {
        use crate::store::spec::{StrandArgs, TailArgs};
        const GEN: u64 = 7;
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_segment(
            1,
            1,
            &[
                LogRecord::Mkdir {
                    parent: ROOT_INO,
                    name: "d".into(),
                    ino: dir,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::delegate_one(3, GEN, dir, crate::SubtreeKind::Placed),
            ],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        for n in 1..=2 {
            let op = crate::mutate::MutateOp::Create {
                parent: dir,
                name: format!("r{n}"),
                ino: meta.allocate_ino(dir).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            let (_, idx) = meta
                .delegate_execute(
                    &op,
                    Some(rid(n)),
                    GEN,
                    Default::default(),
                    &Default::default(),
                    constellation_types::clock::Now::same(0),
                )
                .unwrap();
            assert_eq!(idx, n);
        }
        let tail_rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 9,
        };
        let tail = crate::BackupTx {
            first: 1,
            last: 2,
            records: vec![create("t", 9), LogRecord::Completed { rid: tail_rid }],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&tail)).unwrap();
        let own_before: Vec<crate::BackupTx> = meta
            .journal_txs_from(0, usize::MAX)
            .unwrap()
            .into_iter()
            .filter(|t| t.origin.0 == GEN)
            .collect();
        assert_eq!(own_before.len(), 2);
        let state = |meta: &Meta| {
            (
                meta.journal_txs_from(0, usize::MAX).unwrap(),
                meta.pending_replays().unwrap().len(),
                meta.backup_tail(1).unwrap().len(),
                meta.log_stream_idx(GEN).unwrap(),
                meta.delegate_idx(GEN).unwrap(),
                meta.deleg_ended_at_gate(GEN).unwrap(),
            )
        };
        let before = state(&meta);
        let (carried, proof) = (Default::default(), Default::default());
        let reship = |meta: &Meta| {
            meta.reship_at_takeover(
                Some(StrandArgs {
                    epoch: 2,
                    own_gens: &[GEN],
                    abandoned: None,
                    carried: &carried,
                    proof: &proof,
                    marker: &[],
                    own_lost_from: &Default::default(),
                    reappend_version: 1,
                }),
                Some(TailArgs {
                    epoch: 1,
                    through: 2,
                    config_version: 3,
                    class: None,
                }),
            )
        };
        crate::store::spec::fail_next_reship_before_commit_on_this_thread_for_tests();
        assert!(reship(&meta).is_err(), "the injected fault fails the call");
        assert_eq!(state(&meta), before, "nothing of the call is visible");
        let report = reship(&meta).unwrap();
        assert_eq!(report.own_reappended, 2, "{report:?}");
        assert!(report.own_halted_gens.is_empty(), "{report:?}");
        let journal = meta.journal_txs_from(0, usize::MAX).unwrap();
        let at_tail = journal
            .iter()
            .position(|t| t.records.ends_with(&tail.records))
            .expect("the tail is in the journal");
        let own: Vec<(usize, &crate::BackupTx)> = journal
            .iter()
            .enumerate()
            .filter(|(_, t)| t.origin.0 == GEN)
            .collect();
        assert_eq!(
            own.iter().map(|(_, t)| t.origin).collect::<Vec<_>>(),
            vec![(GEN, 1), (GEN, 2)]
        );
        assert!(own.iter().all(|(i, _)| *i > at_tail), "{journal:?}");
        assert_eq!(
            own.iter()
                .map(|(_, t)| t.records.clone())
                .collect::<Vec<_>>(),
            own_before
                .iter()
                .map(|t| t.records.clone())
                .collect::<Vec<_>>(),
            "verbatim"
        );
        assert!(meta.pending_replays().unwrap().is_empty());
        assert_eq!(meta.log_stream_idx(GEN).unwrap(), 2);
        assert_eq!(meta.delegate_idx(GEN).unwrap(), 2);
    }

    /// ADR-60 / stickyfix review S1: a claim's release row that the log does
    /// not carry yet is an own row of the next takeover gate. The strand
    /// puts it back verbatim, like the rows below it (it has no rid, and
    /// nothing replays it), instead of halting the re-append and leaving
    /// every row after it to the replay by rid.
    #[test]
    fn a_second_gate_reappends_an_unshipped_release_row() {
        use crate::store::spec::{StrandArgs, TailArgs};
        const GEN: u64 = 7;
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_segment(
            1,
            1,
            &[
                LogRecord::Mkdir {
                    parent: ROOT_INO,
                    name: "d".into(),
                    ino: dir,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::delegate_one(3, GEN, dir, crate::SubtreeKind::Placed),
            ],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        for n in 1..=2 {
            let op = crate::mutate::MutateOp::Create {
                parent: dir,
                name: format!("r{n}"),
                ino: meta.allocate_ino(dir).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            meta.delegate_execute(
                &op,
                Some(rid(n)),
                GEN,
                Default::default(),
                &Default::default(),
                constellation_types::clock::Now::same(0),
            )
            .unwrap();
        }
        let tail = crate::BackupTx {
            first: 1,
            last: 2,
            records: vec![
                create("t", 9),
                LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq: 9,
                    },
                },
            ],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&tail)).unwrap();
        let (carried, proof) = (Default::default(), Default::default());
        let reship = |meta: &Meta, epoch: u64, tail: Option<TailArgs>| {
            meta.reship_at_takeover(
                Some(StrandArgs {
                    epoch,
                    own_gens: &[GEN],
                    abandoned: None,
                    carried: &carried,
                    proof: &proof,
                    marker: &[],
                    own_lost_from: &Default::default(),
                    reappend_version: 1,
                }),
                tail,
            )
            .unwrap()
        };
        let first = reship(
            &meta,
            2,
            Some(TailArgs {
                epoch: 1,
                through: 2,
                config_version: 3,
                class: None,
            }),
        );
        assert_eq!(first.own_reappended, 2, "{first:?}");
        // The claim's release row through the gate, unshipped.
        let released = meta
            .delegate_release(
                &[LogRecord::StreamReleased {
                    node: 1,
                    gen: GEN,
                    through: 2,
                }],
                GEN,
                Default::default(),
            )
            .unwrap();
        assert_eq!(released, 3);
        // The claimant dies before the log carries it: the next gate.
        let tail2 = crate::BackupTx {
            first: 1,
            last: 1,
            records: vec![
                create("t2", 10),
                LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq: 10,
                    },
                },
            ],
            origin: (0, 0),
        };
        meta.backup_append(2, std::slice::from_ref(&tail2)).unwrap();
        let second = reship(
            &meta,
            3,
            Some(TailArgs {
                epoch: 2,
                through: 1,
                config_version: 3,
                class: None,
            }),
        );
        assert!(second.own_halted_gens.is_empty(), "{second:?}");
        assert_eq!(second.own_reappended, 3, "{second:?}");
        assert_eq!(meta.log_stream_idx(GEN).unwrap(), 3);
        assert!(meta.pending_replays().unwrap().is_empty());
    }

    /// ADR-64: a holder's cut row that the log does not carry yet is an own
    /// row of this node's stranding gate, like a claim's release row: it has
    /// no rid and nothing replays it, so the strand puts it back verbatim
    /// behind the rows below it. Fails when only the release rows are let
    /// through: the re-append halts at the cut, marks the generation
    /// replayed (a claim then releases it rowless), and leaves the cut to
    /// the replay by rid, which has nothing to replay.
    #[test]
    fn a_cut_row_goes_back_verbatim_at_a_stranding_gate() {
        use crate::store::spec::{StrandArgs, TailArgs};
        const GEN: u64 = 7;
        let meta = Meta::open_in_memory().unwrap();
        let dir = meta.allocate_ino(ROOT_INO).unwrap();
        meta.apply_segment(
            1,
            1,
            &[
                LogRecord::Mkdir {
                    parent: ROOT_INO,
                    name: "d".into(),
                    ino: dir,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                },
                LogRecord::delegate_one(3, GEN, dir, crate::SubtreeKind::Placed),
            ],
            &crate::replay::TouchSet::default(),
        )
        .unwrap();
        for n in 1..=2 {
            let op = crate::mutate::MutateOp::Create {
                parent: dir,
                name: format!("r{n}"),
                ino: meta.allocate_ino(dir).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            meta.delegate_execute(
                &op,
                Some(rid(n)),
                GEN,
                Default::default(),
                &Default::default(),
                constellation_types::clock::Now::same(0),
            )
            .unwrap();
        }
        // The holder stops in `dir` after row 2: its cut is row 3, unshipped.
        let cut = meta
            .delegate_cut(3, GEN, &[dir], 2, Default::default())
            .unwrap();
        assert_eq!(cut, 3);
        let tail = crate::BackupTx {
            first: 1,
            last: 2,
            records: vec![
                create("t", 9),
                LogRecord::Completed {
                    rid: Rid {
                        node: 1,
                        incarnation: 1,
                        seq: 9,
                    },
                },
            ],
            origin: (0, 0),
        };
        meta.backup_append(1, std::slice::from_ref(&tail)).unwrap();
        let own_before: Vec<crate::BackupTx> = meta
            .journal_txs_from(0, usize::MAX)
            .unwrap()
            .into_iter()
            .filter(|t| t.origin.0 == GEN)
            .collect();
        assert_eq!(own_before.len(), 3);
        let (carried, proof) = (Default::default(), Default::default());
        let report = meta
            .reship_at_takeover(
                Some(StrandArgs {
                    epoch: 2,
                    own_gens: &[GEN],
                    abandoned: None,
                    carried: &carried,
                    proof: &proof,
                    marker: &[],
                    own_lost_from: &Default::default(),
                    reappend_version: 1,
                }),
                Some(TailArgs {
                    epoch: 1,
                    through: 2,
                    config_version: 3,
                    class: None,
                }),
            )
            .unwrap();
        assert!(report.own_halted_gens.is_empty(), "{report:?}");
        assert_eq!(report.own_reappended, 3, "{report:?}");
        let own: Vec<crate::BackupTx> = meta
            .journal_txs_from(0, usize::MAX)
            .unwrap()
            .into_iter()
            .filter(|t| t.origin.0 == GEN)
            .collect();
        assert_eq!(
            own.iter().map(|t| t.records.clone()).collect::<Vec<_>>(),
            own_before
                .iter()
                .map(|t| t.records.clone())
                .collect::<Vec<_>>(),
            "verbatim"
        );
        assert!(matches!(
            own.last().unwrap().records.as_slice(),
            [LogRecord::ReleaseCut {
                gen: GEN,
                at: 2,
                ..
            }]
        ));
        assert!(meta.pending_replays().unwrap().is_empty());
        assert_eq!(meta.log_stream_idx(GEN).unwrap(), 3);
        assert_eq!(meta.delegate_idx(GEN).unwrap(), 3);
    }

    /// The self-seal of epoch 1 and the self-reclaim at epoch 2: the
    /// journal becomes the member copy and the tail the claim carries, with
    /// `through` as the sealed hold's contiguous prefix.
    fn seal_and_reclaim(
        meta: &Meta,
        through: impl FnOnce(&[crate::BackupTx]) -> u64,
    ) -> crate::ReshipReport {
        seal_and_reclaim_as(meta, through, None, |_| {})
    }

    /// [`seal_and_reclaim`] with the class the tail's rows are re-journaled
    /// under (`TailArgs.class`, the successor's configuration).
    fn seal_and_reclaim_as(
        meta: &Meta,
        through: impl FnOnce(&[crate::BackupTx]) -> u64,
        class: Option<RowCommit>,
        before_gate: impl FnOnce(&Meta),
    ) -> crate::ReshipReport {
        let rows = meta.journal_member_rows_from(1).unwrap();
        meta.member_copy_put_rows(1, 2, &rows).unwrap();
        let txs: Vec<crate::BackupTx> = rows.into_iter().map(|m| m.tx).collect();
        meta.backup_append(1, &txs).unwrap();
        before_gate(meta);
        let through = through(&txs);
        let carried = Default::default();
        let proof = Default::default();
        meta.set_holder_epoch(2);
        meta.reship_at_takeover(
            Some(crate::store::spec::StrandArgs {
                epoch: 2,
                own_gens: &[],
                abandoned: None,
                carried: &carried,
                proof: &proof,
                marker: &[],
                own_lost_from: &Default::default(),
                reappend_version: class.and_then(RowCommit::config_version).unwrap_or(0),
            }),
            Some(crate::store::spec::TailArgs {
                epoch: 1,
                through,
                config_version: 3,
                class,
            }),
        )
        .unwrap()
    }

    /// `[Create, Atime, Completed]`, an atime-only transaction, a
    /// transaction whose `Refused` precedes its `Completed`, and one that
    /// ends in an `InboxAck`: the root's journal carries each as streamed.
    /// (Before: the `Atime` was dropped, the atime-only transaction
    /// journaled nothing, the `Refused` moved behind the rows.)
    #[test]
    fn an_appended_row_is_journaled_verbatim() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        let atime = LogRecord::Atime {
            ino: (3 << 40) | 1,
            atime_ns: 7,
            time_ns: 7,
        };
        let txs: Vec<(Option<Rid>, Vec<LogRecord>)> = vec![
            (
                Some(rid(1)),
                vec![
                    create("a", 1),
                    atime.clone(),
                    LogRecord::Completed { rid: rid(1) },
                ],
            ),
            (
                Some(rid(2)),
                vec![atime.clone(), LogRecord::Completed { rid: rid(2) }],
            ),
            (
                Some(rid(3)),
                vec![
                    create("b", 2),
                    LogRecord::Refused {
                        rid: rid(4),
                        code: constellation_types::Code::NotFound,
                    },
                    LogRecord::Completed { rid: rid(3) },
                ],
            ),
            (
                Some(rid(5)),
                vec![
                    create("c", 3),
                    LogRecord::Completed { rid: rid(5) },
                    LogRecord::InboxAck {
                        epoch: 1,
                        node: 3,
                        n: 1,
                        i: 0,
                    },
                ],
            ),
        ];
        for (k, (r, records)) in txs.iter().enumerate() {
            assert!(meta
                .apply_delegate_tx(records, *r, gen, k as u64 + 1, Default::default())
                .unwrap());
        }
        let got = journal(&meta);
        assert_eq!(got.len(), txs.len());
        for (k, ((row, recs), (_, want))) in got.iter().zip(&txs).enumerate() {
            assert_eq!((row.gen, row.idx), (gen, k as u64 + 1));
            assert_eq!(recs, want, "transaction {}", k + 1);
        }
        assert_eq!(meta.take_deleg_append_skipped(), 0);
        // The streams read back the same (what a re-stream carries).
        let back = meta.delegate_txs_from(gen, 1, usize::MAX).unwrap();
        assert_eq!(
            back.iter().map(|t| t.records.clone()).collect::<Vec<_>>(),
            txs.iter().map(|(_, r)| r.clone()).collect::<Vec<_>>()
        );
        // And a record the apply could not take is counted, not dropped.
        let orphan = LogRecord::Create {
            parent: (9 << 40) | 99,
            name: "x".into(),
            ino: (3 << 40) | 50,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        let records = vec![orphan, LogRecord::Completed { rid: rid(6) }];
        meta.apply_delegate_tx(&records, Some(rid(6)), gen, 5, Default::default())
            .unwrap();
        assert_eq!(journal(&meta).last().unwrap().1, records);
        assert_eq!(meta.take_deleg_append_skipped(), 1);
    }

    /// The journal row of an appended transaction names its rid and no op:
    /// nothing may replay it as `MutateOp::Records`.
    #[test]
    fn an_appended_row_journals_no_replay_op() {
        let meta = Meta::open_in_memory().unwrap();
        let records = vec![create("a", 1), LogRecord::Completed { rid: rid(1) }];
        assert!(meta
            .apply_delegate_tx(&records, Some(rid(1)), 9, 1, Default::default())
            .unwrap());
        let rows = journal(&meta);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0.rid, Some(rid(1)));
        assert!(rows[0].0.op.is_none(), "{:?}", rows[0].0.op);
    }

    /// A row with a rid whose records carry no `Completed`/`Refused` for it
    /// is counted (and trips a debug assertion), and so is one that could run
    /// again and completes no rid at all; a normal row is not.
    #[test]
    fn an_appended_row_with_a_rid_and_no_completion_is_counted() {
        let meta = Meta::open_in_memory().unwrap();
        let ok = vec![create("a", 1), LogRecord::Completed { rid: rid(1) }];
        meta.apply_delegate_tx(&ok, Some(rid(1)), 9, 1, Default::default())
            .unwrap();
        let refused = vec![LogRecord::Refused {
            rid: rid(2),
            code: constellation_types::Code::NotFound,
        }];
        meta.apply_delegate_tx(&refused, Some(rid(2)), 9, 2, Default::default())
            .unwrap();
        let ridless = vec![create("c", 3)];
        meta.apply_delegate_tx(&ridless, None, 9, 3, Default::default())
            .unwrap();
        assert_eq!(meta.take_deleg_append_uncompleted(), 1);
        let own = vec![create("d", 4), LogRecord::Completed { rid: rid(4) }];
        meta.apply_delegate_tx(&own, None, 9, 4, Default::default())
            .unwrap();
        assert_eq!(meta.take_deleg_append_uncompleted(), 0);
        // A fresh store: the debug assertion unwinds out of the call, the
        // counter is already bumped.
        let meta = Meta::open_in_memory().unwrap();
        let bad = vec![create("b", 2)];
        let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = meta.apply_delegate_tx(&bad, Some(rid(3)), 9, 1, Default::default());
        }));
        assert_eq!(r.is_err(), cfg!(debug_assertions));
        assert_eq!(meta.take_deleg_append_uncompleted(), 1);
    }

    /// Plan 46 M1.3 step 9 (ADR-55), test 15: a `Refused` row of a stream
    /// whose rid is completed in this journal already (the root is the holder
    /// of its own stream and the rid ran; or the holder's refusal came after
    /// an earlier execution) is skipped, not lost: the log's index of the
    /// stream still advances (fail-before: the `Refused` branch returned
    /// before noting it, and the stream's cursor stalled at the row).
    #[test]
    fn a_self_appended_refusal_advances_the_log_index() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        crate::mutate::execute(
            &meta,
            &crate::mutate::MutateOp::Create {
                parent: ROOT_INO,
                name: "a".into(),
                ino: meta.allocate_ino(ROOT_INO).unwrap(),
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(rid(1)),
        )
        .unwrap();
        assert_eq!(meta.log_stream_idx(gen).unwrap(), 0);
        let refusal = vec![LogRecord::Refused {
            rid: rid(1),
            code: constellation_types::Code::NotFound,
        }];
        // The stream's row is skipped (the rid is completed here): its index
        // is appended all the same.
        assert!(!meta
            .apply_delegate_tx(&refusal, None, gen, 1, Default::default())
            .unwrap());
        assert_eq!(
            meta.log_stream_idx(gen).unwrap(),
            1,
            "a skipped refusal left the log's index behind"
        );
        assert_eq!(journal(&meta).len(), 1, "the row was journaled twice");
    }

    /// A rid refused here already (plan 46 W8: the root's drain refused it,
    /// then the ex-holder's stream brings its own refusal): the stream's row
    /// is journaled, so the log carries its index, under the first code.
    /// Fail-before: it carried the stream's code, whose apply replaced the
    /// first on every replica.
    #[test]
    fn a_refusal_appended_twice_keeps_the_first_code() {
        use constellation_types::Code;
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        meta.journal_refusal(rid(1), Code::ReadOnly, None).unwrap();
        let second = vec![LogRecord::Refused {
            rid: rid(1),
            code: Code::Canceled,
        }];
        assert!(meta
            .apply_delegate_tx(&second, Some(rid(1)), 9, 1, Default::default())
            .unwrap());
        assert_eq!(meta.refused_code(rid(1)).unwrap(), Some(Code::ReadOnly));
        assert_eq!(meta.log_stream_idx(9).unwrap(), 1);
        let rows = journal(&meta);
        assert_eq!((rows.len(), rows[1].0.gen, rows[1].0.idx), (2, 9, 1));
        assert_eq!(
            rows[1].1,
            [LogRecord::Refused {
                rid: rid(1),
                code: Code::ReadOnly
            }]
        );
    }

    /// B5 (`long-delegated-late-answers` seed 876): a root that sealed its own
    /// epoch for a claimant and then won the lease itself re-ships its own
    /// sealed tail in the tenure's order. Its committed own row (`a`, answered
    /// once the group held it) precedes its later append of a delegate's row
    /// (`b`): the log carries `a` first. Fail-before: the gate stranded `a` to
    /// the member copy, left `b` in place, and re-journaled `a` behind `b`
    /// with a `TailOf`.
    #[test]
    fn a_self_reclaimed_tail_keeps_the_tenures_order() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&b, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        let class_b = row_of(&meta, rid(16)).1.class;
        assert!(
            matches!(class_b, RowCommit::Singleton { .. }),
            "{class_b:?}"
        );
        let first_b = {
            let r = meta.db.read_tx();
            read_journal_txs(&r, &meta)
                .unwrap()
                .into_iter()
                .find(|(_, row)| row.gen == gen)
                .unwrap()
                .0
        };
        let report = seal_and_reclaim(&meta, |txs| txs.iter().map(|t| t.last).max().unwrap());
        // A moved row keeps the class it was appended with (never the
        // tail's `Group`: the root's group did not commit it).
        let (_, row_b, _) = row_of(&meta, rid(16));
        assert_eq!(row_b.class, class_b);
        assert_eq!((row_b.gen, row_b.idx), (gen, 1));
        // b's re-journaled row names the journal row it was (`TailOf`) and
        // keeps its delegation origin.
        let (_, _, recs_b) = row_of(&meta, rid(16));
        assert!(
            matches!(recs_b.first(), Some(LogRecord::TailOf { epoch: 1, jseq, .. }) if *jseq == first_b)
        );
        let (at_a, ..) = row_of(&meta, rid(14));
        let (at_b, ..) = row_of(&meta, rid(16));
        assert!(
            at_a < at_b,
            "the tenure's committed row ships behind its later row: {:?}",
            journal(&meta)
        );
        assert_eq!(report.tail_own_gated_beyond_gap, 0);
    }

    /// S1: as above with `through` at the committed row `a` alone, so the
    /// append `b` lies past it. Fail-before: `b` stayed in place and shipped
    /// ahead of `a`, which the gate re-journaled behind it with a `TailOf`.
    #[test]
    fn a_self_reclaimed_tail_keeps_the_tenures_order_past_through() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&b, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        let class_b = row_of(&meta, rid(16)).1.class;
        assert!(
            matches!(class_b, RowCommit::Singleton { .. }),
            "{class_b:?}"
        );
        // A read hold on b's epoch-1 copy row (what a strand that copied it
        // would have set): the gate re-applies b's identity, so it must go.
        let first_b = first_of(&meta, rid(16));
        let report = seal_and_reclaim_as(
            &meta,
            |txs| txs.iter().map(|t| t.last).min().unwrap(),
            None,
            |m| {
                let mut tx = m.db.write_tx();
                m.hold_row_tx(
                    &mut tx,
                    crate::store::member::member_epoch(1),
                    first_b,
                    crate::KeySet::from_records(&b),
                    None,
                )
                .unwrap();
                tx.commit().unwrap();
                assert_eq!(m.read_holds().len(), 1);
            },
        );
        // A moved row keeps the class it was appended with (never the
        // tail's `Group`: the root's group did not commit it).
        let (_, row_b, _) = row_of(&meta, rid(16));
        assert_eq!(row_b.class, class_b);
        assert_eq!((row_b.gen, row_b.idx), (gen, 1));
        let (at_a, ..) = row_of(&meta, rid(14));
        let (at_b, ..) = row_of(&meta, rid(16));
        assert!(
            at_a < at_b,
            "the tenure's committed row ships behind its later row: {:?}",
            journal(&meta)
        );
        assert_eq!(report.tail_own_gated_beyond_gap, 0);
        assert_eq!(report.tail_beyond_gap, 0);
        assert_eq!(report.tail_applied, 2);
        // Quiescence: the hold on b's epoch-1 copy row went with the re-ship
        // (b's identity is one the gate re-applied, past `through` too).
        assert!(
            meta.read_holds().is_empty(),
            "a hold outlived the gate: {:?}",
            meta.read_holds()
        );
        // Exactly once: the delegate's re-stream of b dedups against the
        // re-journaled row.
        assert!(!meta
            .apply_delegate_tx(&b, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        row_of(&meta, rid(16));
    }

    /// S1 (same stream): b1 (`idx` 1, at or below `through`) and b2 (`idx` 2,
    /// past it) follow a committed own row. Both move behind it, in order:
    /// the log never carries a stream out of `idx` order.
    #[test]
    fn a_self_reclaimed_tail_keeps_a_streams_order_across_through() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let b1 = vec![create("b1", 2), LogRecord::Completed { rid: rid(16) }];
        let b2 = vec![create("b2", 3), LogRecord::Completed { rid: rid(17) }];
        assert!(meta
            .apply_delegate_tx(&b1, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        assert!(meta
            .apply_delegate_tx(&b2, Some(rid(17)), gen, 2, Default::default())
            .unwrap());
        let report = seal_and_reclaim(&meta, |txs| txs[1].last);
        assert_eq!(report.tail_beyond_gap, 0);
        assert_eq!(report.tail_applied, 3);
        let (at_a, ..) = row_of(&meta, rid(14));
        let (at_1, r1, _) = row_of(&meta, rid(16));
        let (at_2, r2, _) = row_of(&meta, rid(17));
        assert!(
            at_a < at_1 && at_1 < at_2,
            "a stream out of order: {:?}",
            journal(&meta)
        );
        assert_eq!((r1.gen, r1.idx), (gen, 1));
        assert_eq!((r2.gen, r2.idx), (gen, 2));
        assert_eq!(meta.log_stream_idx(gen).unwrap(), 2);
    }

    /// S1 (class): with the class a successor passes (`TailArgs.class`), a
    /// moved append keeps its own `Singleton`, and the committed rows around
    /// it (one after it too) take the tail's class: the nested guard restores
    /// it.
    #[test]
    fn a_moved_append_keeps_its_class_and_the_rows_after_it_the_tails() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&b, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        own_row(&meta, "c", 15, RowCommit::ROOT_GROUP);
        let class_b = row_of(&meta, rid(16)).1.class;
        let tail_class = RowCommit::group(3, GroupOn::Root);
        let report = seal_and_reclaim_as(
            &meta,
            |txs| txs.iter().map(|t| t.last).max().unwrap(),
            Some(tail_class),
            |_| {},
        );
        assert_eq!(report.tail_applied, 3);
        let (at_a, row_a, _) = row_of(&meta, rid(14));
        let (at_b, row_b, _) = row_of(&meta, rid(16));
        let (at_c, row_c, _) = row_of(&meta, rid(15));
        assert!(at_a < at_b && at_b < at_c, "{:?}", journal(&meta));
        assert_eq!(row_b.class, class_b);
        assert_eq!(row_a.class, tail_class);
        assert_eq!(row_c.class, tail_class);
    }

    /// Without a tail nothing is journaled again, so an own append stays where it is,
    /// under the name its copies have.
    #[test]
    fn without_a_tail_an_append_stays() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&b, Some(rid(16)), 9, 1, Default::default())
            .unwrap());
        assert!(row_of(&meta, rid(16)).1.spec_seq.is_some(), "it could move");
        let before = first_of(&meta, rid(16));
        meta.set_holder_epoch(2);
        let strand = crate::store::spec::StrandArgs {
            epoch: 2,
            own_gens: &[],
            abandoned: None,
            carried: &Default::default(),
            proof: &Default::default(),
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        };
        let report = meta.reship_at_takeover(Some(strand), None).unwrap();
        assert_eq!(
            (report.own_moved, report.own_returned),
            (0, 0),
            "{report:?}"
        );
        assert_eq!(first_of(&meta, rid(16)), before);
        assert_eq!(row_of(&meta, rid(16)).1.epoch, 1);
    }

    /// A release has no rid: a member knows by its identity alone that the log has what
    /// it holds a copy of. So the append of one is journaled again under that name, also
    /// when it is ahead of all that the gate journals. (`root-takes-its-lease-back`,
    /// seed 29: it kept its place and shipped without the name, and the members kept
    /// their copies for good.) Until a segment brings it, a claimant gets the copy.
    #[test]
    fn a_release_at_the_head_of_the_journal_ships_under_its_name() {
        let release = LogRecord::StreamReleased {
            node: 3,
            gen: 9,
            through: 0,
        };
        let times = |rows: &[LogRecord]| rows.iter().filter(|r| **r == release).count();
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let row = std::slice::from_ref(&release);
        assert!(meta
            .apply_delegate_tx(row, None, 9, 1, Default::default())
            .unwrap());
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let sealed = meta.journal_txs_from(1, usize::MAX).unwrap();
        let through = sealed.iter().map(|t| t.last).max().unwrap();

        // Two members: one applies the segment, one claims before it is there.
        let members = [(); 2].map(|()| {
            let member = Meta::open_in_memory().unwrap();
            for t in &sealed {
                member
                    .install_streamed_committed(1, 1, t.first, t.last, &t.records, true, t.origin)
                    .unwrap();
            }
            member.member_copy_put(1, 1, &sealed).unwrap();
            member
        });
        let copies = |member: &Meta| {
            let copies = member.member_copy_rows(1).unwrap();
            let rows = copies.map_or_else(Vec::new, |(_, rows)| rows);
            let whole = rows.into_iter().filter(|c| !c.tx.records.is_empty());
            whole.map(|c| c.tx).collect::<Vec<_>>()
        };
        let held = |member: &Meta| {
            let streamed = member.kept_streamed(1, 1).unwrap();
            (streamed.len(), copies(member).len())
        };
        seal_and_reclaim(&meta, |_| through);
        let marker = [LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through,
        }];
        for member in &members {
            assert_eq!(held(member), (2, 2), "setup");
            member
                .apply_segment_rows(1, 2, 0, &[], &[], &marker, &Default::default())
                .unwrap();
            assert_eq!(held(member), (2, 2), "announced is not carried");
        }
        let [member, claimant] = members;

        let (mut rows, mut origins, mut records) = (Vec::new(), Vec::new(), Vec::new());
        let shipped = meta.journal_txs_from(1, usize::MAX).unwrap();
        for t in shipped.into_iter().filter(|t| !t.records.is_empty()) {
            rows.extend(t.first..=t.last);
            origins.extend(t.records.iter().map(|_| t.origin));
            records.extend(t.records);
        }
        assert_eq!(times(&records), 1, "journaled once: {records:?}");
        let last = *rows.last().unwrap();
        member
            .apply_segment_rows(2, 2, last, &rows, &origins, &records, &Default::default())
            .unwrap();
        assert_eq!(held(&member), (0, 0), "the log has both: {records:?}");

        claimant.backup_append(1, &copies(&claimant)).unwrap();
        claimant.set_holder_epoch(3);
        let (carried, proof) = Default::default();
        let strand = crate::store::spec::StrandArgs {
            epoch: 3,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        };
        let tail = crate::store::spec::TailArgs {
            epoch: 1,
            through,
            config_version: 1,
            class: None,
        };
        claimant
            .reship_at_takeover(Some(strand), Some(tail))
            .unwrap();
        let claimed = claimant.journal_txs_from(0, usize::MAX).unwrap();
        let claimed: Vec<_> = claimed.into_iter().flat_map(|t| t.records).collect();
        assert_eq!(times(&claimed), 1, "carried by the claim: {claimed:?}");
    }

    /// Rows without a rid between others, of one stream: each is in the journal once and
    /// where it was, whether the gate has a row of its own to journal among them or not.
    #[test]
    fn releases_between_other_appends_keep_the_order() {
        for with_own_row in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            for idx in 1..=7 {
                let rid = (idx % 2 == 1).then(|| rid(20 + idx));
                let row = match rid {
                    Some(rid) => vec![
                        create(&format!("f{idx}"), 20 + idx),
                        LogRecord::Completed { rid },
                    ],
                    None => vec![LogRecord::StreamReleased {
                        node: 3,
                        gen: 9,
                        through: idx - 1,
                    }],
                };
                assert!(meta
                    .apply_delegate_tx(&row, rid, 9, idx, Default::default())
                    .unwrap());
                if with_own_row && idx == 4 {
                    own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
                }
            }
            let rows = || -> Vec<LogRecord> {
                let txs = meta.journal_txs_from(0, usize::MAX).unwrap();
                let rows = txs.into_iter().flat_map(|t| t.records);
                rows.filter(|r| !matches!(r, LogRecord::TailOf { .. }))
                    .collect()
            };
            let before = rows();
            let report = seal_and_reclaim(&meta, |txs| txs.iter().map(|t| t.last).max().unwrap());
            assert_eq!(rows(), before, "{report:?}");
            assert_eq!(report.own_moved, 6, "all but the first: {report:?}");
            assert_eq!((report.left_ahead, report.other_content), (0, 0));
        }
    }

    /// A moved append names the configuration of the journal it is in now, not the one
    /// that was replaced (`rows-wait-over-two-takeovers`, seed 13): the lease's for one
    /// that an earlier claim put on the root's group, else its generation's.
    #[test]
    fn a_moved_append_takes_the_version_in_force() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        {
            let _class = journal::PendingClass::set(RowCommit::group(1, GroupOn::Root));
            assert!(meta
                .apply_delegate_tx(&b, Some(rid(16)), 9, 1, Default::default())
                .unwrap());
        }
        let c = vec![create("c", 3), LogRecord::Completed { rid: rid(17) }];
        assert!(meta
            .apply_delegate_tx(&c, Some(rid(17)), 8, 1, Default::default())
            .unwrap());
        let first = row_of(&meta, rid(16)).1.class;
        assert_eq!(first, RowCommit::group(1, GroupOn::Root));
        assert_eq!(row_of(&meta, rid(17)).1.class, RowCommit::LONE);
        let in_force = RowCommit::group(3, GroupOn::Root);
        let tip = |txs: &[crate::BackupTx]| txs.iter().map(|t| t.last).max().unwrap();
        let report = seal_and_reclaim_as(&meta, tip, Some(in_force), |meta| {
            let group = LogRecord::DelegateNodeGroup {
                node: 3,
                gen: 8,
                version: 2,
                backups: vec![2],
            };
            meta.apply_records(&[group]).unwrap();
        });
        assert_eq!(report.own_moved, 2, "{report:?}");
        assert_eq!(row_of(&meta, rid(16)).1.class, in_force);
        let of_stream = RowCommit::Singleton { config_version: 2 };
        assert_eq!(row_of(&meta, rid(17)).1.class, of_stream);
    }

    /// Negative control: an own append past `through` with no committed own
    /// row before it stays in place.
    #[test]
    fn a_past_through_append_with_no_committed_row_before_it_stays() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        let b = vec![create("b", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&b, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        let first_before = first_of(&meta, rid(16));
        let report = seal_and_reclaim(&meta, |_| 0);
        assert_eq!(report.tail_beyond_gap, 1);
        assert_eq!(report.tail_applied, 0);
        // W6: an own append of a delegate's row stays in the journal: a safe
        // drop of its own class, never live.
        assert_eq!(report.tail_beyond_gap_own_append, 1, "{report:?}");
        assert!(report.beyond_gap_live.is_empty(), "{report:?}");
        let (_, _, recs) = row_of(&meta, rid(16));
        assert_eq!(first_of(&meta, rid(16)), first_before);
        assert!(!matches!(recs.first(), Some(LogRecord::TailOf { .. })));
    }

    /// Negative control: no committed row at or below `through`, an own row
    /// c past it (`Singleton`, so no tripwire) and an own append d past it:
    /// d stays in place.
    #[test]
    fn appends_behind_an_own_root_row_past_through_stay() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "c", 14, RowCommit::LONE);
        let d = vec![create("d", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&d, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        let first_before = first_of(&meta, rid(16));
        let report = seal_and_reclaim(&meta, |_| 0);
        assert_eq!(report.tail_beyond_gap, 2);
        assert_eq!(report.tail_applied, 0);
        // W6: the append stays in the journal. The own row `c` (a `LONE`
        // one: no group committed it) was queued for replay by the gate's
        // strand in the same transaction (it re-executes there), so the
        // tail's copy is counted replayed, not live, though the store is
        // contiguous and holds it.
        assert_eq!(report.tail_beyond_gap_own_append, 1, "{report:?}");
        assert_eq!(report.stranded.locals, 1, "{report:?}");
        assert_eq!(report.beyond_gap_replayed.len(), 1, "{report:?}");
        assert_eq!(report.beyond_gap_replayed[0].rid, Some(rid(14)));
        assert!(report.beyond_gap_live.is_empty(), "{report:?}");
        assert!(
            meta.pending_replays()
                .unwrap()
                .iter()
                .any(|o| o.rid == rid(14)),
            "the strand queued it"
        );
        let (_, _, recs) = row_of(&meta, rid(16));
        assert_eq!(first_of(&meta, rid(16)), first_before);
        assert!(!matches!(recs.first(), Some(LogRecord::TailOf { .. })));
    }

    /// An own row that was answered from this disk alone, and behind it the append of a
    /// delegate's row that removes what it made: the sealed hold reaches both, and the
    /// gate keeps their order.
    #[test]
    fn an_append_behind_an_answered_own_row_stays_behind_it_within_the_hold() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        own_row(&meta, "f", 14, RowCommit::LONE);
        let unlink = LogRecord::Unlink {
            parent: ROOT_INO,
            name: "f".into(),
            time_ns: 5,
        };
        let d = vec![unlink, LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&d, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        assert!(
            crate::MetaStore::lookup(&meta, ROOT_INO, "f")
                .unwrap()
                .is_none(),
            "setup"
        );
        let report = seal_and_reclaim(&meta, |txs| txs[1].last);
        let mut done = Vec::new();
        for t in meta.journal_txs_from(0, usize::MAX).unwrap() {
            done.extend(t.records.iter().filter_map(|r| match r {
                LogRecord::Completed { rid } => Some(rid.seq),
                _ => None,
            }));
        }
        let first = |s: u64| done.iter().position(|d| *d == s);
        assert!(
            first(16).is_none() || (first(14).is_some() && first(14) < first(16)),
            "{report:?}"
        );
        assert!(
            crate::MetaStore::lookup(&meta, ROOT_INO, "f")
                .unwrap()
                .is_none(),
            "{report:?}"
        );
    }

    /// W6 (review): the replay must be the strand's own, in this very
    /// transaction. An own ungated row whose rid was queued before the gate
    /// ran is not shown to be carried by this gate's strand: it stays live.
    #[test]
    fn a_replay_queued_before_the_gate_does_not_excuse_the_row() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        own_row(&meta, "c", 14, RowCommit::LONE);
        let op = crate::mutate::MutateOp::Create {
            parent: ROOT_INO,
            name: "c".into(),
            ino: meta.allocate_ino(ROOT_INO).unwrap(),
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let report = seal_and_reclaim_as(
            &meta,
            |_| 0,
            None,
            |m| {
                m.queue_replay(rid(14), &op, &Default::default()).unwrap();
            },
        );
        assert_eq!(report.tail_beyond_gap, 1);
        assert!(report.beyond_gap_replayed.is_empty(), "{report:?}");
        assert_eq!(report.beyond_gap_live.len(), 1, "{report:?}");
    }

    /// W6: only this node's own ungated rows can be excused as replayed. A
    /// tail row of another journal that happens to carry the rid the strand
    /// queued (the own row `c`, a different transaction) stays live.
    #[test]
    fn a_rid_the_strand_queued_does_not_excuse_another_transactions_row() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        own_row(&meta, "c", 14, RowCommit::LONE);
        let other = crate::BackupTx {
            first: 50,
            last: 51,
            records: vec![create("x", 9), LogRecord::Completed { rid: rid(14) }],
            origin: (0, 0),
        };
        let report = seal_and_reclaim_as(
            &meta,
            |_| 0,
            None,
            |m| m.backup_append(1, std::slice::from_ref(&other)).unwrap(),
        );
        assert_eq!(report.stranded.locals, 1, "{report:?}");
        assert_eq!(report.beyond_gap_replayed.len(), 1, "{report:?}");
        assert_eq!(report.beyond_gap_replayed[0].first, 1, "{report:?}");
        let live: Vec<u64> = report.beyond_gap_live.iter().map(|t| t.first).collect();
        assert_eq!(live, vec![50], "{report:?}");
    }

    /// S1 tripwire: an own committed row past `through` is not re-shipped
    /// (behaviour unchanged) and is counted. Release only: debug builds
    /// assert.
    #[cfg(not(debug_assertions))]
    #[test]
    fn an_own_committed_row_past_through_is_reported() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let gen = 9;
        own_row(&meta, "c", 14, RowCommit::ROOT_GROUP);
        // An append behind c stays too: a gated row past `through` starts
        // no range.
        let d = vec![create("d", 2), LogRecord::Completed { rid: rid(16) }];
        assert!(meta
            .apply_delegate_tx(&d, Some(rid(16)), gen, 1, Default::default())
            .unwrap());
        let first_before = first_of(&meta, rid(16));
        let report = seal_and_reclaim(&meta, |_| 0);
        assert_eq!(report.tail_beyond_gap, 2);
        assert_eq!(report.tail_own_gated_beyond_gap, 1);
        // W6: both counters. The append stays; the own committed row is live
        // and, the store being contiguous, held (the core calls it a cut).
        assert_eq!(report.tail_beyond_gap_own_append, 1, "{report:?}");
        assert_eq!(report.beyond_gap_live.len(), 1, "{report:?}");
        assert!(report.beyond_gap_live[0].held, "{report:?}");
        let (_, _, recs) = row_of(&meta, rid(16));
        assert_eq!(first_of(&meta, rid(16)), first_before);
        assert!(!matches!(recs.first(), Some(LogRecord::TailOf { .. })));
    }

    /// The gap shape (a hole in a self-sealed copy): rows a (deferred), b (shipped
    /// ahead), c (unshipped), all own `ROOT_GROUP`. The self-seal copies a, b, c; `cover` then
    /// confirms b (between the seal and the claim); the claim appends the
    /// copy and takes `backup_acked` as `through`. Returns (tip, through,
    /// report, c carried by journal or member copy after the gate).
    fn gap_run(cover: impl FnOnce(&Meta, &[u64]), deposed: u8) -> GapRun {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        own_row(&meta, "a", 14, RowCommit::ROOT_GROUP);
        own_row(&meta, "b", 15, RowCommit::ROOT_GROUP);
        own_row(&meta, "c", 16, RowCommit::ROOT_GROUP);
        let c_first = first_of(&meta, rid(16));
        let b_first = first_of(&meta, rid(15));
        let b_last = row_of(&meta, rid(15)).1.last;
        let b_seqs: Vec<u64> = (b_first..=b_last).collect();
        // Self-seal (seal_tail_hold case 1): the journal from the acked
        // watermark becomes the member copy of epoch 1.
        let from = meta.journal_acked_seq().unwrap() + 1;
        let rows = meta.journal_member_rows_from(from).unwrap();
        meta.member_copy_put_rows(1, 2, &rows).unwrap();
        if deposed == 1 {
            meta.strand_deposed(2).unwrap();
        }
        cover(&meta, &b_seqs);
        if deposed == 2 {
            meta.strand_deposed(2).unwrap();
        }
        // The claim (prepare_tail_for_claim, self-sealed branch).
        let (_, copy) = meta.member_copy(1).unwrap().unwrap();
        let tip = copy.iter().map(|t| t.last).max().unwrap();
        meta.backup_append(1, &copy).unwrap();
        let through = meta.backup_acked(1).unwrap();
        let carried = Default::default();
        let proof = Default::default();
        let marker = vec![LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through,
        }];
        meta.set_holder_epoch(2);
        let report = meta
            .reship_at_takeover(
                Some(crate::store::spec::StrandArgs {
                    epoch: 2,
                    own_gens: &[],
                    abandoned: None,
                    carried: &carried,
                    proof: &proof,
                    marker: &marker,
                    own_lost_from: &Default::default(),
                    reappend_version: 0,
                }),
                Some(crate::store::spec::TailArgs {
                    epoch: 1,
                    through,
                    config_version: 3,
                    class: None,
                }),
            )
            .unwrap();
        meta.flush_held_releases();
        let in_journal = journal(&meta)
            .iter()
            .any(|(_, recs)| recs.contains(&LogRecord::Completed { rid: rid(16) }));
        let in_copy = meta.member_copy_carries(rid(16)).unwrap();
        // Exactly once: c once in the journal, with its identity; b's
        // transactions (a hole, or the row itself) as many times as asked.
        let txs = journal(&meta);
        let carrying = |n: u64| {
            txs.iter()
                .filter(|(_, recs)| recs.contains(&LogRecord::Completed { rid: rid(n) }))
                .collect::<Vec<_>>()
        };
        let c_rows = carrying(16);
        let c_once = c_rows.len() == 1
            && c_rows[0]
                .1
                .iter()
                .any(|r| matches!(r, LogRecord::TailOf { epoch: 1, jseq, .. } if *jseq == c_first));
        GapRun {
            tip,
            through,
            report,
            kept: in_journal || in_copy,
            c_once,
            b_journaled: carrying(15).len(),
        }
    }

    /// What [`gap_run`] saw.
    struct GapRun {
        tip: u64,
        through: u64,
        report: crate::ReshipReport,
        kept: bool,
        /// c is in the journal once, under `TailOf { 1, c.first }`.
        c_once: bool,
        /// How many journal transactions carry b after the gate.
        b_journaled: usize,
    }

    /// Every row past the confirmed one survives the gate: nothing is
    /// dropped as past a gap, the whole copy is applied (c and the rows
    /// before it), and the tripwire stays 0.
    fn gap_assert(run: GapRun, applied: usize, b_journaled: usize) {
        let GapRun {
            tip,
            through,
            report,
            kept,
            c_once,
            b_journaled: b_seen,
        } = run;
        assert_eq!(through, tip, "the copy's hold reaches its tip");
        assert!(c_once, "c is re-journaled once with its TailOf identity");
        assert_eq!(b_seen, b_journaled, "b is not re-journaled when confirmed");
        assert_eq!(report.tail_beyond_gap, 0, "{report:?}");
        assert_eq!(report.tail_own_gated_beyond_gap, 0, "{report:?}");
        assert_eq!(report.tail_applied, applied, "{report:?}");
        assert!(kept, "c, answered to its client, is lost");
    }

    /// G1 (order V1): b's confirm is the shipper's ack (`ack_rows_tx`) between
    /// the self-seal and the claim, c still in the journal at the gate. Fails
    /// before: b left a gap in the copy, `through` stopped below it and the
    /// gate dropped c (a debug build trips the tripwire's assertion).
    #[test]
    fn a_confirm_between_self_seal_and_claim_keeps_the_rows_past_it() {
        gap_assert(
            gap_run(|meta, seqs| meta.ack_journal_rows_at(seqs, 1).unwrap(), 0),
            2,
            0,
        );
    }

    /// G2 (order V3, the core's order): the ship of b lands after the seal,
    /// then the deposition's recovery strands a and c before the claim.
    #[test]
    fn a_confirm_after_the_deposition_strand_keeps_the_rows_past_it() {
        gap_assert(
            gap_run(|meta, seqs| meta.ack_journal_rows_at(seqs, 1).unwrap(), 2),
            2,
            0,
        );
    }

    /// G3 (order V2): the deposition's recovery stranded the journal first;
    /// b's confirm comes from the log (`member_cover_own_rows_tx`, as a
    /// segment apply of the node's own epoch does).
    #[test]
    fn an_own_drop_segment_cover_keeps_the_rows_past_it() {
        gap_assert(
            gap_run(
                |meta, seqs| {
                    let mut tx = meta.db.write_tx();
                    meta.member_cover_own_rows_tx(&mut tx, 1, seqs).unwrap();
                    tx.commit().unwrap();
                },
                1,
            ),
            2,
            0,
        );
    }

    /// Negative control: no confirm between the seal and the claim.
    #[test]
    fn no_confirm_between_self_seal_and_claim_keeps_the_rows() {
        gap_assert(gap_run(|_, _| {}, 0), 3, 1);
    }

    /// Test 14: a deposed root's own stream rows are holder rows: the
    /// deposition strands the root's rows of the older epoch and leaves the
    /// stream's (neither rolled back nor member-copied).
    #[test]
    fn a_deposed_roots_own_stream_rows_are_neither_stranded_nor_member_copied() {
        let gen = 9;
        let run = |own_stream_knob: bool| {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            crate::mutate::execute(
                &meta,
                &crate::mutate::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "root-row".into(),
                    ino: meta.allocate_ino(ROOT_INO).unwrap(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(rid(1)),
            )
            .unwrap();
            let _core = crate::AppendGuardScope::core(0);
            for n in 2..=3u64 {
                meta.delegate_execute(
                    &crate::mutate::MutateOp::Create {
                        parent: ROOT_INO,
                        name: format!("s{n}"),
                        ino: meta.allocate_ino(ROOT_INO).unwrap(),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                    },
                    Some(rid(n)),
                    gen,
                    Default::default(),
                    &Default::default(),
                    constellation_types::clock::Now::same(0),
                )
                .unwrap();
            }
            assert_eq!(journal(&meta).len(), 3);
            let stranded = meta.strand_deposed_with(2, own_stream_knob).unwrap();
            (meta, stranded)
        };
        let (meta, stranded) = run(false);
        assert_eq!(stranded.locals, 1, "only the root's row is rolled back");
        assert_eq!(stranded.member_copied + stranded.deleg_member_copied, 0);
        let rows = journal(&meta);
        assert_eq!(rows.len(), 2, "the stream's rows left the journal");
        assert!(rows.iter().all(|(h, _)| h.gen == gen));
        assert_eq!(meta.delegate_idx(gen).unwrap(), 2);
        // The negative control: the knob strands them with the root's.
        let (meta, stranded) = run(true);
        assert_eq!(stranded.locals, 3, "the control did not strand the stream");
        assert!(journal(&meta).is_empty());
    }

    /// Test 16: a root that is the holder of its own stream ships the stream's
    /// rows in its own segment under their origin: the shipper's guard is
    /// silent while the table lists the generation.
    #[test]
    fn a_root_holders_row_ships_with_its_origin_and_retires() {
        let meta = Meta::open_in_memory().unwrap();
        let gen = 9;
        meta.set_holder_epoch(1);
        meta.apply_records_journaled(&[LogRecord::delegate_one(
            1,
            gen,
            ROOT_INO,
            crate::SubtreeKind::Sticky,
        )])
        .unwrap();
        let (_, idx) = meta
            .delegate_execute(
                &crate::mutate::MutateOp::Create {
                    parent: ROOT_INO,
                    name: "s".into(),
                    ino: meta.allocate_ino(ROOT_INO).unwrap(),
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                },
                Some(rid(2)),
                gen,
                Default::default(),
                &Default::default(),
                constellation_types::clock::Now::same(0),
            )
            .unwrap();
        assert_eq!(idx, 1);
        let seqs: Vec<u64> = {
            let r = meta.db.read_tx();
            read_journal_txs(&r, &meta)
                .unwrap()
                .into_iter()
                .map(|(first, _)| first)
                .collect()
        };
        let origins = meta.journal_origins(&seqs).unwrap();
        assert!(origins.contains(&(gen, 1)), "{origins:?}");
        let batch: Vec<(u64, LogRecord)> = {
            let r = meta.db.read_tx();
            read_journal_txs(&r, &meta)
                .unwrap()
                .into_iter()
                .flat_map(|(first, row)| journal_records(&r, &meta, first, row.last).unwrap())
                .collect()
        };
        meta.check_shippable_origins(&batch).unwrap();
        assert_eq!(meta.unjustified_ships(), 0);
    }
}

#[cfg(test)]
mod view_tests {
    use super::LogPrefixView;
    use crate::store::spec::{MergeDelta, MergeEntry};
    use constellation_mtree::keys;
    use constellation_mtree::record::{Attrs, InodeRecord};

    fn merge(t: i64) -> Vec<(Vec<u8>, MergeEntry)> {
        vec![(
            keys::inode(7),
            MergeEntry::Inode(MergeDelta {
                nlink: 1,
                mtime_ns: Some(t),
                ctime_ns: t,
            }),
        )]
    }

    /// A shipped row's merge is applied to the view's value of a key every
    /// outstanding row wrote only by merge; not to one an outstanding row
    /// wrote exclusively, wherever that row sits (the planner never lets a
    /// row ship past it): the view cannot say, and the publish defers.
    #[test]
    fn a_shipped_merge_is_placed_only_on_a_key_outstanding_rows_merged() {
        let rec = InodeRecord::new(Attrs {
            nlink: 2,
            mtime_ns: 10,
            ctime_ns: 10,
            ..Attrs::default()
        });
        let raw = Some(rec.encode());
        let key = keys::inode(7);
        let keys = [key.clone()];
        // Merge-only: placed.
        let mut view = LogPrefixView::default();
        view.note(&key, &raw, true);
        assert!(view.merge_shipped(keys.iter(), &merge(20)));
        let merged = InodeRecord::decode(view.get(&key).unwrap().unwrap()).unwrap();
        assert_eq!(merged.attrs.mtime_ns, 20);
        // An outstanding row wrote it exclusively first: not placed.
        let mut view = LogPrefixView::default();
        view.note(&key, &raw, false);
        assert!(!view.merge_shipped(keys.iter(), &merge(20)));
        // ... or later: a merge placed before the exclusive write is the
        // log prefix (the exclusive row is above the shipped one), a merge
        // met after it is not.
        let mut view = LogPrefixView::default();
        view.note(&key, &raw, true);
        view.note(&key, &raw, false);
        assert!(!view.merge_shipped(keys.iter(), &merge(20)));
    }
}

/// The shipper's origin guard ([`Meta::check_shippable_origins`]) runs on
/// every segment build. Its cost must be the batch's, not the shipped
/// history's: each shipped delegate row leaves a `journal_origin` tombstone
/// until compaction, and a read from that keyspace's start steps over all
/// of them.
#[cfg(test)]
mod ship_origin_check_cost_tests {
    use super::*;
    use crate::session::Position;
    use crate::MetaStore;
    use constellation_fs_core::types::ROOT_INO;
    use std::time::{Duration, Instant};

    const GEN: u64 = 11;

    /// A root's append of delegate `GEN`'s transaction `idx`, one record.
    fn append(meta: &Meta, idx: u64) {
        let rec = LogRecord::Create {
            parent: (2 << 40) | 1,
            name: format!("c{idx}"),
            ino: (2 << 40) | (idx + 1),
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 5,
        };
        meta.apply_delegate_tx(&[rec], None, GEN, idx, Position::ZERO)
            .unwrap();
    }

    /// Ships the whole journal head (its rows leave, their origin keys
    /// become tombstones).
    fn ship_all(meta: &Meta, seg: &mut u64) {
        let seqs: Vec<u64> = meta
            .take_journal(usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(s, _)| s)
            .collect();
        *seg += 1;
        meta.ack_journal_rows_at(&seqs, *seg).unwrap();
    }

    /// The median time of the guard over a one-transaction delegate batch.
    fn guard_cost(meta: &Meta, idx: u64, seg: &mut u64) -> Duration {
        append(meta, idx);
        let batch = meta.take_journal(usize::MAX).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(
            meta.journal_origins(&[batch[0].0]).unwrap(),
            vec![(GEN, idx)]
        );
        let mut t: Vec<Duration> = (0..31)
            .map(|_| {
                let at = Instant::now();
                meta.check_shippable_origins(&batch).unwrap();
                at.elapsed()
            })
            .collect();
        t.sort_unstable();
        ship_all(meta, seg);
        t[t.len() / 2]
    }

    /// Many thousand shipped delegate rows later the guard costs what it
    /// did after a few hundred (it read `journal_origin` from its start: on
    /// a root appending a delegate's stream the segment build grew from
    /// about 70 to 800 us over a run). Medians, with a wide margin: the
    /// history grows 40-fold, a scan of it costs tens of times more.
    #[test]
    fn the_ship_origin_guard_costs_the_batch_not_the_shipped_history() {
        let meta = Meta::open_in_memory().unwrap();
        meta.apply_segment(
            1,
            1,
            &[LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "c".into(),
                ino: (2 << 40) | 1,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            }],
            &TouchSet::default(),
        )
        .unwrap();
        let (mut seg, mut idx) = (1, 0);
        let churn = |n: u64, seg: &mut u64, idx: &mut u64| {
            for _ in 0..n {
                *idx += 1;
                append(&meta, *idx);
                ship_all(&meta, seg);
            }
        };
        churn(500, &mut seg, &mut idx);
        idx += 1;
        let early = guard_cost(&meta, idx, &mut seg);
        churn(20_000, &mut seg, &mut idx);
        idx += 1;
        let late = guard_cost(&meta, idx, &mut seg);
        assert!(
            late <= early * 4 + Duration::from_micros(300),
            "the guard's cost grew with the shipped history: {early:?} after 500 rows, \
             {late:?} after 20,500"
        );
    }
}
