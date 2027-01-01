//! The node-local speculation log (plan 30 §M3a, the requester side;
//! §M3b, the holder side).
//!
//! # Why
//!
//! Every effect in `ns` should be either a prefix of the durable log or
//! something this node can take back. Before M3a a requester applied a
//! forwarded op's accepted records straight into `ns` and kept a
//! "shadow" row that retired only when identical records arrived from
//! the log. When the holder died before shipping, those records never
//! arrived, and the effect stayed in `ns` for good — published into the
//! commit chain, validated against by the next holder, copied to other
//! nodes by the `Exists` hint (plan 30 §1.1, bug B). A holder had the
//! same shape: its unshipped journal was in `ns` too, and a deposed
//! holder kept it until an operator reintegrated.
//!
//! This module makes that state explicit. Anything written to `ns` ahead
//! of the log goes through a *capture context* (`ns::Dirty::capturing`):
//! every `ns` key the write touches has its before-image recorded, and
//! the before-images, the records and the usage delta land as one row
//! here, in the same fjall transaction as the write itself. A crash
//! therefore never leaves an effect without the means to undo it.
//!
//! # Entries
//!
//! `spec` holds rows `spec_seq (8 BE) -> postcard(SpecRow)`, one per
//! captured application, in application order:
//! - [`SpecKind::Shadow`] — a forwarded op's accepted reply
//!   (`Meta::install_shadow`). It carries the op and its rid, so a
//!   stranded shadow can be replayed by rid.
//! - [`SpecKind::Hint`] — the plan 29 M6 `Exists` install
//!   (`Meta::install_hint`): the entry a holder's `EEXIST` refusal was
//!   about, applied early so the caller's next lookup finds it.
//! - [`SpecKind::Local`] — plan 30 §M3b: one of this node's own journaled
//!   transactions, captured while it holds the lease (see `store::local`).
//!   Its records are the journal rows themselves; its rid and op live in
//!   that transaction's `journal_tx` row.
//! - [`SpecKind::Foreign`] — a tailed log segment applied while an older
//!   entry was still outstanding. It is durable content, captured only so
//!   a rollback of that older entry can undo and then redo it. A `Local`
//!   row that ships while something older is still outstanding becomes
//!   one of these too.
//!
//! `spec_live` indexes the *outstanding* shadow and hint entries by the
//! same `spec_seq`. It is tiny (normally empty), so every hot-path
//! question — "is anything speculative?", "what does this segment
//! strand?" — is answered from it without decoding a row. Outstanding
//! `Local` entries are indexed by `journal_tx` instead (a captured
//! transaction's row names its `spec_seq`), because their lifetime is
//! exactly their journal rows'.
//!
//! `pending_replay` holds stranded ops awaiting replay by rid, keyed by
//! the stranded row's *origin* — the `spec_seq` it was first recorded
//! under — so the queue keeps original order even across the renumbering
//! a segment inserted before `Local` rows causes (see "Lifecycle").
//!
//! # Lifecycle
//!
//! - **Retirement.** A shadow retires when a tailed segment carries its
//!   `Completed { rid }`; a hint when the applied log holds everything
//!   its refusal was read at (the reply's position — not just the next
//!   segment, which need not carry the entry), or changes its entry
//!   after that; a `Local` entry when its journal rows ship. Retiring
//!   only drops the index entry. The row stays while anything older is
//!   outstanding, because rolling that older entry back unwinds
//!   everything after it too.
//! - **Compaction.** Every row older than the oldest outstanding entry is
//!   deleted (all rows, once nothing is outstanding): nothing can ever roll
//!   back past that point again.
//! - **Stranding.** Applying a segment whose epoch is higher than an
//!   outstanding entry's strands it: the holder that accepted it has been
//!   superseded, and the fencing rule guarantees its epoch can no longer
//!   add to the log. A takeover strands everything below the new epoch
//!   the same way (`Meta::strand_below_epoch`), and so does a holder
//!   learning it was deposed. A `Local` entry of epoch 0 (written while
//!   holding no lease) never strands by epoch.
//! - **Recovery** (`rewind_tx`), in the stranding transaction: restore
//!   before-images in reverse `spec_seq` order down to the earliest
//!   stranded row (usage deltas too), then walk the same rows forward:
//!   stranded shadows and `Local` transactions move to `pending_replay`
//!   (a `Local` one's journal rows are deleted, and its rid's `completed`
//!   row with them: it never took effect), stranded hints are dropped,
//!   retired speculation is dropped (its effect is carried by the later
//!   `Foreign` row that retired it), and everything else — foreign
//!   segments and still-outstanding speculation — is re-applied from its
//!   records under a fresh capture, so its row describes the state it now
//!   sits on. The caller then replays the queued ops by rid
//!   (`cli::recovery`).
//! - **A segment tailed under `Local` speculation** belongs *before* it:
//!   this node's unshipped transactions can only ship after anything it
//!   tails. So instead of capturing the segment at the end of the log,
//!   `Meta::apply_segment` rolls back from the oldest outstanding `Local`
//!   row, applies the segment (a fresh `Foreign` row), and redoes the
//!   rolled-back rows on top under fresh `spec_seq`s. Redoing a `Local`
//!   row re-applies its journal records through the replay path — exactly
//!   what every other replica will compute when that transaction ships
//!   after the segment. This replaces the pre-M3b "skip foreign records
//!   that touch pending local work" rule for captured transactions.
//!
//! # What a rollback restores
//!
//! Only `ns` is captured. The indexes derived from it — `chunk_ref`/
//! `chunk_ref_by_ino` (chunk GC's liveness set), `xattr_by_name` and
//! `orphans` — are brought back in line from each restored inode or
//! xattr key's old and new value ([`restore_key_tx`]), and the redo
//! re-derives them through the ordinary apply path. `atime` is left
//! alone: it is node-local, never published, and a stale row for an ino
//! that no longer exists is harmless. `completed` is never written by
//! requester speculation (`replay::ApplyCx::durable`); a `Local`
//! transaction does write its rid's row (it executed here), and stranding
//! it deletes that row, along with the holder's in-memory `recent` answer.

use super::dropped::{drop_says_tx, row_goes_tx, DropSays};
use super::kv_number_tx;
use crate::error::MetaError;
use crate::locks::LockTag;
use crate::mutate::MutateOp;
use crate::record::LogRecord;
use crate::replay::{apply_batch_tx, apply_record, ApplyCx, TouchSet};
use crate::rid::Rid;
use crate::session::{JournalPos, Position, Streams};
use crate::store::local::{self, GroupOn, LogPrefixView, RowCommit};
use crate::store::read_faults;
use crate::store::store_fault::FaultRow;
use crate::store::{
    adjust_usage_tx, counter_add_tx, counter_get, counter_set_tx, kv_get_tx, kv_set_tx, misc, ns,
    Meta, UsageTracker, KV_DELEG_SPEC_COUNT, KV_LOCAL_SPEC_COUNT, KV_NEXT_SPEC_SEQ, KV_NODE_PREFIX,
    KV_PENDING_REPLAY_COUNT, KV_PENDING_REPLAY_GEN, KV_SPEC_FLOOR, KV_SPEC_LIVE_COUNT,
    KV_UNCAPTURED_TX_COUNT, KV_UNDECIDED_REPLAY_COUNT,
};
use constellation_fs_core::Ino;
use constellation_mtree::keys;
use constellation_mtree::record::{InodeRecord, Payload};
use fjall::{Readable, SingleWriterTxKeyspace, SingleWriterWriteTx};
use replicix_chunkfmt::ChunkHash;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

/// Set in the incarnation of the rid a `Local` transaction without one of its
/// own (a local manifest commit, a snapshot row, a conflict copy) is replayed
/// under: `Rid { node: this node, incarnation: this | the mount that journaled
/// it, seq: the transaction's first journal seq }`. A power loss takes the
/// journal's counter back, so a seq alone names two transactions; the mount's
/// incarnation comes from the registry, synced before anything is journaled, and
/// no other mount has it (`store::mount`). Above every mount's incarnation
/// ([`crate::INC_LIMIT`]) and apart from the system rids of `engine::forward`
/// (bit 31).
pub const LOCAL_REPLAY_FLAG: u32 = 1 << 30;

// ---------------------------------------------------------------- types

/// What [`Meta::install_shadow`] did with a forward reply's records.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShadowInstall {
    /// A shadow stands for the op's effect (or the holder's stream carried
    /// the transaction here already and this node adopted it).
    Installed,
    /// This replica's applied log carries the op's completion: the effect
    /// is part of the log prefix, nothing to install.
    InLog,
    /// This node took the lease at a higher epoch: the op is queued for
    /// replay here instead.
    QueuedBehindTakeover,
    /// The replay skipped some of the records: this replica is not at the
    /// state the sequencer evaluated the op against. Nothing was installed
    /// and nothing may claim coverage; the log carries the effect.
    Unapplied,
}

impl ShadowInstall {
    /// Whether a shadow (or an adopted stream entry) stands for the op.
    #[must_use]
    pub const fn installed(self) -> bool {
        matches!(self, Self::Installed)
    }
}

/// What [`Meta::install_hint_committed`] did with an `Exists` refusal's entry.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HintInstall {
    /// A hint stands for the entry.
    Installed,
    /// Not installed: this replica is already at or past the state the
    /// entry was read from (the log or the holder's stream carries the
    /// refusal), or its keys are held by live speculation or a held inode.
    Redundant,
    /// The replay skipped some of the entry's records: this replica is not
    /// at the state the holder read it from. Nothing was installed and
    /// nothing may claim coverage.
    Unapplied,
}

impl HintInstall {
    /// Whether a hint stands for the entry.
    #[must_use]
    pub const fn installed(self) -> bool {
        matches!(self, Self::Installed)
    }
}

/// ADR-87: what stands behind a rid an `--fsync-mode s3` barrier waits for
/// ([`Meta::forwarded_awaiting_log`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FwdKind {
    /// A shadow of an accepted forward (`LiveEntry::Shadow`).
    Shadow,
    /// A pending replay of an acknowledged write (`QueuedReplay::acked`).
    /// Judged as a shadow, except that a refusal the replay forgets as
    /// satisfied (`forgives`, [`crate::MutateOp::satisfied_refusal`]) is the
    /// outcome it wanted: no divergence, so not a failure of the barrier.
    Replay {
        forgives: Option<constellation_types::Code>,
    },
    /// This node's own op carried by a holder's stream and adopted as the
    /// reply (`Streamed { own: Some(..) }`): acknowledged, not in this
    /// node's journal.
    StreamedOwn,
    /// The entry behind an `Exists` refusal (`install_hint`).
    Hint,
}

impl FwdKind {
    /// Another node answered it, and it is not queued here.
    pub(super) fn awaits_log(&self) -> bool {
        matches!(self, FwdKind::Shadow | FwdKind::StreamedOwn)
    }
}

/// What [`Meta::install_speculative_tx`] does when the replay skips a record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OnSkip {
    /// Abort: nothing is installed.
    Refuse,
    /// Install what applied (a streamed transaction: the stream's order
    /// is the holder's, and a skip is its own retirement rule).
    Keep,
}

/// What one `spec` row is. See the module doc.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpecKind {
    /// A forwarded op's accepted reply, installed ahead of the log.
    /// `epoch` is the accepting holder's; `op` is what a replay re-sends.
    /// Plan 30 §M11: `gen` is the accepting delegate's generation (0: the
    /// root's); the log's `DelegateNodeEnded` of it strands the shadow.
    Shadow {
        rid: Rid,
        epoch: u64,
        op: MutateOp,
        gen: u64,
        /// Plan 30 §M14 phase 2: the op's fencing token, which a replay
        /// carries.
        lock_tag: LockTag,
        /// Plan 43 C1-4: the accepting holder answered it as committed
        /// (`MutateReply.committed`: its group or the archive held the row
        /// when it answered). A committed shadow is not stranded by a
        /// takeover of its epoch: the successor re-ships the row, and the
        /// shadow retires by the segment that completes its rid; only an
        /// operator's abandon of the group strands it. A delegate's
        /// committed answer (`gen` != 0, its generation's group held the
        /// row) is the same: the delegate re-streams the row to the next
        /// root, and only the end of the generation strands the shadow.
        gated: bool,
        /// Plan 46 M0.2 (R7): the answer was a non-stealable sequencer's — a
        /// designee's or a sticky holder's — uncommitted by design.
        /// Its owner's journal carries the row, and the owner's own queue
        /// is the one copy that executes it; a copy queued
        /// here as well by the next epoch's strand would be a second. So
        /// the shadow is not stranded by an epoch: it retires by the
        /// `Completed`/`Refused` of its rid that comes from the log.
        /// `Some(wall ms)` it was installed; `Meta::strand_stale_shadows`
        /// strands it once that is older than the bound (its owner's journal
        /// may be lost, its owner retired).
        non_stealable: Option<i64>,
    },
    /// The `Exists` early install: retires once the applied state
    /// reaches `at`, the position the refusal was evaluated at
    /// ([`hint_reached`]); strands if a segment above `epoch` arrives
    /// first (or, plan 30 §M11, the log recalls the answering delegate's
    /// generation `gen`).
    Hint {
        at: Position,
        epoch: u64,
        gen: u64,
        /// Plan 43 C1-4: see [`SpecKind::Shadow::gated`].
        gated: bool,
        /// ADR-87: the rid whose `Exists` refusal the entry stands behind,
        /// when the reply named it: what an `--fsync-mode s3` barrier
        /// judges the hint by ([`FwdKind::Hint`]).
        rid: Option<Rid>,
    },
    /// Plan 30 §M9: one of the holder's journal transactions (rows
    /// `first..=last` of its tenure at `epoch`), streamed to this
    /// subscriber once its backups held it, ahead of the log. Retires
    /// when a segment of `epoch` carries row `last` (or ships through
    /// it); strands if a segment above `epoch` arrives first — the
    /// tenure ended without shipping it, and its successor re-ships
    /// what its backup held.
    Streamed {
        epoch: u64,
        first: u64,
        last: u64,
        /// The node whose stream carried it (the holder, or an epoch's
        /// hold owner): the journal it stands for is that node's. A
        /// stranded foreign row queues its replay under it
        /// ([`StrandedOp::source`]).
        source: u64,
        /// Plan 43 C1-4: the holder streamed it as committed
        /// (`StreamAhead.committed`: a backup-held row, not an epoch hold's
        /// tip). Not stranded by a takeover of its epoch; retires when a
        /// segment carries the row (or, re-shipped, its `TailOf`).
        gated: bool,
        /// The transaction's delegation origin `(gen, idx)` (`(0, 0)`: the
        /// source's own), kept so that a claimant fetching this copy re-ships
        /// it under it (ADR-51, [`Meta::kept_streamed`]).
        origin: (u64, u64),
        /// Plan 30 §M9: this node's own op. A requester subscribed to the
        /// holder's stream sees its op twice — on the stream and in its
        /// reply — and keeps *one* entry, this kind, whichever arrived
        /// first (`install_shadow` adopts a streamed entry; a shadow that
        /// was first becomes streamed in `install_streamed`). Retired by
        /// the segment's row skip like any streamed transaction, which
        /// is what keeps later streamed rows right; stranded, it replays
        /// by rid as this node's op — a conflict copy on refusal — rather
        /// than as a foreign row.
        own: Option<(Rid, MutateOp, LockTag)>,
    },
    /// A tailed segment applied while older speculation was outstanding
    /// (or a `Local` transaction that shipped while it was).
    Foreign { segment_seq: u64 },
    /// Plan 30 §M3b: this node's own journaled transaction whose rows
    /// start at journal seq `first`, executed under lease `epoch` (0: no
    /// lease). See `store::local`.
    Local { first: u64, epoch: u64 },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct SpecRow {
    pub(super) kind: SpecKind,
    /// What a redo re-applies: the records actually handed to the apply
    /// path (a foreign record suppressed by this node's own pending
    /// journal is left out, so the redo cannot resurrect it). Empty for a
    /// `Local` row, whose records are its journal rows.
    pub(super) records: Vec<LogRecord>,
    /// `(key, value before this row first touched it)`, in touch order.
    before: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// `(bytes, files)` this row moved the usage counters by.
    usage: (i64, i64),
    /// The `spec_seq` this row was first recorded under, or the place in the
    /// replay queue of the entry it ran from ([`hand_on_place_tx`]). Survives the
    /// renumbering a segment inserted before `Local` rows causes, and keys
    /// the row's replay if it strands.
    origin: u64,
    /// ADR-59: the keys of `before` this row wrote only by the commutative
    /// merge of a directory, with what it merged, sorted by key. A key
    /// that is absent was written exclusively.
    merge: Vec<(Vec<u8>, MergeEntry)>,
}

/// ADR-59: what a transaction merged into a directory's inode record: the
/// delta of the commutative M12 merge (`mtime`/`ctime` = `max(.., t)`,
/// `nlink += delta`). Merges of the same key commute with each other, so
/// the sum is all that is needed to apply a shipped transaction's share
/// on top of an older value ([`MergeEntry::apply`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MergeDelta {
    pub nlink: i64,
    pub mtime_ns: Option<i64>,
    pub ctime_ns: i64,
}

impl MergeDelta {
    /// The merge of two merges of the same record.
    fn combine(self, other: MergeDelta) -> MergeDelta {
        MergeDelta {
            nlink: self.nlink + other.nlink,
            mtime_ns: match (self.mtime_ns, other.mtime_ns) {
                (Some(a), Some(b)) => Some(a.max(b)),
                (a, b) => a.or(b),
            },
            ctime_ns: self.ctime_ns.max(other.ctime_ns),
        }
    }

    /// `attrs` after the merge, exactly as `misc::touch_times_tx` and
    /// `misc::bump_nlink_tx` apply it.
    pub(crate) fn apply_to(self, attrs: &mut constellation_mtree::record::Attrs) {
        attrs.nlink = (attrs.nlink as i64 + self.nlink).max(0) as u32;
        if let Some(t) = self.mtime_ns {
            attrs.mtime_ns = attrs.mtime_ns.max(t);
        }
        attrs.ctime_ns = attrs.ctime_ns.max(self.ctime_ns);
    }
}

/// ADR-59: how a transaction wrote a key it wrote only by a directory's
/// merge.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum MergeEntry {
    /// The directory's own `0x01` record.
    Inode(MergeDelta),
    /// The attribute copy of directory `ino` that its name in its parent
    /// carries: a function of the merged record
    /// (`DentryRecord::for_inode`), rewritten by the same
    /// `ns::put_inode_record` call.
    Copy { ino: constellation_fs_core::Ino },
}

impl MergeEntry {
    /// The merge of two writes of one key by one transaction, `None` when
    /// they are not the same kind of merge (the key is exclusive then).
    fn combine(self, other: MergeEntry) -> Option<MergeEntry> {
        match (self, other) {
            (MergeEntry::Inode(a), MergeEntry::Inode(b)) => Some(MergeEntry::Inode(a.combine(b))),
            (MergeEntry::Copy { ino: a }, MergeEntry::Copy { ino: b }) if a == b => {
                Some(MergeEntry::Copy { ino: a })
            }
            _ => None,
        }
    }
}

/// An outstanding entry's retirement/stranding parameters, without its
/// (possibly large) records. `Shadow` and `Hint` are what `spec_live`
/// stores; `Local` is derived from `journal_tx`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum LiveEntry {
    Shadow {
        rid: Rid,
        epoch: u64,
        gen: u64,
        gated: bool,
        /// See [`SpecKind::Shadow::non_stealable`].
        non_stealable: Option<i64>,
    },
    Hint {
        at: Position,
        epoch: u64,
        gen: u64,
        gated: bool,
    },
    Streamed {
        epoch: u64,
        /// The transaction's identity: its `TailOf` if it is a re-shipped
        /// one, else `(epoch, first)`.
        ident: (u64, u64),
        last: u64,
        gated: bool,
    },
    /// Plan 30 §M11: `gen` is the delegation stream the transaction
    /// belongs to (0: this node's own row as a holder).
    /// `appended`: the root's append of a delegate's stream row (not an
    /// execution of this node's own; `JournalTx::appended`).
    Local {
        first: u64,
        epoch: u64,
        gen: u64,
        appended: bool,
    },
}

impl LiveEntry {
    fn epoch(&self) -> u64 {
        match self {
            LiveEntry::Shadow { epoch, .. }
            | LiveEntry::Hint { epoch, .. }
            | LiveEntry::Streamed { epoch, .. }
            | LiveEntry::Local { epoch, .. } => *epoch,
        }
    }

    /// Whether a segment from, or a takeover at, `epoch` strands this
    /// entry: the epoch that produced it can no longer reach the log. A
    /// `Local` entry written without a lease (epoch 0) is not tied to any
    /// epoch and only ever retires by shipping. Plan 30 §M11: a delegate
    /// stream's row is tied to its generation, not to any epoch — a root
    /// takeover strands nothing of it (the delegate re-streams to the
    /// successor); only the log's `DelegateNodeEnded` of the generation does (or, for
    /// a root's append, a later tenure's segment that lands the row's rids
    /// by another copy: [`superseded_root_appends_tx`]).
    ///
    /// Plan 43 C1-4: not a committed entry (`gated`): a shadow, hint or
    /// streamed transaction the holder answered or streamed as held by its
    /// group or the archive is re-shipped by the successor, so the segment
    /// of a later epoch does not roll it back; it retires by the rows that
    /// carry it ([`LiveEntry::superseded_by_takeover`] is the takeover
    /// gate's own rule, [`LiveEntry::stranded_by_abandon`] the operator's).
    fn stranded_by(&self, epoch: u64) -> bool {
        match self {
            // Plan 46 M0.2 (R7): another node's takeover (a tailed segment
            // of a later epoch) does not strand an uncommitted answer of a
            // non-stealable sequencer: it is its owner's to replay, and the
            // shadow retires by the rid's outcome in the log.
            LiveEntry::Shadow {
                non_stealable: Some(_),
                ..
            } => false,
            _ => self.stranded_by_takeover(epoch),
        }
    }

    /// [`Self::stranded_by`] for this node's own takeover (the gate, a
    /// deposition's recovery, the drain's leftovers): the replica must be
    /// the log prefix before this node sequences, so a non-stealable
    /// shadow is rolled back and replayed like any other (R7 keeps it only
    /// for a takeover by another node: a holder that evaluated new ops on
    /// the phantom effect of an answer its predecessor's lost journal
    /// never carried would log them where the spec refuses them —
    /// `flex-tight` seed 188 under the lease-read knob).
    fn stranded_by_takeover(&self, epoch: u64) -> bool {
        match self {
            LiveEntry::Local { epoch: 0, .. } => false,
            LiveEntry::Local { gen, .. } if *gen != 0 => false,
            entry if entry.gated() => false,
            entry => entry.epoch() < epoch,
        }
    }

    /// Plan 43 C1-4: a committed (answered or streamed as held by the
    /// group or the archive) requester or subscriber entry.
    fn gated(&self) -> bool {
        match self {
            LiveEntry::Shadow { gated, .. }
            | LiveEntry::Hint { gated, .. }
            | LiveEntry::Streamed { gated, .. } => *gated,
            LiveEntry::Local { .. } => false,
        }
    }

    /// Plan 43 C1-4: whether the takeover gate of a node taking the lease
    /// at `epoch` takes this committed entry out: the gate re-applies the
    /// predecessor's tail (which carries the row, write-all), so an entry of
    /// this node's own that applied it already would apply it twice. Rolled
    /// back and not queued ([`Self::stranded_by`] is false for it).
    ///
    /// A shadow of a delegate's committed answer (`gen` != 0) is the
    /// generation's row, not the root tenure's: the tail carries it only if
    /// the predecessor appended it (`carried`, the rids of the tail's
    /// delegate rows). One it does not carry stays: the delegate re-streams
    /// the row to this node, whose append takes the shadow out in its place
    /// (`unwind_shadow_for_append_tx`).
    fn superseded_by_takeover(
        &self,
        epoch: u64,
        carried: &HashSet<Rid>,
        tail_idents: &HashSet<(u64, u64)>,
    ) -> bool {
        match self {
            LiveEntry::Shadow { rid, gen, .. } if *gen != 0 => {
                self.gated() && self.epoch() < epoch && carried.contains(rid)
            }
            // Plan 46 M1.4 step 4: a committed streamed transaction the tail
            // does not name is not taken out: nothing re-applies it (a hold
            // member's copy of what it acknowledged, the owner retired:
            // [`Self::uncarried_by_takeover`]).
            LiveEntry::Streamed { ident, .. } => {
                self.gated() && self.epoch() < epoch && tail_idents.contains(ident)
            }
            _ => self.gated() && self.epoch() < epoch,
        }
    }

    /// A `Local` entry's journal identity `(epoch, first)`.
    fn local_ident(&self) -> Option<(u64, u64)> {
        match self {
            LiveEntry::Local { first, epoch, .. } => Some((*epoch, *first)),
            _ => None,
        }
    }

    /// Plan 46 M1.4 step 4: a committed streamed transaction of an earlier
    /// tenure that no tail this takeover applies names. The node holds the
    /// only copy it has (a hold member's, acknowledged to the owner), so
    /// the strand rolls it back and queues it as a verbatim replay by rid,
    /// as a committed row (`ROOT_GROUP`), and the claimant ships it as
    /// its own; taken out silently, the rows the owner answered as held
    /// were lost with it.
    fn uncarried_by_takeover(&self, epoch: u64, tail_idents: &HashSet<(u64, u64)>) -> bool {
        matches!(self, LiveEntry::Streamed { ident, .. } if self.gated()
            && self.epoch() < epoch
            && !tail_idents.contains(ident))
    }

    /// Plan 43 C1-4: the operator abandoned the group of root epoch `e`
    /// (`LogRecord::GroupAbandoned`): no successor re-ships what it did not
    /// carry, so a committed entry of an older epoch, or of epoch `e` past
    /// `through_known`, strands, and its rid replays (the only way a
    /// committed entry is rolled back).
    ///
    /// ADR-51 (M5): the one predicate every strand site uses. A streamed
    /// copy at or below `through_known` is in the carried tail (the claim
    /// re-journaled it, its `TailOf` may ride a later segment): it retires
    /// on carry and never strands, nor does one the tail names.
    fn stranded_by_abandon(
        &self,
        e: u64,
        through_known: u64,
        tail_idents: &HashSet<(u64, u64)>,
    ) -> bool {
        match self {
            LiveEntry::Shadow { gen: 0, epoch, .. } | LiveEntry::Hint { gen: 0, epoch, .. } => {
                *epoch <= e
            }
            LiveEntry::Streamed { epoch, ident, .. } => {
                if tail_idents.contains(ident) {
                    return false;
                }
                let first = if ident.0 == *epoch { ident.1 } else { u64::MAX };
                *epoch < e || (*epoch == e && first > through_known)
            }
            _ => false,
        }
    }

    /// Plan 30 §M11: whether the log's recall of `gen` strands this
    /// entry: a delegate's unappended row of that generation, or a
    /// shadow/hint a requester installed from that delegate's reply.
    fn stranded_by_recall(&self, recalled: &HashSet<u64>) -> bool {
        match self {
            LiveEntry::Local { gen, .. }
            | LiveEntry::Shadow { gen, .. }
            | LiveEntry::Hint { gen, .. } => *gen != 0 && recalled.contains(gen),
            LiveEntry::Streamed { .. } => false,
        }
    }
}

/// Why a replay was refused, recorded before the conflict copy is
/// materialized so an interrupted materialization resumes with the same
/// name instead of making a second copy.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refusal {
    pub reason: String,
    pub ts_unix: i64,
}

/// A dropped write whose content is partly gone: its manifest as it was
/// written, and the chunks the drop gave up. The copy is made from these: what
/// the store puts into the queued op has no chunk of a manifest whose list is
/// an object of its own, which the store cannot read.
///
/// (No hold on chunks comes from it. Before chunks are ever deleted from S3, those
/// of a big file's open one need a hold.)
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GivenUp {
    pub manifest: Vec<u8>,
    pub lost: Vec<ChunkHash>,
}

/// The `local` row of a [`GivenUp`].
#[derive(Serialize, Deserialize)]
enum GivenUpRow {
    /// Not looked for since the drop.
    Open(GivenUp),
    /// The queued op has the copy's manifest; `zeros` of it (`(offset, length)`)
    /// read as zeros.
    Settled {
        zeros: Vec<(u64, u64)>,
        written: GivenUp,
    },
}

/// A conflict copy with content that is gone ([`Meta::copies_with_zeros`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CopyWithZeros {
    pub ino: Ino,
    /// `(offset, length)` of what reads as zeros.
    pub zeros: Vec<(u64, u64)>,
    /// The write that it is a copy of. Nothing else names the missing chunks: kept as
    /// long as the copy exists, in case they turn up.
    pub written: GivenUp,
}

/// The `local` rows of [`Meta::copies_with_zeros`], by the copy's inode.
const COPY_ZEROS_PREFIX: &str = "copy_zeros/";

/// The `local` rows of [`Meta::set_replay_aside`].
pub(super) const SET_ASIDE_PREFIX: &str = "set_aside:";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct QueuedReplay {
    pub(super) rid: Rid,
    pub(super) op: MutateOp,
    pub(super) refused: Option<Refusal>,
    /// Plan 30 §M9: another node's op, stranded here as pre-S3 streamed
    /// speculation. Queued so reads of its keys wait until the successor
    /// (which re-ships it, or dedups its replay) settles it; a refusal
    /// makes no conflict copy (the op's own requester replays it).
    foreign: bool,
    /// A foreign entry's [`SpecKind::Streamed::source`]: the node whose
    /// unshipped journal it came from. `None` for every other entry.
    source: Option<u64>,
    /// Plan 30 §M11 phase 2b round 2: the delegation generation whose
    /// stream the op's reply named (a shadow accepted by a delegate);
    /// 0: the root's. Held from replay while that generation is live in
    /// the table — the delegate re-streams it to the successor root, or
    /// the generation ends — so a successor never executes it ahead of
    /// the delegate's earlier transactions (long-delegated seed 70075).
    gen: u64,
    /// A size-only `setattr` (the FUSE truncate path, `O_TRUNC`
    /// included): the manifest its inode had just before it, from the
    /// stranded row's before-image (see
    /// [`StrandedOp::conditional_truncate`]).
    truncate_base: Option<Vec<u8>>,
    /// Plan 30 §M14 phase 2: the op's fencing token: the replay carries
    /// it, and is rejected wherever a grant it names has ended.
    lock_tag: LockTag,
    /// Plan 30 §M11: the delegate-stream rows a deposed root's stranded
    /// transaction was ordered after — every row of another generation
    /// its journal held ahead of it, which the successor appends from
    /// the delegate's re-stream, not from this replay
    /// ([`stranded_local_deps`]). The replay carries them as `deps`.
    deps: Streams,
    /// Plan 43 C1-4: the class of the answer the entry stands for: a row
    /// the client was told is committed (`gated`) is queued only by an
    /// operator's abandon of its group; every other entry is the lone
    /// branch's. The simulation's oracle (I2 (b)) judges the former.
    class: RowCommit,
    /// Plan 46 M0.2 (R1): this entry is a placeholder, not a copy of an
    /// op: see [`AwaitRetry`]. Its `op` is inert and never executed.
    await_retry: Option<AwaitRetry>,
    /// The refusal is `repair drop-held`'s own (`refuse_queued_tx`): the
    /// rid's `Refused` row was journaled by the dropper, and is in the log
    /// only if that journal shipped. Every other refusal here is a
    /// sequencer's answer, journaled where it was given.
    dropped: bool,
    /// ADR-87: the op's client was answered by another sequencer (the entry
    /// was a shadow, or this node's own op adopted from a holder's stream).
    /// An `--fsync-mode s3` barrier waits for such an op's outcome in the
    /// log, and fails if its replay settles differently.
    acked: bool,
}

impl QueuedReplay {
    /// Whether its rid has this place in the queue ([`place_in_queue`]): not a refused
    /// one, a placeholder, or a copy from another node's stream. Those may stand
    /// beside the entry that runs.
    fn has_a_place(&self) -> bool {
        self.refused.is_none() && self.await_retry.is_none() && self.source.is_none()
    }

    /// The rule of `KV_UNDECIDED_REPLAY_COUNT`.
    fn is_undecided_own_change(&self) -> bool {
        undecided_own_change(
            self.gen,
            self.refused.is_some(),
            self.await_retry.is_some(),
            &self.op,
        )
    }
}

/// Whether a queued entry is a change of the root's own journal that waits to
/// run again: not one a live stream brings again (`gen`), nor a refused one,
/// nor the placeholder of another node's row an operator dropped, nor an op
/// that touches nothing.
fn undecided_own_change(gen: u64, refused: bool, placeholder: bool, op: &MutateOp) -> bool {
    if gen != 0 || refused || placeholder {
        return false;
    }
    let keys = TouchSet::from_op(op);
    !keys.dentries.is_empty() || !keys.inos.is_empty() || created_ino_of(op).is_some()
}

/// Plan 46 M0.2 (R1, the drop-held proposal's option B): what `repair
/// drop-held` leaves in the replay queue for another node's row whose
/// answer was never given. The row is rolled back and the op is *not*
/// queued again: its requester still holds the one copy that may execute
/// (its client entry retries by rid until its deadline), so a second
/// copy here would run twice. The placeholder keeps the row's *place* in
/// the queue, in journal order, with the keys it touched: the drain holds
/// every later entry on those keys behind it, an op arriving here on
/// them waits for it, and its requester's retry executes where the row
/// stood (`authority::core::replay`). A bound settles the rid when the
/// retry never comes (`Core::settle_await_retry`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitRetry {
    /// The dentries and inodes the dropped row touched.
    pub keys: TouchSet,
    /// When the row was dropped, in wall-clock ms (what `status.held`
    /// ages it by; the bound itself runs on the core's own clock).
    pub since_ms: i64,
}

/// Plan 43 C1-4: the operator abandoned the group of this member copy's
/// epoch (`LogRecord::GroupAbandoned`): no successor re-ships the row, so it
/// is queued for replay by its rid, as the lone branch would (the only way a
/// committed row is re-executed). `false`: nothing queued — the log carries
/// the rid already, or the row has no op to run.
pub(crate) fn queue_abandoned_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    row: &super::member::MemberTx,
) -> Result<bool, MetaError> {
    let op = match &row.op {
        Some(op) => Some(op.clone()),
        None => derive_replay_op(&row.tx.records),
    };
    let Some(op) = op else {
        return Ok(false);
    };
    let rid = rid_to_run_again(row.rid, &row.tx.records, row.tx.first)?;
    let in_log = tx
        .get(&meta.completed, rid.to_key())?
        .and_then(|v| {
            v.get(0..8)
                .map(|p| u64::from_be_bytes(p.try_into().expect("8 bytes")))
        })
        .is_some_and(|position| position == 0);
    if in_log {
        return Ok(false);
    }
    let key = next_spec_seq_tx(tx, &meta.local)?;
    let key = enqueue_replay_as_tx(
        tx,
        meta,
        key,
        rid,
        op,
        row.lock_tag.clone(),
        None,
        0,
        Streams::NONE,
        &[],
        false,
    )?;
    // (A copy: it may be of a tenure before others.)
    note_replay_origin_tx(tx, meta, key, (None, 0), &[])?;
    mark_queued_class_tx(tx, meta, key, row.class)?;
    Ok(true)
}

/// A stranded op waiting to be replayed by rid (plan 30 §M3a recovery
/// step 3). `queue_seq` identifies it for [`Meta::forget_replay`]/
/// [`Meta::mark_replay_refused`] and orders the queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StrandedOp {
    pub queue_seq: u64,
    pub rid: Rid,
    pub op: MutateOp,
    pub refused: Option<Refusal>,
    /// Plan 30 §M9: see `QueuedReplay::foreign`.
    pub foreign: bool,
    /// See `QueuedReplay::source`.
    pub source: Option<u64>,
    /// Plan 30 §M11 phase 2b round 2: see `QueuedReplay::gen`.
    pub gen: u64,
    /// Plan 30 §M14 phase 2: see `QueuedReplay::lock_tag`.
    pub lock_tag: LockTag,
    /// Plan 30 §M11: see `QueuedReplay::deps`.
    pub deps: Streams,
    /// See `QueuedReplay::truncate_base`.
    pub truncate_base: Option<Vec<u8>>,
    /// See `QueuedReplay::class`.
    pub class: RowCommit,
    /// See [`AwaitRetry`]: set for a placeholder, whose `op` is inert.
    pub await_retry: Option<AwaitRetry>,
    /// See `QueuedReplay::dropped`.
    pub dropped: bool,
    /// See `QueuedReplay::acked`.
    pub acked: bool,
}

impl StrandedOp {
    /// What to add to a line of a kept change if its program ran on another node than `here`:
    /// that node asked for it and may have died, or given it up with an error.
    pub fn asked_elsewhere(&self, here: crate::delegation::NodeId) -> String {
        match self.rid.node {
            node if node == here => String::new(),
            node => format!(". (The program ran on node {node} and may have got an error instead)"),
        }
    }

    /// Whether this entry is a placeholder ([`AwaitRetry`]): it holds a
    /// place in the queue, and has no op to execute.
    pub fn is_await_retry(&self) -> bool {
        self.await_retry.is_some()
    }

    /// [`QueuedReplay::is_undecided_own_change`].
    pub(crate) fn is_undecided_own_change(&self) -> bool {
        undecided_own_change(
            self.gen,
            self.refused.is_some(),
            self.await_retry.is_some(),
            &self.op,
        )
    }

    /// A size-only truncate as a base-checked commit: the manifest its
    /// inode had just before it (`truncate_base`) to the manifest it cut
    /// that to, at its size. The replay drain and the takeover gate send
    /// a truncate folded into the manifest commit queued after it this
    /// way, by its own rid (`authority::core::replay`): it lands where the
    /// file is still what it cut — or already the cut, which the commit
    /// check accepts as done (a predecessor's re-journaled backup tail
    /// carried it) — and is refused where another node wrote the file
    /// since, which it must never cut. The commit after it keeps the base
    /// it was composed on, the cut. `None` when the op is no truncate, the
    /// row had no before-image of the inode, or the truncate cut nothing
    /// (a truncate up: the commit composed on the uncut manifest).
    pub fn conditional_truncate(&self) -> Option<MutateOp> {
        let ino = size_only_truncate(&self.op)?;
        let MutateOp::Setattr {
            size: Some(size), ..
        } = &self.op
        else {
            return None;
        };
        let pre = self.truncate_base.as_ref()?;
        let cut = crate::replay::clip_manifest(pre, *size)?;
        Some(MutateOp::SetManifest {
            ino,
            base_manifest: Some(pre.clone()),
            manifest: cut,
            size: *size,
            mtime_ns: None,
            ctime_ns: None,
        })
    }
}

/// The sync after [`Meta::reship_at_takeover`]'s commit (a test can fail it).
fn reship_sync(meta: &Meta) -> Result<(), MetaError> {
    #[cfg(any(test, feature = "test-util"))]
    if FAIL_RESHIP_SYNC.with(|c| c.replace(false)) {
        return Err(MetaError::Io(std::io::Error::other(
            "injected re-ship sync fault (testing only)",
        )));
    }
    meta.sync()
}

#[cfg(any(test, feature = "test-util"))]
thread_local! {
    static FAIL_FWD_READ: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static FAIL_RESHIP_SYNC: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_STRAND_APPENDED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_RESHIP_BEFORE_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static FAIL_STRAND_AFTER_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DELAY_RESHIP_BEFORE_COMMIT_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Test hook: the next re-ship's transaction on this thread sleeps this many
/// real milliseconds just before it commits (a slow writer on a loaded host).
#[cfg(any(test, feature = "test-util"))]
pub fn delay_next_reship_before_commit_on_this_thread_for_tests(ms: u64) {
    DELAY_RESHIP_BEFORE_COMMIT_MS.with(|c| c.set(ms));
}

/// Fail the next `n` shadow installs of the stores on this thread
/// ([`Meta::install_shadow_answered`] and its kin) with an I/O error: the
/// requester's install of an op its sequencer accepted (ADR-88, DF2: the op
/// must wait for its row in the log, never be answered `EIO`).
#[cfg(any(test, feature = "test-util"))]
pub fn fail_shadow_installs_on_this_thread_for_tests(n: u32) {
    shadow_install_fault::LEFT.with(|c| c.set(n));
}

#[cfg(any(test, feature = "test-util"))]
mod shadow_install_fault {
    use crate::error::MetaError;
    thread_local! {
        pub(super) static LEFT: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    }

    pub(super) fn check() -> Result<(), MetaError> {
        LEFT.with(|c| {
            let n = c.get();
            if n == 0 {
                return Ok(());
            }
            c.set(n - 1);
            Err(MetaError::Io(std::io::Error::other(
                "injected shadow install fault",
            )))
        })
    }
}

/// Test hook: the next re-ship's transaction on this thread fails after the
/// tail and the own rows' re-append, just before it commits.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_next_reship_before_commit_on_this_thread_for_tests() {
    FAIL_RESHIP_BEFORE_COMMIT.with(|c| c.set(true));
}

/// Test hook: the next [`Meta::strand_appended_below`] on this thread fails
/// before it touches the store.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_next_strand_appended_on_this_thread_for_tests() {
    FAIL_STRAND_APPENDED.with(|c| c.set(true));
}

/// Test hook (b677): the next deposition strand on this thread fails right
/// after its transaction committed, before the sync: what it kept and sealed
/// stands, as after a crash in between.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_next_strand_after_commit_on_this_thread_for_tests() {
    FAIL_STRAND_AFTER_COMMIT.with(|c| c.set(true));
}

/// Test hook: the next sync after a re-ship's commit on this thread fails.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_next_reship_sync_on_this_thread_for_tests() {
    FAIL_RESHIP_SYNC.with(|c| c.set(true));
}

/// Test hook (ADR-87): the next `times` reads of [`Meta::forwarded_awaiting_log`]
/// on this thread fail.
#[cfg(any(test, feature = "test-util"))]
pub fn fail_forwarded_awaiting_log_on_this_thread_for_tests(times: u32) {
    FAIL_FWD_READ.with(|c| c.set(times));
}

/// The strand half of [`Meta::reship_at_takeover`] (see
/// [`Meta::strand_for_takeover_carrying`] for each field).
#[derive(Clone, Copy, Debug)]
pub struct StrandArgs<'a> {
    pub epoch: u64,
    pub own_gens: &'a [u64],
    pub abandoned: Option<u64>,
    pub carried: &'a HashSet<Rid>,
    pub proof: &'a OrphanProof,
    /// The records of the claim's own marker (`TailFollowsThrough` and the
    /// rest). The claimant never applies its own marker as a segment, so the
    /// member-copy rules every other replica runs there run here, in the
    /// re-ship's transaction ([`member_rules_tx`](super::member)): the copies
    /// of rows past a sealed `through`, and of the epochs a claim that carries
    /// no tail settles, neither stay nor hold their readers.
    pub marker: &'a [LogRecord],
    /// Per own generation the core holds as its delegate, the stream index
    /// from which a batch found a lost dependency (`DelegateState::lost_from`,
    /// in memory only). The re-append of this node's own rows in the same
    /// transaction halts at such a row. Read only with a tail and `own_gens`.
    pub own_lost_from: &'a BTreeMap<u64, u64>,
    /// The configuration version the re-appended own rows are stamped with, and the own
    /// appends on the root's group that the gate moves
    /// (this tenure's lease, `PendingClass::set(RowCommit::group(v,
    /// GroupOn::Root))`): the version of the journal they go back into, not
    /// of the group that committed them (plan 46 M1.1 step 5).
    pub reappend_version: u64,
}

/// The tail half of [`Meta::reship_at_takeover`]: the sealed tail of
/// `epoch` as this node holds it as the predecessor's backup, its
/// contiguous prefix reaching `through` (the sealer's hold, C1-4 D6), and
/// the member copy's configuration version.
#[derive(Clone, Copy, Debug)]
pub struct TailArgs {
    pub epoch: u64,
    pub through: u64,
    pub config_version: u64,
    /// The commit class the re-journaled rows carry (the successor's
    /// configuration); `None`: the default for an adopted tail
    /// ([`RowCommit::ROOT_GROUP`]).
    pub class: Option<RowCommit>,
}

/// The order in which the transactions of `tails` (of ascending epochs) are
/// re-journaled, as `(tail, transaction)`.
///
/// A later epoch's tail begins with what its holder re-shipped of the earlier
/// ones and the log still lacks. Where both have a transaction the later one says
/// where it goes: the earlier tail may lack rows by now, which belong before it (a
/// source leaves out what it holds as a delegate, a hole stands for what a member
/// copy does not keep). What only the earlier tail has goes in by its identity.
///
/// (A delegate's row that a later holder, the delegate itself, appended anew has an
/// identity in each epoch, and so two places. The first counts, since the second is
/// skipped by its rid: that is where it ran, and a holder runs nothing on the keys of
/// a stream that lives. Its first identity also says what goes before it: one that
/// stayed in the journal over a takeover has none of its own in the later tail.)
fn reship_order(tails: &[(TailArgs, Vec<crate::BackupTx>)]) -> Vec<(usize, usize)> {
    let ident = |ti: usize, i: usize| {
        let (t, txs) = &tails[ti];
        crate::store::member::tail_identity(&txs[i].records).unwrap_or((t.epoch, txs[i].first))
    };
    let mut in_stream: HashMap<(u64, u64), (u64, u64)> = HashMap::new();
    for (ti, (_, txs)) in tails.iter().enumerate() {
        for (i, bt) in txs.iter().enumerate() {
            if bt.origin.0 != 0 && !bt.records.is_empty() {
                let first = in_stream.entry(bt.origin).or_insert(ident(ti, i));
                *first = (*first).min(ident(ti, i));
            }
        }
    }
    let first_ident = |ti: usize, i: usize| {
        let origin = tails[ti].1[i].origin;
        in_stream.get(&origin).copied().unwrap_or(ident(ti, i))
    };
    let mut order: Vec<(usize, usize)> = Vec::new();
    for (ti, (t, txs)) in tails.iter().enumerate() {
        // (A hole, or a row past the hold, is not journaled and has no place.)
        let placed = |i: usize| !txs[i].records.is_empty() && txs[i].last <= t.through;
        let here: HashSet<(u64, u64)> = (0..txs.len())
            .filter(|i| placed(*i))
            .map(|i| ident(ti, i))
            .collect();
        let (both, only): (Vec<_>, Vec<_>) =
            (order.drain(..)).partition(|(tj, j)| here.contains(&ident(*tj, *j)));
        let mut both: HashMap<(u64, u64), Vec<(usize, usize)>> =
            both.into_iter().fold(HashMap::new(), |mut m, (tj, j)| {
                m.entry(ident(tj, j)).or_default().push((tj, j));
                m
            });
        let mut only = only.into_iter().peekable();
        for i in 0..txs.len() {
            if placed(i) {
                let from = first_ident(ti, i);
                while let Some(earlier) = only.next_if(|(tj, j)| first_ident(*tj, *j) < from) {
                    order.push(earlier);
                }
                order.extend(both.remove(&ident(ti, i)).unwrap_or_default());
            }
            order.push((ti, i));
        }
        order.extend(only);
    }
    order
}

/// The tail row re-journaled under an identity: its place and records.
type Rebuilt = ((u64, u64), Vec<LogRecord>);

/// A drop of a held change: the gate journals none.
fn is_drop(rec: &LogRecord) -> bool {
    matches!(rec, LogRecord::DropHeld { .. })
}

/// One step of the gate's re-ship ([`Meta::reship_plan_tx`]).
#[derive(Clone, Copy)]
enum ReshipStep {
    /// The transaction `.1` of the tail `.0`.
    Tail(usize, usize),
    /// `ReshipPlan::moved[.0]`.
    Own(usize),
}

/// This node's own append of a delegate's row, as its journal has it.
struct OwnAppend {
    /// Its identity, the journal that first held it, and its last seq there.
    ident: (u64, u64),
    ident_last: u64,
    /// The identity it has in the last tail that carries a copy of it, and its last seq
    /// there. Another one if the row stayed in the journal over a takeover without a
    /// tail: the next tenure's group then got it under that tenure's epoch.
    held_as: Option<((u64, u64), u64)>,
    /// The first and the last seq in this journal, and the epoch there.
    first: u64,
    last: u64,
    epoch: u64,
    origin: (u64, u64),
    /// What it rests on in other streams (ADR-55): it ships behind that.
    deps: crate::session::Position,
    class: RowCommit,
    /// The strand can take it out: its before-images are there.
    captured: bool,
    /// A group confirmed it, or nothing says that none did.
    confirmed: bool,
    records: Vec<LogRecord>,
}

/// Whether `a` and `b` are one transaction, but for the identity that a gate puts
/// before the records.
fn same_row(a: &[LogRecord], b: &[LogRecord]) -> bool {
    let row = |r: &&LogRecord| !matches!(r, LogRecord::TailOf { .. });
    a.iter().filter(row).eq(b.iter().filter(row))
}

fn note_other_content(report: &mut ReshipReport, (gen, idx): (u64, u64), epoch: u64, first: u64) {
    report.other_content += 1;
    tracing::error!(
        gen = %crate::delegation::GenLabel::of(gen),
        idx,
        epoch,
        first,
        "two copies of one position of a delegate's stream have different rows"
    );
}

fn note_left_ahead(report: &mut ReshipReport, epoch: u64, first: u64) {
    report.left_ahead += 1;
    tracing::error!(
        epoch,
        first,
        "a takeover could not keep the order of this node's own changes: the row and one it followed may reach the log in the wrong order"
    );
}

/// The epoch and the last seq that a row had in the journal which first held it, if
/// it was journaled again since.
pub(crate) fn named_last(records: &[LogRecord]) -> Option<(u64, u64)> {
    match records.first() {
        Some(LogRecord::TailOf { epoch, last, .. }) => Some((*epoch, *last)),
        _ => None,
    }
}

/// The identity of the row `bt` of the tail `t`: the journal that first held it.
fn ident_of(t: &TailArgs, bt: &crate::BackupTx) -> (u64, u64) {
    crate::store::member::tail_identity(&bt.records).unwrap_or((t.epoch, bt.first))
}

impl OwnAppend {
    fn is(&self, bt: &crate::BackupTx) -> bool {
        bt.origin == self.origin && same_row(&self.records, &bt.records)
    }

    fn diverged(&self, why: String) -> MetaError {
        MetaError::TailDiverged {
            prev: self.epoch,
            first: self.first,
            last: self.last,
            why,
        }
    }
}

/// What this node's journal has beside the tails ([`Meta::own_rows_tx`]). A place
/// `n + 1` is behind the `n`th row of [`reship_order`], place 0 is ahead of all.
#[derive(Default)]
struct OwnRows {
    /// In the order of the journal: each row, its place, and where the tails have it.
    rows: Vec<(OwnAppend, usize, Vec<usize>)>,
    /// The root's rows (first seq, place) that touch what a row of this node's own
    /// stream touched before them.
    crossed: Vec<(u64, usize)>,
}

/// The tails that a gate carried over, with the tenure of that gate: `epoch:` and the
/// tails ([`tails_text`]). One entry, the last gate's.
const KV_TAILS_CARRIED: &str = "tails_carried";

/// `tails` as [`KV_TAILS_CARRIED`] names them: each epoch and how far its tail goes.
fn tails_text(tails: &[TailArgs]) -> String {
    let one = |t: &TailArgs| format!("{}-{}", t.epoch, t.through);
    tails.iter().map(one).collect::<Vec<_>>().join(",")
}

/// What the gate journals, in order, and what happens to this node's own rows.
#[derive(Default)]
struct ReshipPlan {
    steps: Vec<ReshipStep>,
    /// The own appends that leave their place and are journaled again.
    moved: Vec<OwnAppend>,
    /// Those that go back to their stream (`Meta::reship_epochs_at_takeover`), as
    /// `(epoch, first)` of this journal.
    returned: HashSet<(u64, u64)>,
    /// The tails' transactions, `(tail, transaction)`, that are an own append, and
    /// whether that is one of `moved`.
    is_own: HashMap<(usize, usize), bool>,
    /// The tails' transactions that the log carries, judged before the strand and
    /// before the gate journals anything: either moves what that is judged by.
    in_log: HashSet<(usize, usize)>,
    /// The streams that go back, and from which index on: those asked for, and those
    /// that rest on one.
    back: BTreeMap<u64, u64>,
    /// The own committed rows past `through`, which no tail re-ships. A key is the
    /// tail's epoch and the first seq.
    gated_past: HashSet<(u64, u64)>,
    /// The own rows past `through` that nobody confirmed: replayed by rid.
    ungated_past: HashSet<(u64, u64)>,
}

impl ReshipPlan {
    /// The moved rows by their place in this journal: what the strand takes out
    /// without a copy.
    fn taken(&self) -> HashSet<(u64, u64)> {
        self.moved.iter().map(|o| (o.epoch, o.first)).collect()
    }
}

/// W6: a transaction of a sealed tail past the gate's `through` that the log
/// does not carry and no own journal row keeps (`ReshipReport::beyond_gap_live`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BeyondGapTx {
    pub epoch: u64,
    pub first: u64,
    pub last: u64,
    /// The rid of its `Completed` (else its `Refused`) record, if any.
    pub rid: Option<Rid>,
    /// The store's contiguous hold of the epoch reaches `last`
    /// ([`crate::store::backup::contiguous_hold`], which bridges no gap): a
    /// backup acknowledges what it holds so, so this row was acknowledged
    /// through this node.
    pub held: bool,
}

/// The code a settled op's refusal is journaled under (`Refused { rid,
/// ABANDONED_CODE }`): `ECANCELED`, which no mutation refuses with
/// otherwise (the authority's `ABANDONED_CODE` is this).
pub const ABANDONED_CODE: constellation_types::Code = constellation_types::Code::Canceled;

/// What [`Meta::reship_at_takeover`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReshipReport {
    pub stranded: Stranded,
    /// Plan 43 C3 item 3: this node's own delegate rows put back after the
    /// tail, verbatim under their `(gen, idx)`, in the transaction that
    /// stranded them (`StrandArgs::own_gens`).
    pub own_reappended: u64,
    /// The own generations a row of which did not go back (it and the rows
    /// after it are queued for replay by rid): marked durably in the same
    /// transaction (`Meta::deleg_claim_replayed`).
    pub own_halted_gens: BTreeSet<u64>,
    /// Tail transactions journaled.
    pub tail_applied: usize,
    /// Transactions past the sealed hold's contiguous prefix, not re-shipped:
    /// the sum of the classes below (`tail_beyond_gap_in_log`, `_fenced`,
    /// `_own_append`, `_done`, `beyond_gap_replayed` and `beyond_gap_live`).
    pub tail_beyond_gap: usize,
    /// W6 (a): of `tail_beyond_gap`, the log carries the row (its identity or
    /// its position, a `DropHeld` that retired it, or a re-ship of it whose
    /// outcome is here). Dropping it loses nothing.
    pub tail_beyond_gap_in_log: usize,
    /// W6: of `tail_beyond_gap`, a row that carries a `DropHeld` the log
    /// lacks (`tail_drop_fenced`'s rule): its dropper's undecided drop, which
    /// never happened.
    pub tail_beyond_gap_fenced: usize,
    /// W6: of `tail_beyond_gap`, this node's own append of a delegate's row
    /// (not behind a re-journaled row): it stays in the journal and ships by
    /// the ordinary path.
    pub tail_beyond_gap_own_append: usize,
    /// W6: of `tail_beyond_gap`, a row whose rid has an outcome of the same
    /// kind here and that no re-ship in the log proves carried
    /// (`tail_done`'s rule): counted apart, never taken for log-carried.
    pub tail_beyond_gap_done: usize,
    /// W6: of `tail_beyond_gap`, the rows nothing above shows to be carried:
    /// the core judges each against the extents its gate claimed
    /// (`Core::tail_reshipped`).
    pub beyond_gap_live: Vec<BeyondGapTx>,
    /// W6: of `tail_beyond_gap`, this node's own ungated rows the strand of
    /// the same transaction queued for replay by rid (the tail's copy must
    /// not ship too). Non-fatal in the core; the sim fails the seed unless
    /// the log ends up carrying the rid's outcome or the row.
    pub beyond_gap_replayed: Vec<BeyondGapTx>,
    /// W6: every transaction of the tails past its `through`, a hole
    /// included, as `(epoch, first, last)`: what is stored above the gate's
    /// reach, for the core's check that a claimed extent is backed by rows.
    pub beyond_gap_spans: Vec<(u64, u64, u64)>,
    /// Tripwire (S1 spec 4.3): of `tail_beyond_gap`, this node's own
    /// committed rows (`gen == 0`, gated) of a self-reclaimed tail. They were
    /// answered to their clients and are not re-shipped. Must be 0; behaviour
    /// is unchanged.
    pub tail_own_gated_beyond_gap: usize,
    /// Transactions whose rid already had an outcome here, skipped: the log
    /// carried the effect under another identity. Not a normal sight (the
    /// sim fails a seed for it under strict identity).
    pub tail_done: usize,
    /// Of `tail_done`: the outcome the rid has here is a refusal (a repair
    /// drop's, or an `Abandoned` settle's), not an execution.
    pub tail_done_refused: usize,
    /// Of `tail_done_refused`: the tail row executed (it carries the rid's
    /// `Completed`) and the refusal here is `ABANDONED_CODE`: the op both
    /// happened and was refused for good, a settle answered ahead of the
    /// tail's re-ship. A refusal over an executed row by a repair drop
    /// (`DropHeld`, ADR-59 part B) is designed and not counted here. The
    /// sim fails a seed that has one.
    pub tail_abandoned_over_executed: usize,
    /// ADR-51: transactions whose identity an earlier epoch's tail of the
    /// same takeover re-journaled already (a later epoch's union carries the
    /// re-ship of an earlier one's rows), skipped. Normal, and no outcome of
    /// a rid: not a `tail_done`.
    pub tail_dedup: usize,
    /// Transactions that are this node's own journal rows still (the same
    /// epoch and journal seq: a node reading its own sealed tail back),
    /// left as they are.
    pub tail_same_row: usize,
    /// This node's own appends of delegates' rows that were journaled again, to
    /// stay behind the rows before them.
    pub own_moved: usize,
    /// Of this node's own appends, those that no longer applied where the order puts
    /// them and that no group had confirmed: left out of the journal and kept as a
    /// copy of their stream, which its delegate sends again.
    pub own_returned: usize,
    /// Positions of a delegate's stream of which this journal and the tails have
    /// different rows. Must be 0.
    pub other_content: usize,
    /// Own rows that this gate left ahead of rows they followed, which it journaled
    /// again: the log may have the two in the wrong order. Must stay 0.
    pub left_ahead: usize,
    /// This tenure had carried the same tails over before: the gate cleared the stored
    /// ones and did nothing else, neither the strand (ADR-138).
    pub carried_before: bool,
    /// ADR-59 part B (D2): transactions a `DropHeld` of the log retired
    /// (the drop rolled them back; a member's late copy of one is skipped,
    /// never re-shipped). Normal after a drop: no failure.
    pub tail_retired: usize,
    /// ADR-59 part B (D2): transactions that carry a `DropHeld` the log does
    /// not: their dropper lost the lease before the record shipped, so the
    /// drop never happened (the rows it named re-ship as the acknowledged
    /// rows they are). Normal after a deposed dropper: no failure.
    pub tail_drop_fenced: usize,
    /// ADR-59: transactions whose identity the applied log carries (a tenure
    /// shipped them ahead of a row it held, and the member's copy outlived
    /// the epoch), skipped.
    pub tail_in_log: usize,
    /// Rows kept as a member copy of the tail's epoch.
    pub tail_moved: usize,
    /// How long the store's writer lock was held (the transaction's open
    /// to its commit), in milliseconds: the takeover's stall of every
    /// other writer (c3-spec `reship.duration_ms_max`).
    pub hold_ms: u64,
    /// The commit stood, but the `fsync` that follows it (the member
    /// copy's) failed: logged here, counted by the caller. The rows are in
    /// the store; only a power loss before the next sync could drop them.
    pub sync_failed: bool,
}

#[derive(Default)]
struct StrandPart {
    stranded: Stranded,
    orphan_cuts: Vec<(u64, u64)>,
    work: bool,
    /// The generations this strand ended at the gate (marked,
    /// [`Meta::deleg_ended_at_gate`]).
    ended: Vec<u64>,
    /// [`OwnMarkers::last_first`].
    first_marker: Option<bool>,
    /// What this node's own earlier markers did to its member copies.
    member: super::member::MemberOutcome,
    left_queue: Vec<LeftQueue>,
}

/// One of this node's own journal transactions as the delegate of a
/// generation, read before the takeover's strand takes it out
/// ([`Meta::own_delegate_rows_tx`]).
struct OwnRow {
    origin: (u64, u64),
    records: Vec<LogRecord>,
    deps: crate::session::Position,
}

/// What a stranding pass rolled back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Stranded {
    /// Shadows rolled back and queued for replay by rid.
    pub shadows: usize,
    /// Hints rolled back and dropped (an `EEXIST` answer has nothing to
    /// replay; the entry it described never reached the log).
    pub hints: usize,
    /// Plan 30 §M3b: this node's own unshipped transactions rolled back
    /// (their journal rows deleted) and queued for replay by rid — a
    /// deposed holder's journal.
    pub locals: usize,
    /// Plan 43 C1-4: this node's own committed (gated) unshipped
    /// transactions, rolled back and moved to the member copy of their
    /// epoch instead of queued for replay (a deposed group tenure replays
    /// nothing it was told is committed). Not in `locals`.
    pub member_copied: usize,
    /// b677: the highest epoch of the rows `member_copied` counts (0: none).
    /// A deposition strand that kept rows of epoch `e` in the member copy
    /// ends that tenure for good (`strand_deposed_with` seals it).
    pub member_copied_epoch: u64,
    /// Plan 43 C1-4: committed requester and subscriber entries a
    /// takeover gate took out because the tail it re-applies carries their
    /// rows; rolled back, not queued. Not in `shadows`/`hints`.
    pub superseded: usize,
    /// Plan 43 C1-4: of `shadows`/`hints`, the entries the holder had
    /// answered or streamed as committed — rolled back only by an operator's
    /// abandon of the group (`speculation.committed_rolled_back`).
    pub committed_rolled_back: usize,
    /// Plan 43 C1-4: gated rows of the root's own journal a deposition
    /// queued for replay (must stay 0; also in `locals`).
    pub gated_queued: usize,
    /// Plan 43 C2 (§3.8): a delegate's gated (uncommitted) rows past the cut
    /// of the generation a recall ended, rolled back and dropped instead of
    /// queued for replay (`speculation.deleg_dropped`). Not in `locals`.
    pub deleg_dropped: usize,
    /// Plan 46 M1.2 step 7 (c3-spec §6.1): a delegate's row this node
    /// appended as the root, rolled back by a deposition and kept as a member
    /// copy of its generation (`backup_tail[DELEG_BACKUP_BASE + gen]`), never
    /// queued. Not in `locals`.
    pub deleg_member_copied: usize,
    /// Plan 46 M1.2 step 14: a root's append of a delegate's row (`gen` !=
    /// 0, `JournalTx::appended`) that a pass queued for replay. Must stay 0:
    /// an appended row is dropped or kept as a member copy, never replayed
    /// (a debug build asserts).
    pub deleg_append_queued: usize,
    /// The takeover gate's pass dropped an own `Archive` row of an older
    /// epoch that the log does not carry: it was never committed nor
    /// answered, so it is neither kept as a member copy nor queued (the
    /// requester retries by rid). Not in `locals`, not in
    /// `committed_rolled_back`. A row whose op the replay queue still has is
    /// not one of these, it counts in `locals`, and so does one that changes nothing for a
    /// program (the end of a delegation). Nor is one that the queue has forgotten
    /// (`answered_lost`).
    pub archive_dropped: usize,
    /// A change that a client was told of, or may have been, left the journal and does not
    /// run again: it is lost. One that ran from the replay queue in a tenure that ended
    /// before the upload ([`local::JournalTx::left_queue`]), if this node itself claims
    /// next: after another node's claim it goes with the member copy, uncounted. Or one answered from this disk
    /// alone of which nothing says how to run it again, which cannot arise: every record
    /// that changes something does ([`runs_again`]).
    pub answered_lost: usize,
}

impl Stranded {
    pub fn any(&self) -> bool {
        self.shadows
            + self.hints
            + self.locals
            + self.member_copied
            + self.deleg_member_copied
            + self.superseded
            + self.deleg_dropped
            + self.archive_dropped
            + self.answered_lost
            > 0
    }

    /// Entries rolled back, of any kind.
    pub fn total(&self) -> usize {
        self.shadows
            + self.hints
            + self.locals
            + self.member_copied
            + self.superseded
            + self.deleg_dropped
            + self.archive_dropped
            + self.answered_lost
    }
}

impl std::ops::AddAssign for Stranded {
    fn add_assign(&mut self, other: Self) {
        self.shadows += other.shadows;
        self.hints += other.hints;
        self.locals += other.locals;
        self.member_copied += other.member_copied;
        self.superseded += other.superseded;
        self.committed_rolled_back += other.committed_rolled_back;
        self.gated_queued += other.gated_queued;
        self.deleg_dropped += other.deleg_dropped;
        self.deleg_member_copied += other.deleg_member_copied;
        self.deleg_append_queued += other.deleg_append_queued;
        self.archive_dropped += other.archive_dropped;
        self.answered_lost += other.answered_lost;
        self.member_copied_epoch = self.member_copied_epoch.max(other.member_copied_epoch);
    }
}

/// ADR-43 (orphan grants): what a takeover's epoch marker proves about the
/// grants the log will never carry ([`Meta::orphaned_tx`]). `upto`: the
/// operator abandoned the root group of that epoch (`GroupAbandoned { gen:
/// 0 }`), so nothing of it or of an older epoch that the log does not carry
/// yet will ever be shipped. `no_tail`: the claimant re-ships nothing of the
/// epoch it took over (`TailFollowsThrough { prev_epoch, through: 0 }`, and
/// no tail announced besides): that epoch's journal was held by no group
/// member past what the log carries (a lone root's, or a sealed hold that
/// reached nothing), its later segments are fenced, and no later tenure
/// re-ships it (a successor re-ships its own predecessor's tail only). Only
/// that epoch: an older one's committed rows may still ride a tail a later
/// claim fetches (plan 43 D2), and its marker said what it carried then.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OrphanProof {
    pub upto: Option<u64>,
    /// ADR-51: the `through_known` of the abandon record that named `upto`
    /// (the highest journal seq of the group the claimant carried): a copy
    /// at or below it is in the carried tail and retires on carry.
    pub upto_through: u64,
    pub no_tail: Option<u64>,
}

impl OrphanProof {
    /// What the marker records `records` prove.
    pub fn of(records: &[LogRecord]) -> Self {
        let (upto, upto_through) = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::GroupAbandoned {
                    epoch,
                    gen: 0,
                    through_known,
                } => Some((*epoch, *through_known)),
                _ => None,
            })
            .max()
            .map_or((None, 0), |(e, t)| (Some(e), t));
        let tail = records.iter().any(|rec| {
            matches!(
                rec,
                LogRecord::TailFollows { .. } | LogRecord::TailFollowsThrough { through: 1.., .. }
            )
        });
        let no_tail = if tail {
            None
        } else {
            records.iter().find_map(|rec| match rec {
                LogRecord::TailFollowsThrough {
                    prev_epoch,
                    through: 0,
                } => Some(*prev_epoch),
                _ => None,
            })
        };
        OrphanProof {
            upto,
            upto_through,
            no_tail,
        }
    }

    /// Whether it proves nothing.
    pub fn is_empty(&self) -> bool {
        self.upto.is_none() && self.no_tail.is_none()
    }

    /// Whether it covers grants minted in epoch `e` (never the old mint's 0).
    pub fn covers(&self, e: u64) -> bool {
        e != 0 && (self.upto.is_some_and(|u| e <= u) || self.no_tail == Some(e))
    }
}

/// `local["own_marker:{seq}"]`: a marker of this node's own, at `seq` of the log,
/// that this replica has not applied yet ([`Meta::apply_own_markers_tx`]).
const OWN_MARKER: &str = "own_marker:";

#[derive(Serialize, Deserialize)]
struct OwnMarker {
    seq: u64,
    pos: JournalPos,
    /// The first segment of its epoch.
    first: bool,
    records: Vec<LogRecord>,
}

/// This node's own marker `records` is segment `seq` of the log, which brings
/// it to `pos`: keep it until this replica applies it. Before the position moves.
pub(crate) fn keep_own_marker_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    seq: u64,
    pos: JournalPos,
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let applied = crate::store::applied_pos_at(&*tx, &meta.local)?.map(|p| p.epoch);
    let first = applied.is_none_or(|e| e < pos.epoch);
    // (One of an older epoch is fenced at every replica.)
    if first || applied == Some(pos.epoch) {
        let marker = OwnMarker {
            seq,
            pos,
            first,
            records: records.to_vec(),
        };
        let key = format!("{OWN_MARKER}{seq:020}");
        tx.insert(&meta.local, key, postcard::to_allocvec(&marker)?);
    }
    Ok(())
}

/// Whether a marker of this node's own waits to be applied here.
pub(super) fn keeps_own_marker(r: &impl Readable, meta: &Meta) -> Result<bool, MetaError> {
    let first = r.prefix(&meta.local, OWN_MARKER.as_bytes()).next();
    Ok(first.map(|guard| guard.into_inner()).transpose()?.is_some())
}

/// A log segment as a replica applies it.
struct Segment<'a> {
    seq: u64,
    epoch: u64,
    through: u64,
    rows: &'a [u64],
    origins: &'a [(u64, u64)],
    records: &'a [LogRecord],
    pending: &'a TouchSet,
    /// The journal position applied before it.
    prev_applied: Option<JournalPos>,
    first_of_epoch: bool,
    /// This node shipped it: `rows` are seqs of its own journal.
    own: bool,
}

/// What applying segments did, for the caller to tell once it has committed.
#[derive(Default)]
pub(crate) struct AppliedPart {
    done: SegmentApplied,
    /// The generations a marker ended, each with its cut.
    orphan_cuts: Vec<(u64, u64)>,
    /// This node's own rows the segments carried.
    own_seqs: Vec<u64>,
}

impl std::ops::AddAssign for AppliedPart {
    fn add_assign(&mut self, other: Self) {
        self.done.skipped += other.done.skipped;
        self.done.stranded += other.done.stranded;
        self.done.retired += other.done.retired;
        self.done.member += other.done.member;
        self.done.inserted_before_local |= other.done.inserted_before_local;
        self.orphan_cuts.extend(other.orphan_cuts);
        self.own_seqs.extend(other.own_seqs);
    }
}

/// What [`Meta::apply_own_markers_tx`] found and did.
#[derive(Default)]
pub(crate) struct OwnMarkers {
    any: bool,
    /// Whether the marker it left to the gate is the first segment of its
    /// epoch (`None`: it left none).
    last_first: Option<bool>,
    part: AppliedPart,
}

/// What [`strand_local_tx`] did with a transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stranding {
    /// Its op (if any) was queued for replay, or is still in the queue.
    Queued,
    /// A gated row, moved to the member copy of its epoch (the epoch).
    Member(u64),
    /// Plan 46 M1.2 step 7: a delegate's row this root appended, moved to
    /// the member copy of its generation (`Stranded::deleg_member_copied`).
    DelegMember,
    /// A root's append of a delegate's row queued for replay
    /// (`Stranded::deleg_append_queued`; cannot arise).
    AppendQueued,
    /// A gated row queued for replay in a pass that must not (counted,
    /// `Stranded::gated_queued`; a debug build asserts).
    GatedQueued,
    /// Plan 43 C2 (§3.8): a delegate's gated row past its generation's cut,
    /// rolled back and not queued (`Stranded::deleg_dropped`).
    Dropped,
    /// The takeover gate dropped an own `Archive` row of an older epoch the
    /// log does not carry (`Stranded::archive_dropped`).
    ArchiveDropped,
    /// A change that was answered, or may have been, and does not run again
    /// (`Stranded::answered_lost`).
    AnsweredLost,
}

/// Plan 43 C1-4: how a stranding pass treats the committed work it meets.
#[derive(Clone, Copy)]
struct Strand<'a> {
    /// A gated (committed) unshipped `Local` row of the root's own
    /// journal (`gen` 0) goes to the member copy of its epoch, never to the
    /// replay queue: its client was told it is committed, and the successor
    /// re-ships it from the group.
    member: bool,
    /// Entries (by `spec_seq`) rolled back and not queued: committed
    /// entries a takeover gate's tail re-applies.
    quiet: Option<&'a HashSet<u64>>,
    /// Plan 43 C2 (§3.8): the pass is a generation's recall. A delegate's
    /// gated row (`gen` != 0) past the cut is dropped, not replayed: its
    /// client was never answered (the answer waits for the row's commit),
    /// so it retries by rid at the generation's new owner. One that may have been
    /// answered (`may_be_answered_tx`) and an ungated (`Lone`)
    /// row, which was answered on the delegate's disk alone, are replayed.
    recall: bool,
    /// An operator gave rows up with that end.
    given_up: bool,
    /// Per ended generation, its first row that rests on a lost one of another stream
    /// (`first_without_cause_tx`).
    lost_from: Option<&'a HashMap<u64, u64>>,
    /// A committed row the pass moves to the member copy (or a delegate row
    /// this root appended, to its generation's) holds reads of its keys
    /// until the log carries it again (ADR-57, `Meta::hold_row_tx`): a
    /// segment's apply, a deposition's recovery, the rebuild from the log
    /// and the takeover gate (whose tail re-apply releases the rows it
    /// carries, in the same transaction). Not a recall: the rows it drops
    /// were never acknowledged.
    hold: bool,
    /// Each stranded transaction's `deps` (by journal seq), taken from the
    /// intact journal before the pass strands anything: a pass that
    /// strands every row, oldest first, has deleted the rows ahead of a
    /// transaction by the time it is examined, and
    /// [`stranded_local_deps`] would find none. `None`: read the journal
    /// as it stands.
    deps_of: Option<&'a HashMap<u64, Streams>>,
    /// Seed 2560: this `Local` row is a root's append of a delegate's row
    /// whose outcome a segment of a later tenure carries under another
    /// identity ([`superseded_root_appends_tx`]): rolled back like any
    /// stranded row, then dropped. Or (not an append) this node's own stream
    /// row at a position a `DropHeld` of the log fills: dropped the same way. Set per row by `redo_row_tx` for a
    /// `Local` entry of the pass's `quiet` set.
    superseded: bool,
    /// The pass is the claimant's own takeover gate at this epoch, after its
    /// marker landed (`strand_part_tx`): an own `Archive` row of an older
    /// epoch that the log does not carry is dropped, not kept (see
    /// [`strand_local_tx`]). `None` for every other pass. With it, where such rows go
    /// whose change the replay queue had forgotten ([`Meta::note_lost_tx`]).
    gate: Option<(u64, &'a RefCell<Vec<LeftQueue>>)>,
    /// ADR-59: collects the `spec_seq`s of this node's own transactions
    /// that the pass redid in place (they stood) but one of whose records
    /// applied as a skip. Its effect then differs from the one the
    /// transaction had: `repair drop-held` strands it as well.
    redo_skipped: Option<&'a RefCell<Vec<u64>>>,
}

impl Strand<'static> {
    /// Today's stranding: everything stranded is queued for replay.
    const PLAIN: Strand<'static> = Strand {
        member: false,
        quiet: None,
        recall: false,
        given_up: false,
        hold: false,
        deps_of: None,
        superseded: false,
        lost_from: None,
        gate: None,
        redo_skipped: None,
    };
}

/// An own row that the gate dropped although no queue has its change any more
/// ([`local::JournalTx::left_queue`]).
struct LeftQueue {
    rid: Rid,
    place: (u64, u64),
    paths: Option<Vec<String>>,
    records: Vec<LogRecord>,
}

/// What [`Meta::apply_segment`] did besides applying the records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SegmentApplied {
    /// Records skipped (pending-journal conflict or a replay cascade).
    pub skipped: usize,
    /// Speculation this segment stranded before it was applied.
    pub stranded: Stranded,
    /// Outstanding entries this segment retired.
    pub retired: usize,
    /// Plan 43 C1-4: what the segment did to this node's member copies.
    pub member: super::member::MemberOutcome,
    /// Plan 30 §M3b: the segment was inserted before this node's own
    /// outstanding `Local` transactions (rolled back, applied, redone).
    pub inserted_before_local: bool,
}

/// Status counts: outstanding speculative entries and queued replays.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpeculationCounts {
    /// Outstanding shadows and hints (requester speculation).
    pub outstanding: u64,
    pub pending_replay: u64,
    /// Plan 30 §M3b: this node's own captured, unshipped transactions.
    pub local: u64,
}

// -------------------------------------------------------------- capture

/// The capture context `ns::Dirty::capturing` carries: the first
/// before-image of every `ns` key written while it is in use. A
/// `RefCell` because `Dirty` is `Copy` and is handed down every write
/// helper by value; it never crosses threads (one fjall transaction,
/// one call stack).
#[derive(Default)]
pub(crate) struct Capture {
    inner: RefCell<CaptureBuf>,
}

#[derive(Default)]
struct CaptureBuf {
    seen: HashSet<Vec<u8>>,
    before: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// ADR-59: per written key, what the transaction merged into it, or
    /// `None` once any write of it was exclusive.
    merged: HashMap<Vec<u8>, Option<MergeEntry>>,
}

/// What a finished [`Capture`] hands to the speculation row.
#[derive(Default)]
pub(crate) struct Captured {
    pub before: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub merge: Vec<(Vec<u8>, MergeEntry)>,
}

impl Capture {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn has_seen(&self, key: &[u8]) -> bool {
        self.inner.borrow().seen.contains(key)
    }

    /// The value of `key` before its first write. `None`: not written.
    pub(crate) fn before(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        let buf = self.inner.borrow();
        let row = buf.before.iter().find(|(written, _)| written == key);
        row.map(|(_, before)| before.clone())
    }

    /// The keys written so far.
    pub(crate) fn written_keys(&self) -> Vec<Vec<u8>> {
        let buf = self.inner.borrow();
        buf.before.iter().map(|(key, _)| key.clone()).collect()
    }

    /// Record `key`'s value before the first write to it under this
    /// context. Later writes to the same key are covered by the first
    /// before-image: restoring it undoes all of them at once.
    pub(crate) fn note_before(&self, key: &[u8], before: Option<Vec<u8>>) {
        let mut buf = self.inner.borrow_mut();
        if buf.seen.insert(key.to_vec()) {
            buf.before.push((key.to_vec(), before));
        }
    }

    /// ADR-59: note one write of `key`, `mode` being what it merges
    /// (`None`: an exclusive write). A key is a merge only while every
    /// write of it so far was one.
    pub(crate) fn note_write(&self, key: &[u8], mode: Option<MergeEntry>) {
        let mut buf = self.inner.borrow_mut();
        match buf.merged.get_mut(key) {
            Some(slot) => {
                *slot = match (*slot, mode) {
                    (Some(a), Some(b)) => a.combine(b),
                    _ => None,
                }
            }
            None => {
                buf.merged.insert(key.to_vec(), mode);
            }
        }
    }

    pub(crate) fn finish(self) -> Captured {
        let buf = self.inner.into_inner();
        let mut merge: Vec<(Vec<u8>, MergeEntry)> = buf
            .merged
            .into_iter()
            .filter_map(|(k, m)| m.map(|m| (k, m)))
            .collect();
        merge.sort_by(|a, b| a.0.cmp(&b.0));
        #[cfg(debug_assertions)]
        for (key, entry) in &merge {
            match (keys::Key::parse(key), entry) {
                (Ok(keys::Key::Inode { .. }), MergeEntry::Inode(_)) => {}
                (Ok(keys::Key::Dentry { .. }), MergeEntry::Copy { .. }) => {}
                _ => {
                    panic!("a merge of {key:?} is neither a directory's inode nor its dentry copy")
                }
            }
        }
        Captured {
            before: buf.before,
            merge,
        }
    }
}

// ------------------------------------------------------------- key/rows

/// `local` kv prefix of ADR-87's divergence records: `fwd_diverged/` ++ ino
/// (16 hex digits) -> `Rid::to_key()`.
const FWD_DIVERGED_PREFIX: &str = "fwd_diverged/";

pub(crate) fn fwd_diverged_key(ino: Ino) -> Vec<u8> {
    format!("{FWD_DIVERGED_PREFIX}{ino:016x}").into_bytes()
}

fn seq_key(seq: u64) -> Vec<u8> {
    seq.to_be_bytes().to_vec()
}

fn decode_seq(k: &[u8]) -> Result<u64, MetaError> {
    let bytes: [u8; 8] = k
        .try_into()
        .map_err(|_| MetaError::Invalid("speculation log key".into()))?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn next_spec_seq_tx(
    tx: &mut SingleWriterWriteTx,
    local: &SingleWriterTxKeyspace,
) -> Result<u64, MetaError> {
    let key = KV_NEXT_SPEC_SEQ.as_bytes();
    let next = match tx.get(local, key)? {
        Some(v) => decode_seq(&v)?,
        None => 1,
    };
    tx.insert(local, key.to_vec(), (next + 1).to_be_bytes().to_vec());
    Ok(next)
}

/// Every outstanding entry: shadows and hints from `spec_live`, `Local`
/// transactions from `journal_tx`. Plan 30 §M3b cost: two counter reads
/// when there is none (every follower between forwards, every tailed
/// segment on it), and otherwise proportional to what is outstanding —
/// both scans start at their floors, past the retired history.
fn read_live(r: &impl Readable, meta: &Meta) -> Result<Vec<(u64, LiveEntry)>, MetaError> {
    live_scan::note_read_live();
    let mut out = live_non_local_uncounted_call(r, meta)?;
    out.extend(live_local(r, meta)?);
    Ok(out)
}

/// The own `Local` transactions of [`read_live`] (the tail of its result).
fn live_local(r: &impl Readable, meta: &Meta) -> Result<Vec<(u64, LiveEntry)>, MetaError> {
    let mut out = Vec::new();
    if counter_get(r, &meta.local, KV_LOCAL_SPEC_COUNT)? == 0 {
        return Ok(out);
    }
    for (first, row) in local::read_journal_tx_heads(r, meta)? {
        if let Some(seq) = row.spec_seq {
            out.push((
                seq,
                LiveEntry::Local {
                    first,
                    epoch: row.epoch,
                    gen: row.gen,
                    appended: row.appended,
                },
            ));
        }
    }
    live_scan::note_decoded(out.len());
    Ok(out)
}

/// The next open's look at the live table and its counter.
pub(crate) fn probe_live(r: &impl Readable, meta: &Meta) -> Result<(), MetaError> {
    live_non_local_uncounted_call(r, meta).map(drop)
}

/// This node's own changes that a holder streamed back to it: the place of each in
/// the queue, its rid and its op.
pub(crate) fn own_streamed(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, Rid, MutateOp)>, MetaError> {
    let mut out = Vec::new();
    for (seq, entry) in live_non_local(r, meta)? {
        if !matches!(entry, LiveEntry::Streamed { .. }) {
            continue;
        }
        let Some(v) = r.get(&meta.spec, seq_key(seq))? else {
            continue;
        };
        let row: SpecRow = crate::record::from_bytes_exact(&v)?;
        if let SpecKind::Streamed {
            own: Some((rid, op, _)),
            ..
        } = row.kind
        {
            out.push((row.origin, rid, op));
        }
    }
    Ok(out)
}

/// The outstanding shadows, hints and streamed transactions (`spec_live`,
/// normally empty): one counter read when there are none, and never a
/// scan of this node's own `Local` backlog.
fn live_non_local(r: &impl Readable, meta: &Meta) -> Result<Vec<(u64, LiveEntry)>, MetaError> {
    live_scan::note_read_live();
    live_non_local_uncounted_call(r, meta)
}

/// [`live_non_local`]'s scan, without counting a call (`read_live` counts
/// its own).
fn live_non_local_uncounted_call(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<(u64, LiveEntry)>, MetaError> {
    let mut out = Vec::new();
    if counter_get(r, &meta.local, KV_SPEC_LIVE_COUNT)? == 0 {
        return Ok(out);
    }
    let floor = counter_get(r, &meta.local, KV_SPEC_FLOOR)?;
    for guard in r.range(&meta.spec_live, seq_key(floor)..) {
        let (k, v) = guard.into_inner()?;
        out.push((decode_seq(&k)?, crate::record::from_bytes_exact(&v)?));
    }
    live_scan::note_decoded(out.len());
    Ok(out)
}

/// One `StreamAhead` install transaction's view of the outstanding
/// entries (O1): `spec_live` read once, this node's own `Local` rows read
/// only if a helper needs them. A helper that is handed it sees exactly
/// what its own [`read_live`] would see at that point of the transaction,
/// provided the snapshot is read again after every step that writes
/// `spec_live` or the journal tx heads; debug builds check that at each
/// use ([`Self::check`]).
struct LiveSnap {
    non_local: Vec<(u64, LiveEntry)>,
    local: Option<Vec<(u64, LiveEntry)>>,
}

impl LiveSnap {
    fn read(r: &impl Readable, meta: &Meta) -> Result<Self, MetaError> {
        live_scan::note_read_live();
        Ok(Self {
            non_local: live_non_local_uncounted_call(r, meta)?,
            local: None,
        })
    }

    /// What [`read_live`] returns, as a map; reads the `Local` rows the
    /// first time.
    fn map(
        &mut self,
        r: &impl Readable,
        meta: &Meta,
    ) -> Result<HashMap<u64, LiveEntry>, MetaError> {
        if self.local.is_none() {
            self.local = Some(live_local(r, meta)?);
        }
        let local = self.local.iter().flatten();
        Ok(self.non_local.iter().chain(local).copied().collect())
    }

    /// Debug builds: the snapshot equals a fresh read at this point.
    fn check(&self, r: &impl Readable, meta: &Meta, site: &str) {
        #[cfg(debug_assertions)]
        {
            let _quiet = live_scan::Quiet::new();
            let fresh = live_non_local_uncounted_call(r, meta).expect("cross-check read");
            assert_eq!(
                self.non_local, fresh,
                "shared live snapshot diverged from a fresh read_live at {site}"
            );
            if let Some(local) = &self.local {
                let fresh = live_local(r, meta).expect("cross-check read");
                assert_eq!(
                    local, &fresh,
                    "shared live snapshot (Local rows) diverged from a fresh read_live at {site}"
                );
            }
        }
        #[cfg(not(debug_assertions))]
        let _ = (r, meta, site);
    }
}

/// Test-only counters of the live scans (`read_fault`'s pattern): how many
/// times a scan of the outstanding entries started, and how many entries
/// it decoded, on this thread.
#[cfg(any(test, feature = "test-util"))]
pub(crate) mod live_scan {
    use std::cell::Cell;

    thread_local! {
        static CALLS: Cell<u64> = const { Cell::new(0) };
        static DECODED: Cell<u64> = const { Cell::new(0) };
        static QUIET: Cell<bool> = const { Cell::new(false) };
    }

    pub(crate) fn note_read_live() {
        if !QUIET.with(Cell::get) {
            CALLS.with(|c| c.set(c.get() + 1));
        }
    }

    pub(crate) fn note_decoded(n: usize) {
        if !QUIET.with(Cell::get) {
            DECODED.with(|c| c.set(c.get() + n as u64));
        }
    }

    /// `(scans started, entries decoded)` on this thread since its start.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn totals() -> (u64, u64) {
        (CALLS.with(Cell::get), DECODED.with(Cell::get))
    }

    /// Keeps the debug cross-check's own reads out of the counters.
    #[cfg(debug_assertions)]
    pub(crate) struct Quiet(bool);

    #[cfg(debug_assertions)]
    impl Quiet {
        pub(crate) fn new() -> Self {
            Self(QUIET.with(|q| q.replace(true)))
        }
    }

    #[cfg(debug_assertions)]
    impl Drop for Quiet {
        fn drop(&mut self) {
            QUIET.with(|q| q.set(self.0));
        }
    }
}

#[cfg(not(any(test, feature = "test-util")))]
mod live_scan {
    pub(super) fn note_read_live() {}
    pub(super) fn note_decoded(_: usize) {}
    #[cfg(debug_assertions)]
    pub(super) struct Quiet;
    #[cfg(debug_assertions)]
    impl Quiet {
        pub(super) fn new() -> Self {
            Self
        }
    }
}

/// Plan 30 §M9: the live `Streamed` entry whose records complete `rid`,
/// if any.
fn streamed_entry_completing(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<u64>, MetaError> {
    streamed_entry_with(
        r,
        meta,
        |rec| matches!(rec, LogRecord::Completed { rid: c } if *c == rid),
    )
}

/// Plan 30 §M6/§M9: the live `Streamed` entry carrying `rid`'s journaled
/// refusal (`Refused { rid }`), if any: its spec seq.
fn streamed_entry_refusing(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<u64>, MetaError> {
    streamed_entry_with(
        r,
        meta,
        |rec| matches!(rec, LogRecord::Refused { rid: c, .. } if *c == rid),
    )
}

/// Whether any live speculation (a shadow, a streamed transaction, a
/// hint, this node's own unretired work) touches a key of `touches`.
fn live_speculation_touches(
    r: &impl Readable,
    meta: &Meta,
    touches: &TouchSet,
) -> Result<bool, MetaError> {
    for (seq, _) in read_live(r, meta)? {
        if let Some(v) = r.get(&meta.spec, seq_key(seq))? {
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            let mut theirs = TouchSet::from_records(row.records.iter());
            // The inodes it changed but names no record by (plan 45
            // review of the follow-ups): a shadowed `unlink a` whose
            // inode the holder had linked to `b` meanwhile orphans the
            // inode here; a hint `Create { b, X }` installed over that
            // wrote a fresh `X` (size 0, no manifest) that reads of `b`
            // were answered from.
            captured_files(&row, &mut theirs);
            if theirs.dentries.iter().any(|d| touches.dentries.contains(d))
                || theirs.inos.iter().any(|i| touches.inos.contains(i))
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// Whether a hint's entry (`Meta::entry_as_record`'s create) names an
/// inode `ns` holds while its own name does not name it yet: installing
/// it would replace the inode record (see `Meta::install_hint_from`).
fn hint_names_a_held_inode(
    r: &impl Readable,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<bool, MetaError> {
    for rec in records {
        let (parent, name, ino) = match rec {
            LogRecord::Create {
                parent, name, ino, ..
            }
            | LogRecord::Mkdir {
                parent, name, ino, ..
            }
            | LogRecord::Symlink {
                parent, name, ino, ..
            }
            | LogRecord::Mknod {
                parent, name, ino, ..
            } => (*parent, name.as_str(), *ino),
            _ => continue,
        };
        // An orphan (no name left here, kept for its open handles or
        // its speculation's rollback) is held too.
        if ns::get_inode_any(r, &meta.ns, &meta.orphans, ino)?.is_some()
            && ns::get_dentry_record(r, &meta.ns, parent, name)?.map(|d| d.ino) != Some(ino)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn streamed_entry_with(
    r: &impl Readable,
    meta: &Meta,
    matches: impl Fn(&LogRecord) -> bool,
) -> Result<Option<u64>, MetaError> {
    for (seq, entry) in read_live(r, meta)? {
        if !matches!(entry, LiveEntry::Streamed { .. }) {
            continue;
        }
        if let Some(v) = r.get(&meta.spec, seq_key(seq))? {
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            if row.records.iter().any(&matches) {
                return Ok(Some(seq));
            }
        }
    }
    Ok(None)
}

/// Plan 30 §M9: when the holder's pre-S3 stream installed `rid`'s
/// transaction here already (a live `Streamed` entry completing it),
/// adopt the op as this node's own — stranded by a takeover, it replays
/// by rid as a shadow would — and report `true`: the op's effect is in
/// this replica, in the holder's order. `false`: no such entry.
fn adopt_streamed_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    op: &MutateOp,
    tag: &LockTag,
) -> Result<bool, MetaError> {
    let Some(spec_seq) = streamed_entry_completing(tx, meta, rid)? else {
        return Ok(false);
    };
    if let Some(v) = tx.get(&meta.spec, seq_key(spec_seq))? {
        let mut row: SpecRow = crate::record::from_bytes_exact(&v)?;
        if let SpecKind::Streamed { own, .. } = &mut row.kind {
            *own = Some((rid, op.clone(), tag.clone()));
            lock(&meta.adopted_own).push(rid);
        }
        put_row(tx, &meta.spec, spec_seq, &row)?;
    }
    Ok(true)
}

/// Plan 30 §M9: the live `Shadow` for `rid`, if any: its spec seq, epoch
/// and op.
fn shadow_row_for(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<(u64, u64, MutateOp, LockTag)>, MetaError> {
    shadow_row_in(r, meta, &LiveSnap::read(r, meta)?, rid)
}

/// [`shadow_row_for`] over a snapshot the install transaction already
/// holds (a shadow is a `spec_live` entry: the `Local` rows are no use).
fn shadow_row_in(
    r: &impl Readable,
    meta: &Meta,
    snap: &LiveSnap,
    rid: Rid,
) -> Result<Option<(u64, u64, MutateOp, LockTag)>, MetaError> {
    snap.check(r, meta, "shadow_row_for");
    for &(seq, entry) in &snap.non_local {
        if !matches!(entry, LiveEntry::Shadow { rid: r2, .. } if r2 == rid) {
            continue;
        }
        if let Some(v) = r.get(&meta.spec, seq_key(seq))? {
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            if let SpecKind::Shadow {
                epoch,
                op,
                lock_tag,
                ..
            } = row.kind
            {
                return Ok(Some((seq, epoch, op, lock_tag)));
            }
        }
    }
    Ok(None)
}

fn read_rows_from(
    r: &impl Readable,
    spec: &SingleWriterTxKeyspace,
    from: u64,
) -> Result<Vec<(u64, SpecRow)>, MetaError> {
    let mut out = Vec::new();
    for guard in r.range(spec, seq_key(from)..) {
        let (k, v) = guard.into_inner()?;
        out.push((decode_seq(&k)?, crate::record::from_bytes_exact(&v)?));
    }
    Ok(out)
}

fn put_row(
    tx: &mut SingleWriterWriteTx,
    spec: &SingleWriterTxKeyspace,
    seq: u64,
    row: &SpecRow,
) -> Result<(), MetaError> {
    tx.insert(spec, seq_key(seq), postcard::to_allocvec(row)?);
    Ok(())
}

/// Append a row for a just-captured application (and its `spec_live`
/// entry, for a shadow or hint).
fn record_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    kind: SpecKind,
    records: Vec<LogRecord>,
    captured: Captured,
    usage: (i64, i64),
) -> Result<u64, MetaError> {
    let Captured { before, merge } = captured;
    let seq = next_spec_seq_tx(tx, &meta.local)?;
    let live = match &kind {
        SpecKind::Shadow {
            rid,
            epoch,
            gen,
            gated,
            non_stealable,
            ..
        } => Some(LiveEntry::Shadow {
            rid: *rid,
            epoch: *epoch,
            gen: *gen,
            gated: *gated,
            non_stealable: *non_stealable,
        }),
        SpecKind::Hint {
            at,
            epoch,
            gen,
            gated,
            ..
        } => Some(LiveEntry::Hint {
            at: *at,
            epoch: *epoch,
            gen: *gen,
            gated: *gated,
        }),
        SpecKind::Streamed {
            epoch,
            first,
            last,
            gated,
            ..
        } => Some(LiveEntry::Streamed {
            epoch: *epoch,
            ident: super::member::tail_identity(&records).unwrap_or((*epoch, *first)),
            last: *last,
            gated: *gated,
        }),
        SpecKind::Foreign { .. } | SpecKind::Local { .. } => None,
    };
    if let Some(live) = live {
        tx.insert(&meta.spec_live, seq_key(seq), postcard::to_allocvec(&live)?);
        counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, 1)?;
    }
    put_row(
        tx,
        &meta.spec,
        seq,
        &SpecRow {
            kind,
            records,
            before,
            usage,
            origin: seq,
            merge,
        },
    )?;
    Ok(seq)
}

/// `store::local::Meta::finish_local`'s half: the `Local` row for a
/// captured transaction whose journal rows start at `first`. Returns its
/// `spec_seq`, for the transaction's `journal_tx` row.
pub(crate) fn record_local_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    first: u64,
    epoch: u64,
    capture: Capture,
    usage: (i64, i64),
) -> Result<u64, MetaError> {
    record_tx(
        tx,
        meta,
        SpecKind::Local { first, epoch },
        Vec::new(),
        capture.finish(),
        usage,
    )
}

/// A row's before-images: `(key, value before the row first touched it)`.
type Before = [(Vec<u8>, Option<Vec<u8>>)];

fn enqueue_replay_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    rid: Rid,
    op: MutateOp,
    tag: LockTag,
    before: &Before,
) -> Result<u64, MetaError> {
    enqueue_replay_as_tx(
        tx,
        meta,
        key,
        rid,
        op,
        tag,
        None,
        0,
        Streams::NONE,
        before,
        false,
    )
}

/// [`enqueue_replay_tx`] for this node's own op carried by a holder's
/// stream, whose client was answered (`QueuedReplay::acked`).
fn enqueue_acked_replay_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    rid: Rid,
    op: MutateOp,
    tag: LockTag,
    before: &Before,
) -> Result<u64, MetaError> {
    enqueue_replay_as_tx(
        tx,
        meta,
        key,
        rid,
        op,
        tag,
        None,
        0,
        Streams::NONE,
        before,
        true,
    )
}

/// [`enqueue_replay_tx`] for a shadow a delegate accepted under `gen`: its
/// client was answered (`QueuedReplay::acked`).
#[allow(clippy::too_many_arguments)]
fn enqueue_replay_gen_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    rid: Rid,
    op: MutateOp,
    tag: LockTag,
    gen: u64,
    before: &Before,
) -> Result<u64, MetaError> {
    enqueue_replay_as_tx(
        tx,
        meta,
        key,
        rid,
        op,
        tag,
        None,
        gen,
        Streams::NONE,
        before,
        true,
    )
}

/// Write the queued entry at `key`, new or changed. Every write of the queue
/// goes through here or [`remove_queued_tx`], which keep its counters.
fn put_queued_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    row: &QueuedReplay,
) -> Result<(), MetaError> {
    let old = queued_at(&*tx, meta, key)?;
    if old.is_none() {
        counter_add_tx(tx, &meta.local, KV_PENDING_REPLAY_COUNT, 1)?;
    }
    if let Some(old) = old.as_ref().filter(|old| old.has_a_place()) {
        tx.remove(&meta.local, queue_place_key(old.rid));
    }
    if row.has_a_place() {
        tx.insert(&meta.local, queue_place_key(row.rid), seq_key(key));
    }
    let was = old.is_some_and(|old| old.is_undecided_own_change());
    match (was, row.is_undecided_own_change()) {
        (false, true) => {
            meta.replays_queued
                .store(true, std::sync::atomic::Ordering::SeqCst);
            counter_add_tx(tx, &meta.local, KV_UNDECIDED_REPLAY_COUNT, 1)?;
        }
        (true, false) => counter_add_tx(tx, &meta.local, KV_UNDECIDED_REPLAY_COUNT, -1)?,
        (true, true) | (false, false) => {}
    }
    tx.insert(
        &meta.pending_replay,
        seq_key(key),
        postcard::to_allocvec(row)?,
    );
    counter_add_tx(tx, &meta.local, KV_PENDING_REPLAY_GEN, 1)
}

/// Take the entry at `key`, if any, out of the queue.
fn remove_queued_tx(tx: &mut SingleWriterWriteTx, meta: &Meta, key: u64) -> Result<(), MetaError> {
    let Some(old) = queued_at(&*tx, meta, key)? else {
        return Ok(());
    };
    if old.is_undecided_own_change() {
        counter_add_tx(tx, &meta.local, KV_UNDECIDED_REPLAY_COUNT, -1)?;
    }
    if old.has_a_place() {
        tx.remove(&meta.local, queue_place_key(old.rid));
    }
    tx.remove(&meta.pending_replay, seq_key(key));
    tx.remove(&meta.local, replay_dest_key(key));
    tx.remove(&meta.local, given_up_key(key));
    tx.remove(&meta.local, replay_origin_key(key));
    counter_add_tx(tx, &meta.local, KV_PENDING_REPLAY_GEN, 1)?;
    counter_add_tx(tx, &meta.local, KV_PENDING_REPLAY_COUNT, -1)
}

/// The entry of `rid` at `key` leaves the queue. The row that has its effect here,
/// if the log does not have it yet, takes over the place: stranded later, it is
/// queued there again, ahead of the entries that were behind it. An own row says from
/// now on that the queue had it ([`local::JournalTx::left_queue`]).
///
/// `false`: there is no such row, nor is it in the log.
fn hand_on_place_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rid: Rid,
    key: u64,
) -> Result<bool, MetaError> {
    let own = match super::inbox::outcome_row_tx(&*tx, meta, rid)? {
        Some((first, ..)) => match local::get_journal_tx(&*tx, meta, first)? {
            Some(mut row) => {
                row.left_queue = true;
                local::put_journal_tx(tx, meta, first, &row)?;
                row.spec_seq
            }
            None => None,
        },
        // (The log has its outcome.)
        None if tx.contains_key(&meta.completed, rid.to_key())? => None,
        None => match answered_elsewhere_tx(&*tx, meta, rid)? {
            Some(seq) => Some(seq),
            None => return Ok(false),
        },
    };
    let Some(seq) = own else {
        return Ok(true);
    };
    if let Some(v) = tx.get(&meta.spec, seq_key(seq))? {
        let mut row: SpecRow = crate::record::from_bytes_exact(&v)?;
        row.origin = row.origin.min(key);
        put_row(tx, &meta.spec, seq, &row)?;
    }
    Ok(true)
}

/// The outstanding row of `rid` that another node ran: its shadow, or the
/// streamed transaction this node took over as its own ([`adopt_streamed_tx`]).
fn answered_elsewhere_tx(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<u64>, MetaError> {
    for (seq, entry) in live_non_local(r, meta)? {
        match entry {
            LiveEntry::Shadow { rid: of, .. } if of == rid => return Ok(Some(seq)),
            LiveEntry::Streamed { .. } => {
                let Some(v) = r.get(&meta.spec, seq_key(seq))? else {
                    continue;
                };
                let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                if matches!(row.kind, SpecKind::Streamed { own: Some((of, ..)), .. } if of == rid) {
                    return Ok(Some(seq));
                }
            }
            _ => {}
        }
    }
    Ok(None)
}

fn queued_at(r: &impl Readable, meta: &Meta, key: u64) -> Result<Option<QueuedReplay>, MetaError> {
    match r.get(&meta.pending_replay, seq_key(key))? {
        Some(v) => Ok(Some(crate::record::from_bytes_exact(&v)?)),
        None => Ok(None),
    }
}

/// Plan 43 C1-4: say what the queued entry at `key` stands for (see
/// `QueuedReplay::class`). A merged entry keeps the gated class it had: its first answer
/// may have left under that rule, whatever the last run waited for.
fn mark_queued_class_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    class: RowCommit,
) -> Result<(), MetaError> {
    if class.is_singleton() {
        return Ok(());
    }
    if let Some(v) = tx.get(&meta.pending_replay, seq_key(key))? {
        let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
        if !row.class.gated() {
            row.class = class;
            put_queued_tx(tx, meta, key, &row)?;
        }
    }
    Ok(())
}

/// Queue `op` for replay by `rid` under `key`. `before` is the stranded
/// row's before-images (empty when there are none): a truncate keeps the
/// manifest it cut from them ([`StrandedOp::conditional_truncate`]).
/// `foreign`: the node whose stream carried another node's entry (see
/// `QueuedReplay::source`); `deps`: see `QueuedReplay::deps`.
///
/// Returns the key it is queued under. A change of this node's own is queued once: if
/// it is in the queue already (it ran, and its row is taken back before the entry was
/// forgotten), the entry keeps its place and stands for the last run. What its client
/// may have been told, and what it was ordered after, stays.
#[allow(clippy::too_many_arguments)]
fn enqueue_replay_as_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    rid: Rid,
    op: MutateOp,
    lock_tag: LockTag,
    foreign: Option<u64>,
    gen: u64,
    deps: Streams,
    before: &Before,
    acked: bool,
) -> Result<u64, MetaError> {
    if foreign.is_none() && super::dropped::keep_tx(tx, meta, Some(key), rid, &op)? {
        return Ok(key);
    }
    let truncate_base = truncate_pre_manifest(tx, meta, &op, before)?;
    let mut row = QueuedReplay {
        rid,
        op,
        refused: None,
        foreign: foreign.is_some(),
        source: foreign,
        gen,
        truncate_base,
        lock_tag,
        deps,
        class: RowCommit::LONE,
        await_retry: None,
        dropped: false,
        acked,
    };
    let place = place_in_queue(&*tx, meta, rid)?;
    let Some((place, old)) = place.filter(|_| row.has_a_place()) else {
        put_queued_tx(tx, meta, key, &row)?;
        return Ok(key);
    };
    if row.truncate_base.is_none() && before.is_empty() {
        row.truncate_base = old.truncate_base;
    }
    if let Some(deps) = old.deps.join(&row.deps) {
        row.deps = deps;
    }
    if old.class.gated() {
        row.class = old.class;
    }
    row.acked |= old.acked;
    if key < place {
        remove_queued_tx(tx, meta, place)?;
    }
    let key = key.min(place);
    put_queued_tx(tx, meta, key, &row)?;
    Ok(key)
}

/// The `local` key under which the place of `rid`'s entry is kept.
fn queue_place_key(rid: Rid) -> Vec<u8> {
    let mut key = b"queue_place/".to_vec();
    key.extend(rid.to_key());
    key
}

/// The entry of `rid` that stands for a change of this node's own that may still run,
/// and its place. There is one at most ([`enqueue_replay_as_tx`]).
fn place_in_queue(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
) -> Result<Option<(u64, QueuedReplay)>, MetaError> {
    let Some(place) = r.get(&meta.local, queue_place_key(rid))? else {
        return Ok(None);
    };
    let place = decode_seq(&place)?;
    let Some(entry) = queued_at(r, meta, place)? else {
        return Err(MetaError::Invalid(format!(
            "the replay queue has no entry of {rid:?} at its place {place}"
        )));
    };
    Ok(Some((place, entry)))
}

/// Where a row of `rid` with this `origin` goes if it is taken back now.
pub(crate) fn place_if_taken_back(
    r: &impl Readable,
    meta: &Meta,
    rid: Rid,
    origin: u64,
) -> Result<u64, MetaError> {
    let place = place_in_queue(r, meta, rid)?;
    Ok(place.map_or(origin, |(place, _)| place.min(origin)))
}

/// The inode of a size-only `setattr` — the FUSE truncate path
/// (`truncate`, `ftruncate`, `O_TRUNC`). The replay drain folds such an
/// op into a manifest commit for the same inode queued after it
/// (`authority::core::replay`'s `folded_into_later_manifest`, which
/// matches exactly this shape).
fn size_only_truncate(op: &MutateOp) -> Option<u64> {
    match op {
        MutateOp::Setattr {
            ino,
            mode: None,
            uid: None,
            gid: None,
            size: Some(_),
            atime_ns: None,
            mtime_ns: None,
        } => Some(*ino),
        _ => None,
    }
}

/// For a size-only `setattr`, the manifest its inode had just before it
/// (from the stranded row's before-images); `None` for any other op, or
/// when the inode had no manifest (nothing a truncate could cut). `Err`: it
/// could not be read, and a replay queued without its base would cut the
/// content of whoever wrote since. (The body of a replaced manifest is still
/// there: nothing removes a row of `blobs`. Whoever makes something do so must
/// keep what a before-image names, or a deposition cannot be rolled back.)
fn truncate_pre_manifest(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    op: &MutateOp,
    before: &Before,
) -> Result<Option<Vec<u8>>, MetaError> {
    let Some(ino) = size_only_truncate(op) else {
        return Ok(None);
    };
    let key = keys::inode(ino);
    let Some(value) = before
        .iter()
        .find(|(k, _)| *k == key)
        .and_then(|(_, value)| value.as_deref())
    else {
        return Ok(None);
    };
    read_faults::check("truncate base")?;
    let rec = InodeRecord::decode(value)?;
    manifest_bytes(tx, &meta.blobs, Some(&rec))
}

// --------------------------------------------------- stranded local work

/// The op a stranded transaction without an op of its own is replayed as
/// (`JournalTx::op` is `None`: a local manifest commit, a snapshot row, a
/// quota change, a clone). A lone manifest write becomes the ordinary
/// optimistic `SetManifest` (so an edit that lost to a newer one is
/// refused and materialized as a conflict copy, exactly like classify's
/// "edit-vs-edit"); anything else is re-applied through the replay path
/// as-is (`MutateOp::Records`).
pub(crate) fn derive_replay_op(records: &[LogRecord]) -> Option<MutateOp> {
    let effective: Vec<&LogRecord> = records.iter().filter(|rec| runs_again(rec)).collect();
    match effective.as_slice() {
        [] => None,
        // The record's times go with it: the writer's mtime, and its
        // ctime (the file's last change as the speculative commit left
        // it), so a re-commit does not restamp the file with its own time.
        [LogRecord::WriteManifest {
            ino,
            base_manifest,
            manifest,
            size,
            time_ns,
            mtime_ns,
        }] => Some(MutateOp::SetManifest {
            ino: *ino,
            base_manifest: base_manifest.clone(),
            manifest: manifest.clone(),
            size: *size,
            mtime_ns: Some(*mtime_ns),
            ctime_ns: Some(*time_ns),
        }),
        _ => Some(MutateOp::Records {
            records: effective.into_iter().cloned().collect(),
        }),
    }
}

/// Whether a transaction with `rec` that leaves the journal without a segment
/// is queued, to run again by its rid. One that is completes a rid when it is
/// journaled: its op's, or else its own (`Meta::finish_local`). Everyone who
/// has a copy of it then has the same rid, and the log says whether it ran
/// (ADR-93).
pub(crate) fn runs_again(rec: &LogRecord) -> bool {
    match rec {
        LogRecord::Mkdir { .. }
        | LogRecord::Create { .. }
        | LogRecord::Symlink { .. }
        | LogRecord::Mknod { .. }
        | LogRecord::Link { .. }
        | LogRecord::Unlink { .. }
        | LogRecord::Rmdir { .. }
        | LogRecord::Rename { .. }
        | LogRecord::Exchange { .. }
        | LogRecord::Setattr { .. }
        | LogRecord::WriteManifest { .. }
        | LogRecord::SetXattr { .. }
        | LogRecord::RemoveXattr { .. }
        | LogRecord::Clone { .. }
        | LogRecord::SnapCreate { .. }
        | LogRecord::SnapCreate2 { .. }
        | LogRecord::SnapDelete { .. }
        | LogRecord::SnapHold { .. }
        | LogRecord::SetQuota { .. } => true,
        // Merged from wherever it was read.
        LogRecord::Atime { .. }
        // An outcome of the lost tenure, not an effect: the requester submits
        // again, or the successor's drain evaluates again.
        | LogRecord::Completed { .. }
        | LogRecord::Refused { .. }
        | LogRecord::InboxAck { .. }
        | LogRecord::RequesterFloor { .. }
        | LogRecord::Unvouched { .. }
        // The delegation table is the root's own, decided by the tenure that
        // wrote it. Run again through the successor, a deposed root's
        // re-delegation became a grant *to the successor itself* that nothing
        // tracked or ended, and every op of the successor under it parked on a
        // recall that never came (long-delegated-backup seed 71792).
        | LogRecord::DelegateNode { .. }
        | LogRecord::SubtreeReleased { .. }
        | LogRecord::StreamReleased { .. }
        | LogRecord::ReleaseCut { .. }
        | LogRecord::DelegateNodeEnded { .. }
        | LogRecord::DelegateNodeGroup { .. }
        | LogRecord::NodeLeaving { .. }
        // What a claim says of the tail before it, and of the rows it carries.
        | LogRecord::TailOf { .. }
        | LogRecord::TailFollows { .. }
        | LogRecord::TailFollowsThrough { .. }
        | LogRecord::GroupAbandoned { .. }
        // Its dropper lost the lease before it shipped: the drop never happened.
        | LogRecord::DropHeld { .. }
        | LogRecord::DropHeldSpans { .. } => false,
    }
}

/// Whether a program loses something if `rec` leaves the journal and does not run again.
/// It says the same as [`runs_again`], and is listed once more on purpose: a type that is
/// listed wrongly there is found by this one ([`Stranding::AnsweredLost`]).
fn changes_something(rec: &LogRecord) -> bool {
    match rec {
        LogRecord::Mkdir { .. }
        | LogRecord::Create { .. }
        | LogRecord::Symlink { .. }
        | LogRecord::Mknod { .. }
        | LogRecord::Link { .. }
        | LogRecord::Unlink { .. }
        | LogRecord::Rmdir { .. }
        | LogRecord::Rename { .. }
        | LogRecord::Exchange { .. }
        | LogRecord::Setattr { .. }
        | LogRecord::WriteManifest { .. }
        | LogRecord::SetXattr { .. }
        | LogRecord::RemoveXattr { .. }
        | LogRecord::Clone { .. }
        | LogRecord::SnapCreate { .. }
        | LogRecord::SnapCreate2 { .. }
        | LogRecord::SnapDelete { .. }
        | LogRecord::SnapHold { .. }
        | LogRecord::SetQuota { .. } => true,
        // Reads, outcomes without an effect, and a drop, which then never happened.
        LogRecord::Atime { .. }
        | LogRecord::Completed { .. }
        | LogRecord::Refused { .. }
        | LogRecord::InboxAck { .. }
        | LogRecord::RequesterFloor { .. }
        | LogRecord::Unvouched { .. }
        | LogRecord::DropHeld { .. }
        | LogRecord::DropHeldSpans { .. }
        // What the tenure that ended had decided for itself.
        | LogRecord::DelegateNode { .. }
        | LogRecord::SubtreeReleased { .. }
        | LogRecord::StreamReleased { .. }
        | LogRecord::ReleaseCut { .. }
        | LogRecord::DelegateNodeEnded { .. }
        | LogRecord::DelegateNodeGroup { .. }
        | LogRecord::NodeLeaving { .. }
        | LogRecord::TailOf { .. }
        | LogRecord::TailFollows { .. }
        | LogRecord::TailFollowsThrough { .. }
        | LogRecord::GroupAbandoned { .. } => false,
    }
}

/// The rid that the transaction `records` completes.
pub(crate) fn completed_rid(records: &[LogRecord]) -> Option<Rid> {
    records.iter().find_map(|rec| match rec {
        LogRecord::Completed { rid } => Some(*rid),
        _ => None,
    })
}

/// The rid by which the transaction `records` runs again: `rid`, its op's, or
/// the one it completed. Never made up here: another node would make another.
/// Without one the caller's transaction is dropped, nothing of it is written.
pub(crate) fn rid_to_run_again(
    rid: Option<Rid>,
    records: &[LogRecord],
    first: u64,
) -> Result<Rid, MetaError> {
    rid.or_else(|| completed_rid(records)).ok_or_else(|| {
        MetaError::Invalid(format!(
            "the transaction at journal row {first} can run again and completed no rid"
        ))
    })
}

/// The rid that a transaction of this node's own completes, which no op gave
/// one ([`LOCAL_REPLAY_FLAG`]). Only for the one being journaled
/// ([`rid_to_run_again`]).
pub(crate) fn replay_rid_for(r: &impl Readable, meta: &Meta, first: u64) -> Result<Rid, MetaError> {
    let mount = super::mount::incarnation_at(r, meta)?;
    let node = kv_get_tx(r, &meta.local, KV_NODE_PREFIX)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    Ok(Rid {
        node,
        incarnation: LOCAL_REPLAY_FLAG | mount,
        seq: first,
    })
}

/// Take this node's journaled transaction starting at `first` back out of
/// the journal and queue its op for replay by rid under `key`: its
/// journal rows and `journal_tx` row are deleted (it will never ship from
/// here), and its rid's `completed` row and `recent` answer with them (it
/// never took effect in the log, so neither this node's own in-doubt
/// check nor its holder dedup may claim it did). The caller has already
/// rolled back its `ns` effects, if it was captured.
fn strand_local_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    first: u64,
    key: u64,
    before: &Before,
    undone: &HashSet<u64>,
    strand: Strand<'_>,
) -> Result<Stranding, MetaError> {
    let (member, recall) = (strand.member, strand.recall);
    let Some(row) = local::get_journal_tx(&*tx, meta, first)? else {
        return Ok(Stranding::Queued);
    };
    let deps = match strand.deps_of.and_then(|m| m.get(&first)) {
        Some(deps) => *deps,
        None => stranded_local_deps(&*tx, meta, first, undone)?,
    };
    let rows = local::journal_records(&*tx, meta, first, row.last)?;
    // A delegate's row this root appended raised the generation's log
    // index (`apply_delegate_tx`, `apply_adopted_records_from`; the
    // session's stream with it). The row now leaves the journal without
    // a segment carrying it (a deposed root's rebuild, a recall strand),
    // so the log does not hold it: the next root that inherits the
    // generation from this replica (`delegate.rs`: cursor =
    // `log_stream_idx`) or a re-stream from here must start below it, or
    // the row never reaches the log (locks-unlinked-delegated-dcrash-
    // pause seed 558, pinned: the rebuilt, re-elected root skipped rows
    // 7..9 of generation 2). A delegate's own row still in the
    // journal sits above the index and is left alone. Whatever order a generation's rows strand
    // in, the lowest of them sets the index. As `forget_recent` below, the
    // session side is in memory: a failed commit leaves it lower than the
    // store, which only makes a wait, never an early execution.
    // (Not a row a stream holder's drop names: the log carries the record at
    // its position, or fills it.)
    let named_by_drop = row.gen != 0
        && !row.appended
        && super::held::stream_drops_tx(&*tx, meta)?
            .iter()
            .any(|(gen, _, named)| *gen == row.gen && named.contains(&first));
    // Nor a row at a position a drop's record fills, appended or not,
    // whoever decided that drop, once the log carries the record (shipped):
    // the rows above it stay journaled and ship after it. Taking the index
    // back to the fill would understate it (a successor inheriting from this
    // replica, or a re-stream, would offer rows the log already carries). An
    // unshipped record does not count: its plan can still be cancelled, and
    // the index would then claim a position the log never carries.
    let filled_by_drop = named_by_drop
        || (row.gen != 0 && super::held::drop_fills_tx(&*tx, meta)?.contains(&(row.gen, row.idx)));
    if !filled_by_drop {
        if let Some(to) = local::retract_log_idx_tx(tx, meta, row.gen, row.idx)? {
            meta.session.retract_stream(row.gen, to);
        }
        // (A superseded row's effects are in the log under another identity.)
        if row.gen != 0 && !row.appended && !strand.superseded {
            meta.stage_own_rows_gone(row.gen);
        }
    }
    for (seq, _) in &rows {
        tx.remove(&meta.journal_ks, seq.to_be_bytes().to_vec());
    }
    meta.ship_holds_stale
        .store(true, std::sync::atomic::Ordering::SeqCst);
    super::journal::note_rows_stranded_tx(tx, meta, rows.iter().map(|(s, r)| (*s, r)))?;
    tx.remove(&meta.journal_tx, local::tx_key(first));
    local::remove_journal_origin(tx, meta, row.gen, row.idx, first);
    let count = if row.spec_seq.is_some() {
        KV_LOCAL_SPEC_COUNT
    } else {
        KV_UNCAPTURED_TX_COUNT
    };
    counter_add_tx(tx, &meta.local, count, -1)?;
    if row.gen != 0 && row.spec_seq.is_some() {
        counter_add_tx(tx, &meta.local, KV_DELEG_SPEC_COUNT, -1)?;
    }
    // The rid's `completed` row goes with the transaction — unless the
    // log carries the rid's outcome already (a row applied from a
    // segment records position 0; a journaled one its journal seq): a
    // delegate's transaction stranded by a recall after the requester's
    // own replay of the same rid landed (plan 30 §M11 phase 2b,
    // long-delegated seeds 70039/70075/70078: the completion forgotten,
    // the replay's dedup reply installed a shadow nothing retired).
    let records: Vec<LogRecord> = rows.into_iter().map(|(_, rec)| rec).collect();
    if let Some(rid) = row.rid.or_else(|| completed_rid(&records)) {
        meta.forget_stranded_outcome_tx(tx, rid, first..=row.last)?;
        meta.forget_recent(rid);
        // (What changes a name always has a rid.)
        if row.gen == 0 && row.epoch != 0 && !log_carries(&*tx, meta, &rid)? {
            let next = super::journal::peek_next_seq(&*tx, &meta.local)?;
            meta.note_root_row_stranded(row.epoch, (first, next), rid, &records);
        }
    }
    // Plan 30 §M13: a refusal this tenure journaled but never shipped was
    // evaluated against state that is being rolled back; its `completed`
    // row must go with it, or this node would answer the rid "refused"
    // from a decision the log never carried.
    for rec in &records {
        if let LogRecord::Refused { rid, .. } = rec {
            meta.forget_stranded_outcome_tx(tx, *rid, first..=row.last)?;
        }
        // Plan 43 C2: the same goes for a generation's end that this root
        // journaled but never shipped. Its persisted cut goes with it, or a
        // restart would read the cut from a record the log never carried.
        if let LogRecord::DelegateNodeEnded { gen, through, .. } = rec {
            local::retract_void_cut_tx(tx, &meta.local, *gen, *through)?;
        }
        // And the void its journaling set in the session: unless the log
        // ended the generation all the same (a successor re-shipped the
        // row: the table here, rolled back or rebuilt from the log, no
        // longer lists it), it is live again, and the void is lifted once
        // this transaction commits (`Meta::stage_unvoid`).
        if let LogRecord::DelegateNodeEnded { gen, .. } = rec {
            if crate::delegation::read_table_tx(&*tx, meta)?.has_gen(*gen) {
                meta.stage_unvoid(*gen);
            }
        }
    }
    // Plan 46 M1.2 step 14: a delegate's row this node journaled as the root
    // (`appended`: `apply_delegate_tx`, or the origin-keeping re-ship/re-append)
    // is another node's stream's row, not this node's to re-execute, and is
    // never queued. It was rolled back above (journal rows, `completed`, the
    // generation's log index). A pass past the generation's end (a recall) or
    // that the log answers already (the outcomes a later tenure's segment
    // carries under another identity: `superseded`) drops it: the log, or the
    // successor's seal, carries the row. Any other pass (a deposition, a
    // rebuild, the takeover gate) keeps it verbatim as a member copy of its
    // generation (`DelegSeal`, `deleg_backup_tail`): the delegate's answer
    // waits for a group that may include this node's append. (Not the lease
    // epoch: a delegate's own execution between acquiring the lease and the
    // gate's strand carries the epoch too.)
    if row.gen != 0
        && row.appended
        && !meta
            .deleg_append_replay
            .load(std::sync::atomic::Ordering::SeqCst)
    {
        // ADR-59 part B (D2, drop contiguity): a row a `DropHeld` of the log
        // retired never lands; the record fills its stream position. Nothing
        // to keep or hold for a successor.
        // (Another change under a dropped number is still a row of its stream.)
        let says = drop_says_tx(&*tx, meta, row.epoch, (first, row.last), row.rid, &records)?;
        if strand.recall || strand.superseded || says == DropSays::Dropped {
            #[cfg(any(test, feature = "test-util"))]
            if let (true, Some(hook), Some(rid)) =
                (strand.recall, meta.recall_drop_hook.get(), row.rid)
            {
                hook(row.gen, row.idx, rid);
            }
            if says == DropSays::Dropped {
                let mut held = crate::MemberTx::from_backup(crate::BackupTx {
                    first,
                    last: row.last,
                    records,
                    origin: (row.gen, row.idx),
                });
                held.rid = row.rid;
                row_goes_tx(tx, meta, row.epoch, &held, says)?;
            }
            return Ok(Stranding::Dropped);
        }
        // The row was acknowledged to its requester by the delegate, and its
        // effect has just left the namespace while the log lacks it: reads of
        // its keys wait for the successor's re-ship, as for a member copy row
        // (`Meta::member_copy_touches`), until the generation's log index
        // reaches the row, the log carries its rid, or the generation ends.
        let hold = strand.hold.then(|| crate::KeySet::from_records(&records));
        super::backup::deleg_member_copy_put_tx(
            tx,
            meta,
            row.gen,
            &super::DelegateTx {
                idx: row.idx,
                rid: row.rid,
                records,
                deps: row.deps,
            },
        )?;
        if let Some(keys) = hold {
            meta.hold_row_tx(
                tx,
                super::backup::deleg_epoch(row.gen),
                row.idx,
                keys,
                row.rid,
            )?;
        }
        return Ok(Stranding::DelegMember);
    }
    // ADR-59 part B: a stream holder's own drop record that leaves the
    // journal unshipped (the stream ended before the root appended it): the
    // drop never happened; its plan goes, nothing is queued.
    if row.gen != 0 && !row.appended {
        if let Some(ino) = records.iter().find_map(|rec| match rec {
            LogRecord::DropHeld { ino, .. } => Some(*ino),
            _ => None,
        }) {
            if super::held::cancel_stream_drop_tx(tx, meta, ino)? {
                tracing::warn!(
                    ino,
                    gen = row.gen,
                    idx = row.idx,
                    "a stream's drop record left the journal unshipped: the drop never happened"
                );
            }
            return Ok(Stranding::Dropped);
        }
    }
    // ADR-59 part B (drop contiguity): this node's own stream row at a
    // position a `DropHeld` of the log fills (a segment's strand marks it
    // quiet: `filled_own_rows_tx`). The root's drop rolled its append back
    // and the record stands at its position; the root's queue owns the replay
    // or the refusal, so nothing is queued here but a copy of this node's own.
    if row.gen != 0 && !row.appended && strand.superseded {
        let rid = row.rid.or_else(|| completed_rid(&records));
        let op = row.op.or_else(|| derive_replay_op(&records));
        if let (Some(rid), Some(op)) = (rid, op) {
            super::dropped::keep_tx(tx, meta, Some(key), rid, &op)?;
        }
        let t = super::DelegateTx {
            idx: row.idx,
            rid: row.rid,
            records,
            deps: row.deps,
        };
        // (The apply notes the place as filled only after this.)
        super::dropped::logged_stream_row_goes_tx(tx, meta, row.gen, &t, true)?;
        return Ok(Stranding::Dropped);
    }
    // Plan 43 C1-4 (§5.2 item 2, §5.6): a row this node's client was told
    // is committed (its group or the archive held it) is not this node's to
    // re-execute: it was rolled back above and goes to the member copy of
    // its epoch, to be served to the successor that seals or fetches the
    // group (which re-ships it) and dropped once the log carries it. Its
    // client's retry by rid dedups against the re-ship, or executes once
    // if the row turns out not to have been held (an unanswered row).
    //
    // Not an own `Archive` row of an older epoch at the claimant's own gate
    // that the log does not carry: the gate strands only after its marker
    // landed, so every segment of an older epoch precedes it, and an
    // `Archive` row the log lacks by then was never committed nor answered
    // (rule 4 of `member.rs` drops it on every other replica at that same
    // marker; the claimant never applies its own marker, so it would keep
    // the copy for good). Rolled back above, neither kept nor queued: the
    // requester retries by rid.
    if member
        && strand.gate.is_some_and(|(g, _)| row.epoch < g)
        && row.class.is_archive()
        && row.gen == 0
        && row.epoch > 0
    {
        // (A shipped row is not a `Local` entry at the gate; if the log
        // carries it all the same it is covered, and not kept either.)
        debug_assert!(
            !super::member::log_passed_tx(&*tx, meta, row.epoch, row.last)?
                && !super::member::log_named_tx(&*tx, meta, (row.epoch, first))?,
            "the takeover gate strands an own row the log carries"
        );
        // (One whose op the queue still has runs again.)
        if let Some(rid) = row.rid.or_else(|| completed_rid(&records)) {
            if place_in_queue(&*tx, meta, rid)?.is_some() {
                return Ok(Stranding::Queued);
            }
        }
        // (The root's own bookkeeping: no program asked for it.)
        if row.op.is_none() && !records.iter().any(changes_something) {
            return Ok(Stranding::Queued);
        }
        // (The queue forgot it as it ran, or as its outcome was found here: its client may
        // have been answered in an earlier tenure, and nothing here runs it again. It is
        // lost unless a tail brings it back in this transaction.)
        let rid = row.rid.or_else(|| completed_rid(&records));
        if let (true, Some((_, left)), Some(rid)) = (row.left_queue, strand.gate, rid) {
            if records.iter().any(changes_something) {
                left.borrow_mut().push(LeftQueue {
                    rid,
                    place: (row.epoch, first),
                    paths: row.op.as_ref().map(|op| meta.paths_of_op(op)),
                    records,
                });
            }
        }
        return Ok(Stranding::ArchiveDropped);
    }
    if member && row.class.gated() && row.gen == 0 && row.epoch > 0 {
        // A segment's strand leaves the row's effect out of the namespace
        // while rows after it may stay: reads of its keys wait for the
        // re-ship (`Meta::member_copy_touches`).
        let hold = strand.hold.then(|| crate::KeySet::from_records(&records));
        let rid = row.rid.or_else(|| completed_rid(&records));
        let op = row.op.clone().or_else(|| derive_replay_op(&records));
        let kept = super::member::put_row_tx(
            tx,
            meta,
            row.epoch,
            &super::member::MemberTx {
                tx: crate::BackupTx {
                    first,
                    last: row.last,
                    records,
                    origin: (row.gen, row.idx),
                },
                class: row.class,
                rid: row.rid,
                op: row.op,
                lock_tag: row.lock_tag.clone(),
            },
        )?;
        if let (false, Some(rid), Some(op)) = (kept, rid, op) {
            // (The log dropped it before this node took it back.)
            super::dropped::keep_tx(tx, meta, Some(key), rid, &op)?;
        }
        if let (true, Some(keys)) = (kept, hold) {
            meta.hold_row_tx(
                tx,
                super::member::member_epoch(row.epoch),
                first,
                keys,
                row.rid,
            )?;
        }
        return Ok(Stranding::Member(row.epoch));
    }
    // Plan 43 C2 (§3.8): a delegate's own row whose client was told nothing
    // (gated: the answer waits for the row's commit) and which the log's
    // cut leaves out is dropped: rolled back above, nothing queued. The
    // client retries by rid at the generation's new owner; the park that
    // waited for the row was aborted at the end (`drop_delegate_state`).
    // (A root's append is `appended`, handled above.)
    if recall && row.class.gated() && row.gen != 0 {
        if !may_be_answered_tx(&*tx, meta, strand, &row)? {
            return Ok(Stranding::Dropped);
        }
        let gen = crate::delegation::GenLabel::of(row.gen);
        // (A release row, say, is no change of a program's: there is nothing to run.)
        if records.iter().any(changes_something) {
            if row.op.is_none() && derive_replay_op(&records).is_none() {
                tracing::error!(
                    %gen,
                    idx = row.idx,
                    rid = ?row.rid,
                    ?records,
                    "a change that a program may have been told was saved is gone: the log ended the delegation without it, and this node cannot run it again"
                );
                return Ok(Stranding::AnsweredLost);
            }
            tracing::warn!(
                %gen,
                idx = row.idx,
                rid = ?row.rid,
                "the log ended a delegation without this change of its delegate, which a program may have been told is saved: it runs again"
            );
        } else {
            return Ok(Stranding::Dropped);
        }
    }
    // (A gated row of this node's own tenure that a deposition queues for
    // replay is a bug: it would be re-executed by a node whose client was
    // told it is committed. Only an operator's drop of a held transaction
    // (`member` false) queues one, on purpose.)
    let gated_queue = member && row.class.gated() && row.gen == 0;
    let op = match row.op {
        Some(op) => Some(op),
        None => derive_replay_op(&records),
    };
    if let Some(op) = op {
        debug_assert!(
            row.gen == 0
                || !row.appended
                || meta
                    .deleg_append_replay
                    .load(std::sync::atomic::Ordering::SeqCst),
            "a root's append of a delegate's row is queued for replay"
        );
        let rid = rid_to_run_again(row.rid, &records, first)?;
        let key = enqueue_replay_as_tx(
            tx,
            meta,
            key,
            rid,
            op,
            row.lock_tag,
            None,
            0,
            deps,
            before,
            false,
        )?;
        // (A stream's row: who has the names once the stream has ended is not known.)
        let made_in = (row.gen == 0).then_some(row.epoch);
        note_replay_origin_tx(tx, meta, key, (made_in, row.gen), before)?;
        mark_queued_class_tx(tx, meta, key, row.class)?;
    } else if row.gen == 0 && !row.class.gated() && records.iter().any(changes_something) {
        tracing::error!(
            epoch = row.epoch,
            first,
            rid = ?completed_rid(&records),
            ?records,
            "a change that a program had been told was saved is gone: this node took it back, and cannot run it again"
        );
        return Ok(Stranding::AnsweredLost);
    }
    Ok(if row.gen != 0 && row.appended {
        Stranding::AppendQueued
    } else if gated_queue {
        Stranding::GatedQueued
    } else {
        Stranding::Queued
    })
}

/// Plan 30 §M11: what a stranded transaction of this node, starting at
/// journal seq `first`, was ordered after on the stream side: for every
/// delegation generation, the highest index of a row of it still in the
/// journal ahead of `first` — on a root, the delegates' transactions it
/// appended and never shipped. A deposition strands the root's own rows
/// (the transaction is replayed by rid) but not those (they belong to
/// their generation, and the delegate re-streams them to the successor
/// root), so the log would otherwise carry the two in whichever order
/// they reach the successor: a replayed forward ahead of the delegate's
/// row it had been ordered after (long-delegated-late-answers seed 2945:
/// a deposed root's marker, executed after it appended the data from
/// `d1`'s stream, replayed through the successor before `d1`'s delegate
/// re-streamed the data). The successor executes the replay only once
/// it has appended these (`reaches_streams`), as it does any forward's
/// `deps`. A table that does not fit keeps the highest generations
/// (the older a generation, the likelier the log has it already).
///
/// Not the generations whose grant this pass takes out of the journal too
/// (`undone`: a `DelegateNode` row of the stranded tenure, never shipped): the
/// log never had them, and a successor allocates above the log's highest
/// number, so the number it issues next is the very one such a grant
/// carried. A row recorded under it would be judged against the
/// successor's unrelated stream of that number, and the replay would wait
/// for it to reach the index. The set is taken before the pass strands
/// anything, as the pass goes oldest first and the grant's own row is
/// gone from the journal by the time a later transaction is examined. A
/// shipped grant's number is in the log, so it never lands here; its
/// unshipped `DelegateNodeEnded` does not put it there either (the 2945 case).
fn stranded_local_deps(
    r: &impl Readable,
    meta: &Meta,
    first: u64,
    undone: &HashSet<u64>,
) -> Result<Streams, MetaError> {
    let mut highest: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
    for (start, head) in local::read_journal_tx_heads(r, meta)? {
        if start >= first {
            break;
        }
        if head.gen != 0 && !undone.contains(&head.gen) {
            let e = highest.entry(head.gen).or_insert(0);
            *e = (*e).max(head.idx);
        }
    }
    Ok(streams_of(&highest, meta))
}

/// [`stranded_local_deps`] of every journal transaction, by its first
/// journal seq, in one pass over the journal as it stands.
fn stranded_deps_by_tx(
    r: &impl Readable,
    meta: &Meta,
    undone: &HashSet<u64>,
) -> Result<HashMap<u64, Streams>, MetaError> {
    let mut highest: std::collections::BTreeMap<u64, u64> = std::collections::BTreeMap::new();
    let mut out = HashMap::new();
    for (start, head) in local::read_journal_tx_heads(r, meta)? {
        out.insert(start, streams_of(&highest, meta));
        if head.gen != 0 && !undone.contains(&head.gen) {
            let e = highest.entry(head.gen).or_insert(0);
            *e = (*e).max(head.idx);
        }
    }
    Ok(out)
}

/// The dependency table for the highest stream index per generation. One
/// that fits is as it always was; only when it does not (ADR-69), the
/// entries the applied log carries already are left out
/// (`SessionState::shipped`), then the highest generations when it still
/// does not fit (counted: `SessionStats::floor_truncated`).
fn streams_of(highest: &std::collections::BTreeMap<u64, u64>, meta: &Meta) -> Streams {
    let mut deps = Streams::NONE;
    if highest.len() <= crate::session::deps_cap() {
        for (gen, idx) in highest {
            deps.raise(*gen, *idx);
        }
        return deps;
    }
    let session = meta.session();
    let mut dropped = 0u64;
    let owed = highest
        .iter()
        .rev()
        .filter(|(gen, idx)| **idx > session.shipped_idx(**gen));
    for (n, (gen, idx)) in owed.enumerate() {
        if n < crate::session::deps_cap() {
            deps.raise(*gen, *idx);
        } else {
            dropped += 1;
        }
    }
    session.count_floor_truncated(dropped);
    deps
}

/// The delegation generations whose `DelegateNode` record sits in the journal
/// transactions starting at `firsts` — the grants a pass that strands
/// those transactions undoes (see [`stranded_local_deps`]).
fn undone_grants(
    r: &impl Readable,
    meta: &Meta,
    firsts: impl IntoIterator<Item = u64>,
) -> Result<HashSet<u64>, MetaError> {
    let mut gens = HashSet::new();
    for first in firsts {
        let Some(row) = local::get_journal_tx(r, meta, first)? else {
            continue;
        };
        for (_, rec) in local::journal_records(r, meta, first, row.last)? {
            if let LogRecord::DelegateNode { gen, .. } = rec {
                gens.insert(gen);
            }
        }
    }
    Ok(gens)
}

// ------------------------------------------------------------- rollback

/// The manifest bytes an inode record references, if any.
fn manifest_bytes(
    tx: &impl Readable,
    blobs: &SingleWriterTxKeyspace,
    rec: Option<&InodeRecord>,
) -> Result<Option<Vec<u8>>, MetaError> {
    match rec.and_then(|r| r.manifest.as_ref()) {
        Some(payload) => Ok(Some(ns::resolve_payload(tx, blobs, payload)?)),
        None => Ok(None),
    }
}

/// Put `key` back to `before`, keeping the indexes derived from `ns` in
/// line (see the module doc's "What a rollback restores"). Written
/// through the ordinary tracked path, so the key is dirtied and the next
/// publish (once one is allowed again) carries the restored value.
fn restore_key_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    dirty: ns::Dirty<'_>,
    key: &[u8],
    before: Option<&[u8]>,
) -> Result<(), MetaError> {
    let current: Option<Vec<u8>> = tx.get(&meta.ns, key)?.map(|v| v.to_vec());
    if current.as_deref() == before {
        return Ok(());
    }
    match keys::Key::parse(key) {
        Ok(keys::Key::Inode { ino }) => {
            let old = current.as_deref().map(InodeRecord::decode).transpose()?;
            let new = before.map(InodeRecord::decode).transpose()?;
            let old_manifest = manifest_bytes(tx, &meta.blobs, old.as_ref())?;
            let new_manifest = manifest_bytes(tx, &meta.blobs, new.as_ref())?;
            misc::track_manifest_transition_tx(
                tx,
                &meta.chunk_ref,
                &meta.chunk_ref_by_ino,
                ino,
                old_manifest.as_deref(),
                new_manifest.as_deref(),
            )?;
            if let Some(old) = &old {
                for (name, _) in &old.xattrs {
                    misc::xattr_by_name_del_tx(
                        tx,
                        &meta.xattr_by_name,
                        &String::from_utf8_lossy(name),
                        ino,
                    );
                }
            }
            if let Some(new) = &new {
                for (name, value) in &new.xattrs {
                    misc::xattr_by_name_put_tx(
                        tx,
                        &meta.xattr_by_name,
                        &String::from_utf8_lossy(name),
                        ino,
                        value,
                    );
                }
                // Linked again: whatever orphaned it is being undone (its
                // xattrs are the restored record's again).
                tx.remove(&meta.orphans, ino.to_be_bytes().to_vec());
                ns::clear_orphan_xattrs(tx, &meta.orphans, ino)?;
            }
        }
        Ok(keys::Key::Xattr { ino, name }) => {
            let name = String::from_utf8_lossy(name).into_owned();
            if current.is_some() {
                misc::xattr_by_name_del_tx(tx, &meta.xattr_by_name, &name, ino);
            }
            if let Some(bytes) = before {
                let value = ns::resolve_payload(tx, &meta.blobs, &Payload::decode(bytes)?)?;
                misc::xattr_by_name_put_tx(tx, &meta.xattr_by_name, &name, ino, &value);
            }
        }
        _ => {}
    }
    if key == crate::delegation::table_key() {
        let table = before.map(crate::delegation::DelegationTable::decode);
        crate::delegation::note_table_tx(meta, &table.transpose()?.unwrap_or_default());
    }
    match before {
        Some(value) => ns::ns_insert(tx, &meta.ns, dirty, key.to_vec(), value.to_vec()),
        None => ns::ns_remove(tx, &meta.ns, dirty, key.to_vec()),
    }
}

/// A tailed segment to apply *before* the rows a rewind redoes (see the
/// module doc's last lifecycle point).
struct Inserted<'a> {
    segment_seq: u64,
    records: &'a [LogRecord],
    pending: &'a TouchSet,
}

/// Recovery steps 1 and 2 (plan 30 §M3a) from `cutoff` on, inside the
/// caller's transaction: roll every row from `cutoff` back, apply
/// `insert` (if any) in their place, then redo, oldest first, every row
/// that still stands. Rows in `stranded` are taken out instead (see the
/// module doc's "Lifecycle"). With `insert`, redone rows move to fresh
/// `spec_seq`s after the inserted one, keeping their relative order.
/// Usage moves are staged into `staged`; the caller persists and drains
/// it. Returns what stranded and how many inserted records were skipped.
///
/// Plan 30 §M4: with `insert`, `Foreign` rows in the range are redone
/// *before* the inserted segment. Such a row is one of this node's own
/// transactions that shipped while an older one was held back
/// (`store::held`), so it precedes the inserted segment in the log; it
/// touches none of the held rows' keys, so redoing it ahead of them is
/// the same state.
#[allow(clippy::too_many_arguments)]
fn rewind_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    live: &HashMap<u64, LiveEntry>,
    stranded: &HashSet<u64>,
    cutoff: u64,
    strand: Strand<'_>,
    insert: Option<Inserted<'_>>,
) -> Result<(Stranded, usize), MetaError> {
    let rows = read_rows_from(tx, &meta.spec, cutoff)?;
    let plain = meta.dirty_for_ns();
    let undone = undone_grants(
        &*tx,
        meta,
        rows.iter().filter_map(|(seq, row)| match row.kind {
            SpecKind::Local { first, .. } if stranded.contains(seq) => Some(first),
            _ => None,
        }),
    )?;

    // 1. Roll back, newest first, so each key ends at the value it had
    //    before the earliest rolled-back row touched it.
    for (_, row) in rows.iter().rev() {
        for (key, before) in row.before.iter().rev() {
            restore_key_tx(tx, meta, plain, key, before.as_deref())?;
        }
        staged.adjust(-row.usage.0, -row.usage.1);
    }

    let renumber = insert.is_some();
    let mut out = Stranded::default();
    let mut skipped = 0;
    let Some(ins) = insert else {
        // 3. Redo, oldest first, what still stands.
        for (seq, row) in rows {
            redo_row_tx(
                tx, meta, staged, live, stranded, &mut out, false, seq, row, &undone, strand,
            )?;
        }
        return Ok((out, skipped));
    };

    // 2a. Rows already in the log ahead of the inserted segment.
    let (durable, rest): (Vec<_>, Vec<_>) = rows
        .into_iter()
        .partition(|(_, row)| matches!(row.kind, SpecKind::Foreign { .. }));
    for (seq, row) in durable {
        redo_row_tx(
            tx, meta, staged, live, stranded, &mut out, true, seq, row, &undone, strand,
        )?;
    }

    // 2b. The inserted segment, in the rolled-back rows' place.
    {
        let capture = Capture::new();
        let row_staged = UsageTracker::staging();
        let (count, applied) = {
            let cx = ApplyCx {
                dirty: meta.dirty_capturing(&capture),
                durable: true,
                logged: true,
            };
            apply_batch_tx(tx, meta, cx, ins.records, ins.pending, &row_staged, true)?
        };
        skipped = count;
        let usage = row_staged.raw_delta();
        staged.adjust(usage.0, usage.1);
        record_tx(
            tx,
            meta,
            SpecKind::Foreign {
                segment_seq: ins.segment_seq,
            },
            applied,
            capture.finish(),
            usage,
        )?;
    }

    // 3. Redo, oldest first, what still stands.
    for (seq, row) in rest {
        redo_row_tx(
            tx, meta, staged, live, stranded, &mut out, renumber, seq, row, &undone, strand,
        )?;
    }
    Ok((out, skipped))
}

/// One row of [`rewind_tx`]'s redo: take it out if stranded, drop it if it
/// is retired speculation, otherwise re-apply its records under a fresh
/// capture (and, with `renumber`, move it to a fresh `spec_seq`).
#[allow(clippy::too_many_arguments)]
fn redo_row_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    live: &HashMap<u64, LiveEntry>,
    stranded: &HashSet<u64>,
    out: &mut Stranded,
    renumber: bool,
    seq: u64,
    mut row: SpecRow,
    undone: &HashSet<u64>,
    strand: Strand<'_>,
) -> Result<(), MetaError> {
    if stranded.contains(&seq) {
        // Plan 42 §5.1.5: the rows this entry wrote stay at their
        // before-images (step 1 restored them; nothing redoes them).
        meta.note_rolled_back(row.before.iter().map(|(key, _)| key.as_slice()));
        tx.remove(&meta.spec, seq_key(seq));
        if matches!(
            row.kind,
            SpecKind::Shadow { .. } | SpecKind::Hint { .. } | SpecKind::Streamed { .. }
        ) {
            tx.remove(&meta.spec_live, seq_key(seq));
            counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, -1)?;
        }
        // Plan 43 C1-4: a committed entry the takeover gate's tail carries
        // is taken out and not queued.
        let quiet = strand.quiet.is_some_and(|q| q.contains(&seq));
        match row.kind {
            SpecKind::Shadow {
                rid,
                op,
                gen,
                lock_tag,
                gated,
                ..
            } => {
                if quiet {
                    out.superseded += 1;
                } else {
                    let key = enqueue_replay_gen_tx(
                        tx,
                        meta,
                        row.origin,
                        rid,
                        op,
                        lock_tag,
                        gen,
                        &row.before,
                    )?;
                    note_replay_origin_tx(tx, meta, key, (None, 0), &row.before)?;
                    if gated {
                        mark_queued_class_tx(tx, meta, key, RowCommit::ROOT_GROUP)?;
                    }
                    out.shadows += 1;
                    out.committed_rolled_back += usize::from(gated);
                }
            }
            SpecKind::Local { first, .. } => {
                // (Seed 2560: a `Local` entry of the quiet set is a root's
                // append the segment being applied supersedes.)
                let strand = Strand {
                    superseded: quiet,
                    ..strand
                };
                match strand_local_tx(tx, meta, first, row.origin, &row.before, undone, strand)? {
                    Stranding::Member(epoch) => {
                        out.member_copied += 1;
                        out.member_copied_epoch = out.member_copied_epoch.max(epoch);
                    }
                    Stranding::DelegMember => out.deleg_member_copied += 1,
                    Stranding::Queued => out.locals += 1,
                    Stranding::GatedQueued => {
                        out.locals += 1;
                        out.gated_queued += 1;
                    }
                    Stranding::AppendQueued => {
                        out.locals += 1;
                        out.deleg_append_queued += 1;
                    }
                    Stranding::Dropped => out.deleg_dropped += 1,
                    Stranding::ArchiveDropped => out.archive_dropped += 1,
                    Stranding::AnsweredLost => out.answered_lost += 1,
                }
            }
            SpecKind::Streamed { gated, .. } if quiet => {
                let _ = gated;
                out.superseded += 1;
            }
            SpecKind::Streamed {
                epoch,
                first,
                last,
                own,
                source,
                gated,
                ..
            } => {
                out.committed_rolled_back += usize::from(gated);
                // Plan 30 §M9: the tenure ended without shipping it; its
                // successor re-ships what its backup held (or the op's
                // requester replays it). Until then reads of its keys
                // must not see the rolled-back state as final. This
                // node's own op (adopted by `install_shadow`) replays as
                // a shadow's would.
                if let Some((rid, op, tag)) = own {
                    let key =
                        enqueue_acked_replay_tx(tx, meta, row.origin, rid, op, tag, &row.before)?;
                    note_replay_origin_tx(tx, meta, key, (None, 0), &row.before)?;
                    if gated {
                        mark_queued_class_tx(tx, meta, key, RowCommit::ROOT_GROUP)?;
                    }
                    out.shadows += 1;
                } else {
                    let rid = row.records.iter().find_map(|r| match r {
                        LogRecord::Completed { rid } => Some(*rid),
                        _ => None,
                    });
                    if let Some(rid) = rid {
                        let op = MutateOp::Records {
                            records: row.records.clone(),
                        };
                        let key = enqueue_replay_as_tx(
                            tx,
                            meta,
                            row.origin,
                            rid,
                            op,
                            LockTag::NONE,
                            Some(source),
                            0,
                            Streams::NONE,
                            &[],
                            false,
                        )?;
                        if gated {
                            mark_queued_class_tx(tx, meta, key, RowCommit::ROOT_GROUP)?;
                        }
                    } else if gated {
                        // No request to queue it by.
                        let place = Some((epoch, first, last));
                        keep_foreign_records_tx(tx, meta, place, &row.records)?;
                    }
                    out.hints += 1;
                }
            }
            SpecKind::Hint { gated, .. } => {
                if quiet {
                    out.superseded += 1;
                } else {
                    out.hints += 1;
                    out.committed_rolled_back += usize::from(gated);
                }
            }
            SpecKind::Foreign { .. } => out.hints += 1,
        }
        return Ok(());
    }
    let durable = matches!(row.kind, SpecKind::Foreign { .. });
    if !durable && !live.contains_key(&seq) {
        // Retired speculation: the segment that retired it was
        // captured after it (it was outstanding then), and that
        // `Foreign` row's redo carries its effect. (A `Local` row that
        // shipped while older speculation was outstanding was turned
        // into a `Foreign` row at that moment — `retire_local_tx`.)
        tx.remove(&meta.spec, seq_key(seq));
        return Ok(());
    }
    let records: Vec<LogRecord> = match &row.kind {
        SpecKind::Local { first, .. } => {
            let last = local::get_journal_tx_head(&*tx, meta, *first)?
                .map(|t| t.last)
                .ok_or_else(|| {
                    MetaError::Invalid(format!(
                        "Local speculation row {seq} has no journal_tx row at {first}"
                    ))
                })?;
            local::journal_records(&*tx, meta, *first, last)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect()
        }
        _ => row.records.clone(),
    };
    let capture = Capture::new();
    let row_staged = UsageTracker::staging();
    let mut skipped_local = false;
    {
        let cx = ApplyCx {
            dirty: meta.dirty_capturing(&capture),
            durable,
            logged: false,
        };
        for rec in &records {
            if let Some(why) = apply_record(tx, meta, cx, rec, &row_staged)? {
                tracing::debug!(why, ?rec, "speculation redo: record skipped");
                skipped_local |= matches!(row.kind, SpecKind::Local { .. });
            }
        }
    }
    if let (true, Some(cell)) = (skipped_local, strand.redo_skipped) {
        cell.borrow_mut().push(seq);
    }
    row.usage = row_staged.raw_delta();
    staged.adjust(row.usage.0, row.usage.1);
    let captured = capture.finish();
    row.before = captured.before;
    row.merge = captured.merge;
    // A delegation origin's row may touch more than before (its captured
    // inodes are this redo's): what it touches joins `DelegRows`.
    if let Some(LiveEntry::Local { gen, .. }) = live.get(&seq) {
        if *gen != 0 {
            let mut touched = TouchSet::from_records(records.iter());
            captured_files(&row, &mut touched);
            note_deleg_touches(meta, *gen, &touched);
        }
    }
    if !renumber {
        put_row(tx, &meta.spec, seq, &row)?;
        return Ok(());
    }
    tx.remove(&meta.spec, seq_key(seq));
    let new_seq = next_spec_seq_tx(tx, &meta.local)?;
    put_row(tx, &meta.spec, new_seq, &row)?;
    match live.get(&seq) {
        Some(LiveEntry::Local { first, .. }) => {
            if let Some(mut jt) = local::get_journal_tx(&*tx, meta, *first)? {
                jt.spec_seq = Some(new_seq);
                local::put_journal_tx(tx, meta, *first, &jt)?;
            }
        }
        Some(entry) => {
            tx.remove(&meta.spec_live, seq_key(seq));
            tx.insert(
                &meta.spec_live,
                seq_key(new_seq),
                postcard::to_allocvec(entry)?,
            );
        }
        None => {}
    }
    Ok(())
}

/// A streamed transaction to put in its log place (see
/// [`Meta::install_streamed`]): its tenure position, its records, and the
/// shadow it confirms (`spec_seq`, rid, op), if it is this node's own op.
struct StreamedTx<'a> {
    epoch: u64,
    source: u64,
    first: u64,
    last: u64,
    records: &'a [LogRecord],
    adopt: Option<(u64, Rid, MutateOp, LockTag)>,
    /// Plan 43 C1-4: see [`SpecKind::Streamed::gated`].
    gated: bool,
    origin: (u64, u64),
}

/// Whether a row stays ahead of a transaction the stream delivers now: a
/// tailed segment (`Foreign`) or a streamed transaction precedes it in
/// the log. So does a hint, as far as the reordering goes: its refusal
/// may be streamed already (a hint is not converted when it is), and then
/// what the stream delivers now is later than the state the hint read
/// (`backup-hot` seed 90024: the hint of `create f1`, its streamed
/// refusal, then the streamed `rename f1 f0` — redone under the hint, the
/// rename was undone). A hint never overlaps an outstanding shadow
/// (`install_hint_from`), so leaving it where it is never misplaces one.
fn row_is_ordered(row: &SpecRow) -> bool {
    matches!(
        row.kind,
        SpecKind::Foreign { .. } | SpecKind::Streamed { .. } | SpecKind::Hint { .. }
    )
}

/// A delegate generation's [`local::deleg_streamed_tx`] marks, read once
/// per generation for one decision.
type DelegMarks = HashMap<u64, Option<(u64, u64)>>;

/// [`row_is_ordered`] for a transaction the root's stream of epoch `epoch`
/// delivers now (L1): also a delegate's own `Local` row whose root append
/// that stream delivered already ([`local::note_deleg_streamed_tx`]) — it
/// is earlier in the log, as a streamed row is. Only a `Local` row of a
/// delegate generation reads anything; `marks` caches the per-generation
/// read.
fn row_is_ordered_at(
    r: &impl Readable,
    meta: &Meta,
    row: &SpecRow,
    epoch: u64,
    marks: &mut DelegMarks,
) -> Result<bool, MetaError> {
    if row_is_ordered(row) {
        return Ok(true);
    }
    let SpecKind::Local { first, .. } = row.kind else {
        return Ok(false);
    };
    let Some(head) = local::get_journal_tx_head(r, meta, first)? else {
        return Ok(false);
    };
    if head.gen == 0 {
        return Ok(false);
    }
    // A stale mark (a `drop-held` rollback of the append, a hold stream that
    // died with its epoch, a number granted again) is benign: no root row
    // touches a live generation's keys, because a cross-subtree op recalls the
    // generation first, and the recall's segment strands every `Local` row
    // past the cut and redoes the streamed rows in log order. Anything that
    // lets a root write a delegated inode key while the generation lives
    // breaks this.
    let mark = match marks.entry(head.gen) {
        std::collections::hash_map::Entry::Occupied(e) => *e.get(),
        std::collections::hash_map::Entry::Vacant(e) => {
            *e.insert(local::deleg_streamed_tx(r, &meta.local, head.gen)?)
        }
    };
    Ok(mark.is_some_and(|(e, i)| e == epoch && head.idx <= i))
}

/// The keys a row's application touched (a `Local` row's records are its
/// journal rows), and every non-directory inode it changed
/// ([`captured_files`]).
fn row_touches(r: &impl Readable, meta: &Meta, row: &SpecRow) -> Result<TouchSet, MetaError> {
    let mut set = if let SpecKind::Local { first, .. } = &row.kind {
        meta.note_local_rows_read(1);
        let Some(head) = local::get_journal_tx_head(r, meta, *first)? else {
            return Ok(TouchSet::default());
        };
        let records = local::journal_records(r, meta, *first, head.last)?;
        TouchSet::from_records(records.iter().map(|(_, rec)| rec))
    } else {
        TouchSet::from_records(row.records.iter())
    };
    captured_files(row, &mut set);
    Ok(set)
}

/// Plan 45 follow-up: a record that removes or replaces a name (`Unlink`,
/// `Rmdir`, `Rename`, `Exchange`) names the name, not the inode, so its
/// [`TouchSet`] misses the inode it changed — harmless while every file
/// had one name, wrong for a hard-linked one: a `Link` of the inode under
/// another name and an `Unlink` of one of its names do not commute (the
/// link keeps the inode alive). The authority sim's `backup-hot+links`
/// seed 18: a shadow of `unlink f0` (its inode's only name *here*: the
/// holder's earlier `link f0 f1` was still in flight) removed the inode;
/// the streamed link, judged disjoint, went on top and was skipped
/// ("link endpoint missing"), and the replica lost the file for good.
/// A row's captured before-images name every inode it changed: each
/// non-directory one is held exclusively (directories keep their shared
/// hold, plan 30 §M12).
fn captured_files(row: &SpecRow, set: &mut TouchSet) {
    for (key, before) in &row.before {
        let (Ok(keys::Key::Inode { ino }), Some(value)) = (keys::Key::parse(key), before) else {
            continue;
        };
        if InodeRecord::decode(value)
            .is_ok_and(|rec| rec.attrs.kind != constellation_mtree::record::Kind::Dir)
        {
            set.inos.insert(ino);
        }
    }
}

/// What the outstanding journal transactions of a delegation origin
/// (`gen` != 0: a delegate's own stream rows, a root's appended ones) may
/// touch: the union of their [`row_touches`] and the generations they
/// belong to. A tailed segment that touches none of it commutes with all
/// of them and need not read one (xcheckfs two-node runs: a delegate
/// holding 142,000 unappended rows read every one of them for every
/// segment it tailed, 0.5 to 0.65 s a segment, and fell tens of thousands
/// of segments behind the log, so its rows retired ever later and the
/// next segment cost more).
///
/// A superset, never a subset. Every transaction journaled with an
/// origin is noted (its generation at once, its first journal seq for
/// later), and what the noted ones touch joins the union at the next use,
/// read from the committed store *and* from the using transaction's view;
/// a redo adds what it touches (its captured inodes are the redo's). The
/// summary is built on first use the same way, from both views (a
/// transaction that strands rows and then fails must not leave them out),
/// and rebuilt once it has grown by more than twice what it held then.
/// Nothing is taken out as rows retire: a stale key costs a needless
/// scan, never a missed overlap; the summary is dropped (built afresh at
/// the next use) once a row is journaled with no other one of a
/// delegation origin captured ([`note_deleg_tx`]). Noting runs inside the journaling
/// transaction, using inside the segment's: both under the store's
/// writer lock, so a note's transaction has ended (committed or not) by
/// the time a use reads it.
#[derive(Default)]
pub struct DelegRows {
    built: Option<DelegSummary>,
}

#[derive(Default)]
struct DelegSummary {
    gens: HashSet<u64>,
    touch: TouchSet,
    /// First journal seqs of transactions noted and not read yet.
    pending: Vec<u64>,
    added: usize,
    rebuild_after: usize,
}

/// The fewest additions after which a built [`DelegRows`] is rebuilt.
const DELEG_ROWS_REBUILD_MIN: usize = 4096;
/// The most noted transactions a built [`DelegRows`] keeps unread.
const DELEG_ROWS_PENDING_MAX: usize = 1 << 20;

impl DelegSummary {
    fn add(&mut self, touched: &TouchSet) {
        self.touch.dentries.extend(touched.dentries.iter().cloned());
        self.touch.inos.extend(touched.inos.iter().copied());
        self.touch.shared.extend(touched.shared.iter().copied());
        self.added += 1;
    }

    /// What the captured transaction at journal seq `first` touches, as
    /// `r` holds it (nothing: not there, or not captured).
    fn add_first(&mut self, r: &impl Readable, meta: &Meta, first: u64) -> Result<(), MetaError> {
        let Some(head) = local::get_journal_tx_head(r, meta, first)? else {
            return Ok(());
        };
        self.gens.insert(head.gen);
        let Some(spec_seq) = head.spec_seq else {
            return Ok(());
        };
        if let Some(v) = r.get(&meta.spec, seq_key(spec_seq))? {
            let touched = row_touches(r, meta, &crate::record::from_bytes_exact::<SpecRow>(&v)?)?;
            self.add(&touched);
        }
        Ok(())
    }

    /// Every outstanding transaction of an origin `r` holds. Returns how
    /// many captured ones it read.
    fn add_all(&mut self, r: &impl Readable, meta: &Meta) -> Result<usize, MetaError> {
        let mut rows = 0;
        if counter_get(r, &meta.local, KV_LOCAL_SPEC_COUNT)? == 0
            && counter_get(r, &meta.local, KV_UNCAPTURED_TX_COUNT)? == 0
        {
            return Ok(rows);
        }
        for (_, head) in local::read_journal_tx_heads(r, meta)? {
            if head.gen == 0 {
                continue;
            }
            self.gens.insert(head.gen);
            let Some(spec_seq) = head.spec_seq else {
                continue;
            };
            if let Some(v) = r.get(&meta.spec, seq_key(spec_seq))? {
                let touched =
                    row_touches(r, meta, &crate::record::from_bytes_exact::<SpecRow>(&v)?)?;
                self.add(&touched);
                rows += 1;
            }
        }
        Ok(rows)
    }
}

/// [`DelegRows`], built (or rebuilt), and with every noted transaction
/// read, as described there.
fn deleg_rows_ready<'a>(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    rows: &'a mut DelegRows,
) -> Result<&'a mut DelegSummary, MetaError> {
    let stale = rows
        .built
        .as_ref()
        .is_none_or(|s| s.added > s.rebuild_after);
    if stale {
        let mut summary = DelegSummary::default();
        let committed = summary.add_all(&meta.db.read_tx(), meta)?;
        let own = summary.add_all(tx, meta)?;
        summary.added = 0;
        summary.rebuild_after = DELEG_ROWS_REBUILD_MIN.max(2 * committed.max(own));
        rows.built = Some(summary);
    }
    let summary = rows.built.as_mut().expect("built");
    if !summary.pending.is_empty() {
        let pending = std::mem::take(&mut summary.pending);
        let snapshot = meta.db.read_tx();
        for first in pending {
            summary.add_first(tx, meta, first)?;
            summary.add_first(&snapshot, meta, first)?;
        }
    }
    Ok(summary)
}

/// A journal transaction of delegation origin `gen` was journaled at
/// journal seq `first` (in the calling transaction): noted in
/// [`DelegRows`] (nothing to do while the summary is not built).
///
/// `fresh`: it is the only captured row of a delegation origin the
/// calling transaction sees. Everything the summary holds is then of
/// rows gone since (retired or stranded), and it is dropped, to be built
/// at the next use from the store as it is then: otherwise a delegate
/// that once held a long stream would keep every key of it for good, and
/// a later segment on any of them would read its whole new stream again.
/// Dropping is always sound (the build reads both views, so rows the
/// calling transaction took out and does not commit are seen).
pub(crate) fn note_deleg_tx(meta: &Meta, first: u64, gen: u64, fresh: bool) {
    let mut rows = meta.deleg_rows.lock().unwrap();
    if fresh {
        rows.built = None;
        return;
    }
    if let Some(summary) = rows.built.as_mut() {
        summary.gens.insert(gen);
        summary.pending.push(first);
        // Nothing has tailed a segment for a long while: built afresh
        // at the next use instead.
        if summary.pending.len() > DELEG_ROWS_PENDING_MAX {
            rows.built = None;
        }
    }
}

/// A redo of a row of delegation origin `gen`: what it touches now joins
/// [`DelegRows`].
fn note_deleg_touches(meta: &Meta, gen: u64, touched: &TouchSet) {
    if let Some(summary) = meta.deleg_rows.lock().unwrap().built.as_mut() {
        summary.gens.insert(gen);
        summary.add(touched);
    }
}

/// Whether a journal transaction of a delegation origin may touch what
/// `touch` names (`false`: none does).
fn deleg_rows_may_overlap(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    touch: &TouchSet,
) -> Result<bool, MetaError> {
    let mut rows = meta.deleg_rows.lock().unwrap();
    let union = &deleg_rows_ready(tx, meta, &mut rows)?.touch;
    // `union.overlaps(touch)`, looked up from the segment's (small) side.
    Ok(touch.dentries.iter().any(|d| union.dentries.contains(d))
        || touch
            .inos
            .iter()
            .any(|i| union.inos.contains(i) || union.shared.contains(i))
        || touch.shared.iter().any(|i| union.inos.contains(i)))
}

/// The identities of the streamed entries that a drop in the log names: the strand takes
/// them out.
fn dropped_streamed_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
) -> Result<HashSet<(u64, u64)>, MetaError> {
    let mut out = HashSet::new();
    for (seq, entry) in live_non_local(&*tx, meta)? {
        let LiveEntry::Streamed { ident, .. } = entry else {
            continue;
        };
        let Some(v) = tx.get(&meta.spec, seq_key(seq))? else {
            continue;
        };
        let row: SpecRow = crate::record::from_bytes_exact(&v)?;
        let SpecKind::Streamed {
            epoch,
            first,
            last,
            origin,
            own,
            ..
        } = row.kind
        else {
            continue;
        };
        let rid = own.map(|(rid, ..)| rid);
        let says = drop_says_tx(&*tx, meta, epoch, (first, last), rid, &row.records)?;
        if says == DropSays::Nothing {
            continue;
        }
        out.insert(ident);
        let mut held = crate::MemberTx::from_backup(crate::BackupTx {
            first,
            last,
            records: row.records,
            origin,
        });
        held.rid = rid;
        row_goes_tx(tx, meta, epoch, &held, says)?;
    }
    Ok(out)
}

/// ADR-59 part B (drop contiguity): the first journal seqs of this node's own
/// outstanding stream rows (not a root's appends) at a position a `DropHeld`
/// of `records` fills.
fn filled_own_rows_tx(
    r: &impl Readable,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<HashSet<u64>, MetaError> {
    let mut out = HashSet::new();
    // (Not the rows a drop of this node names: its own apply strands them.)
    let named: HashSet<u64> = if records.iter().any(|rec| !rec.stream_fills().is_empty()) {
        super::held::stream_drops_tx(r, meta)?
            .into_iter()
            .flat_map(|(_, _, named)| named)
            .collect()
    } else {
        HashSet::new()
    };
    for (gen, idx) in records.iter().flat_map(|rec| rec.stream_fills()) {
        for found in local::journal_origins_at(r, meta, *gen, *idx)? {
            if named.contains(&found) {
                continue;
            }
            let Some(row) = local::get_journal_tx(r, meta, found)? else {
                continue;
            };
            if !row.appended {
                out.insert(found);
            }
        }
    }
    Ok(out)
}

/// The origins in `origins` whose generation may have a transaction in
/// this journal (the others have none).
pub(crate) fn deleg_origins_held(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    origins: &[(u64, u64)],
) -> Result<HashSet<(u64, u64)>, MetaError> {
    let mut rows = meta.deleg_rows.lock().unwrap();
    let summary = deleg_rows_ready(tx, meta, &mut rows)?;
    Ok(origins
        .iter()
        .filter(|(gen, _)| *gen != 0 && summary.gens.contains(gen))
        .copied()
        .collect())
}

/// [`TouchSet::from_records`] of records arriving from the log, plus the
/// non-directory inodes the names they remove or replace resolve to here
/// (see [`captured_files`]: the other side of the same gap).
fn incoming_touches(
    r: &impl Readable,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<TouchSet, MetaError> {
    let mut set = TouchSet::from_records(records.iter());
    let target = |parent: u64, name: &str, set: &mut TouchSet| -> Result<(), MetaError> {
        if let Some(d) = ns::get_dentry_record(r, &meta.ns, parent, name)? {
            if d.kind != constellation_mtree::record::Kind::Dir {
                set.inos.insert(d.ino);
            }
        }
        Ok(())
    };
    for rec in records {
        match rec {
            LogRecord::Unlink { parent, name, .. } | LogRecord::Rmdir { parent, name, .. } => {
                target(*parent, name, &mut set)?
            }
            LogRecord::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | LogRecord::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                target(*parent, name, &mut set)?;
                target(*new_parent, new_name, &mut set)?;
            }
            _ => {}
        }
    }
    Ok(set)
}

/// Plan 30 §M9: where [`Meta::install_streamed`] must rewind from to put
/// a streamed transaction in its log place, or `None` when installing it
/// at the end (or adopting the shadow `adopt` in place) gives the same
/// state. The stream is contiguous from the applied log, so every
/// outstanding shadow (its reply here, its transaction not streamed yet)
/// and `Local` row is later in the log than the transaction the stream
/// delivers now, except a delegate's own `Local` row whose append by this
/// root the stream delivered already (L1: [`row_is_ordered_at`], earlier
/// than everything the stream delivers after it), and everything tailed or
/// streamed is earlier than a shadow the stream confirms now (hints: see
/// [`row_is_ordered`]). Out of place:
/// - the transaction (not this node's) overlaps an outstanding shadow or
///   `Local` row at or after the oldest outstanding shadow;
/// - the confirmed shadow `adopt` overlaps a tailed, streamed or hint row
///   installed after it, or an outstanding shadow or `Local` row
///   installed before it.
fn streamed_out_of_place(
    r: &impl Readable,
    meta: &Meta,
    snap: &mut LiveSnap,
    epoch: u64,
    adopt: Option<u64>,
    records: &[LogRecord],
) -> Result<Option<u64>, MetaError> {
    snap.check(r, meta, "streamed_out_of_place");
    let Some(cutoff) = snap
        .non_local
        .iter()
        .filter(|(_, entry)| matches!(entry, LiveEntry::Shadow { .. }))
        .map(|(seq, _)| *seq)
        .min()
    else {
        return Ok(None);
    };
    let live = snap.map(r, meta)?;
    snap.check(r, meta, "streamed_out_of_place (Local rows)");
    let rows = read_rows_from(r, &meta.spec, cutoff)?;
    let touches = match adopt {
        Some(x) => match rows.iter().find(|(seq, _)| *seq == x) {
            Some((_, row)) => TouchSet::from_records(row.records.iter()),
            None => return Ok(None),
        },
        None => incoming_touches(r, meta, records)?,
    };
    let mut marks = DelegMarks::new();
    for (seq, row) in &rows {
        // Lazily: a row's order is read only when the arm needs it, and
        // the arms that need it for live rows only test those.
        let misplaced = match adopt {
            Some(x) if *seq == x => false,
            Some(x) if *seq > x => row_is_ordered_at(r, meta, row, epoch, &mut marks)?,
            Some(_) | None => {
                live.contains_key(seq) && !row_is_ordered_at(r, meta, row, epoch, &mut marks)?
            }
        };
        if misplaced && row_touches(r, meta, row)?.overlaps(&touches) {
            return Ok(Some(cutoff));
        }
    }
    Ok(None)
}

/// The records that change the namespace: a transaction's identity as an
/// effect, without its outcome rows (`Completed`, `Refused`, `InboxAck`)
/// and `Atime`. A shadow's records are its reply's `applied` list; the
/// stream's are the holder's journal rows.
pub(super) fn same_effect(a: &[LogRecord], b: &[LogRecord]) -> bool {
    let effect = |rec: &&LogRecord| {
        !matches!(
            rec,
            LogRecord::Completed { .. }
                | LogRecord::Refused { .. }
                | LogRecord::InboxAck { .. }
                | LogRecord::Atime { .. }
        )
    };
    a.iter().filter(effect).eq(b.iter().filter(effect))
}

/// [`Meta::install_streamed`]'s reordering, inside the caller's
/// transaction: roll every row from `cutoff` back, then redo in the log's
/// order — the tailed, streamed and hint rows (their relative order
/// kept), the streamed transaction (the confirmed shadow, now `Streamed`,
/// or a fresh row), then the outstanding shadows and `Local` rows (their
/// relative order kept). Every redone row moves to a fresh `spec_seq`.
/// Retired speculation is dropped as in [`rewind_tx`]. Usage moves are
/// staged into `staged`.
fn insert_streamed_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    snap: &mut LiveSnap,
    cutoff: u64,
    t: StreamedTx<'_>,
) -> Result<(), MetaError> {
    snap.check(&*tx, meta, "insert_streamed_tx");
    let mut live = snap.map(&*tx, meta)?;
    snap.check(&*tx, meta, "insert_streamed_tx (Local rows)");
    let rows = read_rows_from(tx, &meta.spec, cutoff)?;
    let plain = meta.dirty_for_ns();
    for (_, row) in rows.iter().rev() {
        for (key, before) in row.before.iter().rev() {
            restore_key_tx(tx, meta, plain, key, before.as_deref())?;
        }
        staged.adjust(-row.usage.0, -row.usage.1);
    }
    let adopt_seq = t.adopt.as_ref().map(|a| a.0);
    let mut adopted = None;
    let mut ahead = Vec::new();
    let mut behind = Vec::new();
    let mut marks = DelegMarks::new();
    for (seq, row) in rows {
        if Some(seq) == adopt_seq {
            adopted = Some((seq, row));
        } else if row_is_ordered_at(&*tx, meta, &row, t.epoch, &mut marks)? {
            ahead.push((seq, row));
        } else {
            behind.push((seq, row));
        }
    }
    let none = HashSet::new();
    let no_grants = HashSet::new();
    let mut out = Stranded::default();
    for (seq, row) in ahead {
        redo_row_tx(
            tx,
            meta,
            staged,
            &live,
            &none,
            &mut out,
            true,
            seq,
            row,
            &no_grants,
            Strand::PLAIN,
        )?;
    }
    match (adopted, t.adopt) {
        (Some((seq, mut row)), Some((_, rid, op, tag))) => {
            row.kind = SpecKind::Streamed {
                epoch: t.epoch,
                first: t.first,
                last: t.last,
                source: t.source,
                gated: t.gated || matches!(row.kind, SpecKind::Shadow { gated: true, .. }),
                origin: t.origin,
                own: Some((rid, op, tag)),
            };
            // The transaction's records are what the redo applies: the
            // shadow's were its reply's, which may carry less (a dedup
            // reply carries none; see `Meta::install_streamed`).
            row.records = t.records.to_vec();
            live.insert(
                seq,
                LiveEntry::Streamed {
                    epoch: t.epoch,
                    ident: super::member::tail_identity(t.records).unwrap_or((t.epoch, t.first)),
                    last: t.last,
                    gated: t.gated,
                },
            );
            redo_row_tx(
                tx,
                meta,
                staged,
                &live,
                &none,
                &mut out,
                true,
                seq,
                row,
                &no_grants,
                Strand::PLAIN,
            )?;
        }
        (None, None) => {
            let capture = Capture::new();
            let row_staged = UsageTracker::staging();
            let (_, applied) = {
                let cx = ApplyCx {
                    dirty: meta.dirty_capturing(&capture),
                    durable: false,
                    logged: false,
                };
                apply_batch_tx(
                    tx,
                    meta,
                    cx,
                    t.records,
                    &TouchSet::default(),
                    &row_staged,
                    true,
                )?
            };
            let usage = row_staged.raw_delta();
            staged.adjust(usage.0, usage.1);
            record_tx(
                tx,
                meta,
                SpecKind::Streamed {
                    epoch: t.epoch,
                    first: t.first,
                    last: t.last,
                    source: t.source,
                    gated: t.gated,
                    origin: t.origin,
                    own: None,
                },
                applied,
                capture.finish(),
                usage,
            )?;
        }
        _ => {
            return Err(MetaError::Invalid(format!(
                "streamed transaction {}..={}: the shadow it confirms is not at or after {cutoff}",
                t.first, t.last
            )))
        }
    }
    for (seq, row) in behind {
        redo_row_tx(
            tx,
            meta,
            staged,
            &live,
            &none,
            &mut out,
            true,
            seq,
            row,
            &no_grants,
            Strand::PLAIN,
        )?;
    }
    Ok(())
}

/// What [`unwind_shadow_for_append_tx`] leaves for the root's append to
/// redo once its own `Local` row is recorded: the shadows installed after
/// the one the append replaces, and the live entries as they were read
/// before the unwind (a redone row's entry moves with it).
pub(crate) struct AppendUnwind {
    live: HashMap<u64, LiveEntry>,
    behind: Vec<(u64, SpecRow)>,
}

/// Plan 45 §12 O1: the root is about to append a delegate's transaction
/// for `rid` (`Meta::apply_delegate_tx`) while it holds a live shadow of
/// that same rid — it forwarded the op to the delegate and installed the
/// reply. The shadow *is* that transaction's effect, installed ahead of
/// the stream; appending the records on top applies the op twice, over
/// whatever the root installed after the shadow (a second exchange of the
/// pair swapped back, a `create a` after `rename a b` moved over `b`).
/// The skip by state (`LogRecord::Exchange`'s inodes) only caught the
/// immediate repeat. So the shadow is taken out, by rid, and the append
/// goes in its place — the segment path's rewind (a shadow a segment
/// completes is rolled back and the segment applied in its place), for a
/// `Local` insertion. `install_streamed` adopts a shadow by rid the same
/// way.
///
/// The append's row goes after every other `Local` row (its journal rows
/// are the newest, and captured rows' `spec_seq`s must rise with journal
/// order: `local::first_captured_from`, hence compaction, relies on it)
/// and before the shadows that followed the replaced one. That is the
/// log's order at a root: its journal is the log's next rows in order
/// (tailed and shipped `Foreign` rows are in the log already), and a
/// live shadow is a delegate's row not appended yet, which joins the
/// journal after everything in it. Hints stay with the journaled rows,
/// in place: a hint never overlaps the speculation live at its install
/// (`Meta::install_hint_from`), so moving the shadows past it changes no
/// key it holds.
///
/// Two shapes, in the caller's transaction, before it opens its
/// `Local` bracket:
/// - nothing installed after the shadow touches its keys or the
///   append's: only the shadow's before-images are restored (the later
///   rows left those keys alone), and the append goes at the end;
/// - otherwise every row from the shadow on is rolled back, the
///   non-shadow rows are redone (fresh `spec_seq`s, their order kept),
///   and the later shadows are returned for [`redo_after_append_tx`],
///   which the caller runs once the append's row is recorded.
///
/// The shadow is dropped, not stranded: nothing is queued (the append is
/// its op, completing the rid) and nothing counts as rolled back. `None`:
/// no live shadow of `rid` here.
pub(crate) fn unwind_shadow_for_append_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    rid: Rid,
    records: &[LogRecord],
) -> Result<Option<AppendUnwind>, MetaError> {
    let Some((shadow_seq, ..)) = shadow_row_for(tx, meta, rid)? else {
        return Ok(None);
    };
    let Some(v) = tx.get(&meta.spec, seq_key(shadow_seq))? else {
        return Ok(None);
    };
    let shadow: SpecRow = crate::record::from_bytes_exact(&v)?;
    let later = read_rows_from(tx, &meta.spec, shadow_seq + 1)?;
    let shadow_keys: HashSet<&[u8]> = shadow.before.iter().map(|(k, _)| k.as_slice()).collect();
    let mut touches = incoming_touches(tx, meta, records)?;
    let theirs = row_touches(tx, meta, &shadow)?;
    touches.dentries.extend(theirs.dentries);
    touches.inos.extend(theirs.inos);
    touches.shared.extend(theirs.shared);
    let mut overlap = false;
    for (_, row) in &later {
        if row
            .before
            .iter()
            .any(|(k, _)| shadow_keys.contains(k.as_slice()))
            || row_touches(tx, meta, row)?.overlaps(&touches)
        {
            overlap = true;
            break;
        }
    }
    let drop_shadow = |tx: &mut SingleWriterWriteTx| -> Result<(), MetaError> {
        tx.remove(&meta.spec, seq_key(shadow_seq));
        tx.remove(&meta.spec_live, seq_key(shadow_seq));
        counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, -1)
    };
    let live: HashMap<u64, LiveEntry> = read_live(tx, meta)?.into_iter().collect();
    if !overlap {
        let plain = meta.dirty_for_ns();
        for (key, before) in shadow.before.iter().rev() {
            restore_key_tx(tx, meta, plain, key, before.as_deref())?;
        }
        staged.adjust(-shadow.usage.0, -shadow.usage.1);
        drop_shadow(tx)?;
        tracing::debug!(?rid, shadow_seq, "root append replaces its shadow in place");
        return Ok(Some(AppendUnwind {
            live,
            behind: Vec::new(),
        }));
    }
    let plain = meta.dirty_for_ns();
    for (_, row) in later.iter().rev() {
        for (key, before) in row.before.iter().rev() {
            restore_key_tx(tx, meta, plain, key, before.as_deref())?;
        }
        staged.adjust(-row.usage.0, -row.usage.1);
    }
    for (key, before) in shadow.before.iter().rev() {
        restore_key_tx(tx, meta, plain, key, before.as_deref())?;
    }
    staged.adjust(-shadow.usage.0, -shadow.usage.1);
    drop_shadow(tx)?;
    let (behind, ahead): (Vec<_>, Vec<_>) = later
        .into_iter()
        .partition(|(_, row)| matches!(row.kind, SpecKind::Shadow { .. }));
    let none = HashSet::new();
    let mut out = Stranded::default();
    for (seq, row) in ahead {
        redo_row_tx(
            tx,
            meta,
            staged,
            &live,
            &none,
            &mut out,
            true,
            seq,
            row,
            &none,
            Strand::PLAIN,
        )?;
    }
    tracing::debug!(
        ?rid,
        shadow_seq,
        behind = behind.len(),
        "root append replaces its shadow under later speculation"
    );
    Ok(Some(AppendUnwind { live, behind }))
}

/// The second half of [`unwind_shadow_for_append_tx`]: redo the shadows
/// that followed the replaced one, on top of the append's row, under
/// fresh `spec_seq`s (their order kept).
pub(crate) fn redo_after_append_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    unwind: AppendUnwind,
) -> Result<(), MetaError> {
    let none = HashSet::new();
    let mut out = Stranded::default();
    for (seq, row) in unwind.behind {
        redo_row_tx(
            tx,
            meta,
            staged,
            &unwind.live,
            &none,
            &mut out,
            true,
            seq,
            row,
            &none,
            Strand::PLAIN,
        )?;
    }
    Ok(())
}

/// See [`Meta::streamed_tip`].
fn streamed_tip_tx(r: &impl Readable, meta: &Meta, epoch: u64) -> Result<Option<u64>, MetaError> {
    if counter_get(r, &meta.local, KV_SPEC_LIVE_COUNT)? == 0 {
        return Ok(None);
    }
    Ok(streamed_tip_in(r, meta, &LiveSnap::read(r, meta)?, epoch))
}

/// [`streamed_tip_tx`] over a snapshot the install transaction already
/// holds (a streamed entry is a `spec_live` entry).
fn streamed_tip_in(r: &impl Readable, meta: &Meta, snap: &LiveSnap, epoch: u64) -> Option<u64> {
    snap.check(r, meta, "streamed_tip");
    snap.non_local
        .iter()
        .filter_map(|&(_, entry)| match entry {
            LiveEntry::Streamed { epoch: e, last, .. } if e == epoch => Some(last),
            _ => None,
        })
        .max()
}

/// Whether the log carries `rid`'s outcome already: a row applied from a
/// segment records position 0 in `completed`, a journaled one its journal seq.
fn log_carries(r: &impl Readable, meta: &Meta, rid: &Rid) -> Result<bool, MetaError> {
    Ok(r.get(&meta.completed, rid.to_key())?
        .and_then(|v| {
            v.get(0..8)
                .map(|p| u64::from_be_bytes(p.try_into().expect("8 bytes")))
        })
        .is_some_and(|position| position == 0))
}

/// Roll back and take out every outstanding entry `strands` selects (see
/// [`rewind_tx`]).
/// Seed 2560 (long-delegated-late-answers): the journal transactions (by
/// first journal seq) that are this node's appends, as the root of an
/// earlier tenure, of a delegate's rows (`gen` != 0, `appended`, and an
/// `epoch` below `epoch`, the tenure of the segment being applied) whose every outcome
/// (`Completed`, `Refused`) the segment carries (`completes`, `refused`)
/// under an identity other than the row's: not by its origin (`origins`;
/// a segment that carries the origin carries the row, and retires it as
/// its own delegate transaction).
///
/// Such a row stays in a deposed root's journal (`LiveEntry::stranded_by`:
/// the delegate re-streams it to the successor, whose segment retires it
/// here by origin, or the log's recall of the generation strands it). When
/// the successor lands the rid by another copy instead (a delegate that
/// took the root and replayed its own rows by rid at its gate, which ends
/// the generation with no record of it in the log), neither happens, and
/// the row would ship with this node's next tenure: the log would carry the
/// rid's outcome twice, and its second copy would apply over later
/// records. The log's outcome is the rid's (exactly once); the row goes
/// (rolled back, the segment applied in its place, not queued). A row of
/// the same transaction with an outcome the segment does not carry keeps
/// the whole transaction (it may be the outcome's only carrier).
///
/// A root's append of a delegate's row is one op with one outcome today
/// (`apply_delegate_tx`), so "every outcome settled" is the one outcome; an
/// outcome the log already carries counts as settled too, so a multi-outcome
/// append whose outcomes land in different segments would still go.
///
/// Found through `completed`: a root's append records its journal seq there
/// (position != 0; one applied from a segment records 0), so the cost is a
/// point read per outcome the segment carries.
fn superseded_root_appends_tx(
    r: &impl Readable,
    meta: &Meta,
    epoch: u64,
    origins: &[(u64, u64)],
    completes: &HashSet<Rid>,
    refused: &HashSet<Rid>,
) -> Result<HashSet<u64>, MetaError> {
    let mut out = HashSet::new();
    if (completes.is_empty() && refused.is_empty())
        || counter_get(r, &meta.local, KV_DELEG_SPEC_COUNT)? == 0
    {
        return Ok(out);
    }
    let settled = |rid: &Rid| -> Result<bool, MetaError> {
        Ok(completes.contains(rid) || refused.contains(rid) || log_carries(r, meta, rid)?)
    };
    for rid in completes.iter().chain(refused.iter()) {
        let position = r
            .get(&meta.completed, rid.to_key())?
            .and_then(|v| {
                v.get(0..8)
                    .map(|p| u64::from_be_bytes(p.try_into().expect("8 bytes")))
            })
            .unwrap_or(0);
        if position == 0 {
            continue;
        }
        let Some(guard) = r
            .range(&meta.journal_tx, ..=local::tx_key(position))
            .next_back()
        else {
            continue;
        };
        let (k, v) = guard.into_inner()?;
        let first = local::decode_tx_key(&k)?;
        let head: local::JournalTxHead = postcard::from_bytes(&v)?;
        if head.last < position
            || head.gen == 0
            || !head.appended
            || head.epoch >= epoch
            || head.spec_seq.is_none()
            || origins.contains(&(head.gen, head.idx))
        {
            continue;
        }
        let records = local::journal_records(r, meta, first, head.last)?;
        let outcomes: Vec<&Rid> = records
            .iter()
            .filter_map(|(_, rec)| match rec {
                LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => Some(rid),
                _ => None,
            })
            .collect();
        // A root appends one delegate row as one op with one outcome
        // (`apply_delegate_tx`); a multi-outcome append would have to be
        // settled across segments (`settled` counts the log's), so fail
        // loudly in tests rather than ship twice.
        debug_assert!(
            outcomes.len() <= 1,
            "a root's append of a delegate's row carries one outcome"
        );
        let mut all = !outcomes.is_empty();
        for rid in &outcomes {
            if !settled(rid)? {
                all = false;
                break;
            }
        }
        if all {
            out.insert(first);
        }
    }
    if !out.is_empty() {
        tracing::info!(
            epoch,
            firsts = ?out,
            "a segment carries the outcomes of a past tenure's appends of delegate rows: superseded"
        );
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn strand_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    strands: impl Fn(&LiveEntry) -> bool,
    member: bool,
    hold: bool,
    gate: Option<(u64, &RefCell<Vec<LeftQueue>>)>,
    quiet: impl Fn(&LiveEntry) -> bool,
) -> Result<Stranded, MetaError> {
    let strand = Strand {
        member,
        hold,
        gate,
        ..Strand::PLAIN
    };
    strand_as_tx(tx, meta, staged, strands, quiet, strand)
}

/// Whether a program may have been told that the delegate's change `row`, which the log's end
/// of the delegation leaves out, is saved (ADR-170). Told by the end, not by the row: its
/// class says how it was to be answered, not whether it was. Every answered row is within the
/// cut, for the root journaled it or the end waited for the group's copy; but not where an
/// operator gave rows up.
fn may_be_answered_tx(
    r: &impl Readable,
    meta: &Meta,
    strand: Strand<'_>,
    row: &local::JournalTx,
) -> Result<bool, MetaError> {
    let cut = kv_number_tx(r, &meta.local, &local::deleg_void_cut_key(row.gen))?;
    let causeless =
        (strand.lost_from).is_some_and(|l| l.get(&row.gen).is_some_and(|i| *i <= row.idx));
    Ok(strand.given_up || causeless || cut.is_none_or(|cut| row.idx <= cut))
}

/// The first change of the own stream `gen` that rests on one of another stream which ended
/// without that one, or which the log doesn't have. The stream ends below it, however it ends,
/// and it or a later one may have been answered from the copy of this stream's group.
fn first_without_cause_tx(
    r: &impl Readable,
    meta: &Meta,
    gen: u64,
) -> Result<Option<u64>, MetaError> {
    for at in local::journal_origins_from(r, meta, gen, 0)? {
        let (idx, first) = at?;
        let row = local::get_journal_tx(r, meta, first)?;
        let Some(row) = row.filter(|row| !row.appended) else {
            continue;
        };
        for (other, at) in row.deps.streams.iter().filter(|(g, _)| *g != gen) {
            // (The delegate may know that end from a root whose own rows never got there.)
            let has = match kv_number_tx(r, &meta.local, &local::deleg_void_cut_key(other))? {
                Some(cut) => cut,
                None => {
                    let has = kv_number_tx(r, &meta.local, &local::deleg_log_idx_key(other))?;
                    has.unwrap_or(0)
                }
            };
            if at > has {
                return Ok(Some(idx));
            }
        }
    }
    Ok(None)
}

/// The log ended the delegations `gens`: what this node still has of them is taken out.
/// `given_up`: an operator gave rows up with it (`LogRecord::GroupAbandoned`).
fn strand_ended_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    gens: &HashSet<u64>,
    given_up: bool,
) -> Result<Stranded, MetaError> {
    let mut lost_from = HashMap::new();
    for gen in gens {
        if let Some(idx) = first_without_cause_tx(&*tx, meta, *gen)? {
            lost_from.insert(*gen, idx);
        }
    }
    let strand = Strand {
        recall: true,
        given_up,
        lost_from: Some(&lost_from),
        ..Strand::PLAIN
    };
    let ended = |entry: &LiveEntry| entry.stranded_by_recall(gens);
    strand_as_tx(tx, meta, staged, ended, |_| false, strand)
}

fn strand_as_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    strands: impl Fn(&LiveEntry) -> bool,
    quiet: impl Fn(&LiveEntry) -> bool,
    strand: Strand<'_>,
) -> Result<Stranded, MetaError> {
    let live: HashMap<u64, LiveEntry> = read_live(tx, meta)?.into_iter().collect();
    let stranded: HashSet<u64> = live
        .iter()
        .filter(|(_, entry)| strands(entry))
        .map(|(seq, _)| *seq)
        .collect();
    let Some(&cutoff) = stranded.iter().min() else {
        return Ok(Stranded::default());
    };
    let quiet: HashSet<u64> = stranded
        .iter()
        .copied()
        .filter(|seq| live.get(seq).is_some_and(&quiet))
        .collect();
    let strand = Strand {
        quiet: Some(&quiet),
        ..strand
    };
    Ok(rewind_tx(tx, meta, staged, &live, &stranded, cutoff, strand, None)?.0)
}

/// Whether a replica that has applied the log through `applied_seq` —
/// and, with it, the shipping tenures' journals through its recorded
/// journal position, joined with `segment`'s (the segment being applied,
/// whose position is recorded only at the end of its transaction) —
/// holds everything a hint's refusal was evaluated at (`at`), and so the
/// hint's entry, or what the log did to it since.
///
/// Not `at`'s next segment (`Position::hint_floor`), the rule before: a
/// holder answers with the last segment it *confirmed* shipped plus its
/// unshipped journal, so a segment already on its way to S3 — cut before
/// the winner's `Create` was journaled — is that next segment, and does
/// not carry the entry. Retired by it, the hint stayed only as long as
/// nothing rolled it back; the first rewind that reached it (the loser's
/// own earlier write, completed by that very segment) dropped it as
/// "carried by the segment", and the file the loser had just opened was
/// gone from its replica until the next segment: `fstat` answered
/// `ENOENT`, and a `close` meanwhile took the file for unlinked and never
/// published its write (harness `concurrent-create-no-excl`).
fn hint_reached(
    r: &impl Readable,
    meta: &Meta,
    at: &Position,
    applied_seq: u64,
    segment: Option<JournalPos>,
) -> Result<bool, MetaError> {
    if applied_seq < at.seq {
        return Ok(false);
    }
    if let Some(pending) = at.pending {
        let applied = crate::store::applied_pos_at(r, &meta.local)?.max(segment);
        if applied < Some(pending) {
            return Ok(false);
        }
    }
    // Plan 30 §M11: a delegate's refusal names the stream rows it held;
    // the log carries them once the root appended them (the persisted
    // per-generation index `apply_segment_rows` raises first).
    for (gen, idx) in at.streams.iter() {
        let logged = kv_get_tx(r, &meta.local, &local::deleg_log_idx_key(gen))?
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        if logged < idx {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The keys a segment's records change *after* position `at`: what a
/// replica that holds `at` has not seen yet. A segment at or below
/// `at.seq` is wholly inside it. Above it, a row of the answering
/// holder's tenure at or below `at.pending` was in its journal, and a
/// delegate's row at or below `at.streams`' index for its generation was
/// in the delegate's stream; anything else came later. (`rows`/`origins`
/// pair with the non-`Atime` records, in order; a segment without them
/// counts as within `at`, never as a later change.)
fn touched_after(
    at: &Position,
    seq: u64,
    epoch: u64,
    rows: &[u64],
    origins: &[(u64, u64)],
    records: &[LogRecord],
) -> TouchSet {
    let mut out = TouchSet::default();
    if seq <= at.seq || rows.is_empty() {
        return out;
    }
    let journaled = |jseq: u64| {
        at.pending
            .is_some_and(|p| epoch < p.epoch || (epoch == p.epoch && jseq <= p.jseq))
    };
    let mut row = 0;
    for rec in records {
        if matches!(rec, LogRecord::Atime { .. }) {
            continue;
        }
        let jseq = rows.get(row).copied();
        let (gen, idx) = origins.get(row).copied().unwrap_or((0, 0));
        row += 1;
        let streamed = gen != 0 && at.streams.get(gen).is_some_and(|held| idx <= held);
        if !(jseq.is_some_and(journaled) || streamed) {
            out.add(rec);
        }
    }
    out
}

/// Whether `later` (a segment's [`touched_after`]) changes the entry a
/// hint's `records` install: its name or its inode. Not its parent's
/// times — a create next to it says nothing about the entry.
fn supersedes(later: &TouchSet, records: &[LogRecord]) -> bool {
    let entry = TouchSet::from_records(records.iter());
    entry.dentries.iter().any(|d| later.dentries.contains(d))
        || entry.inos.iter().any(|i| later.inos.contains(i))
}

/// Retire every outstanding shadow whose rid `completes` names and every
/// hint the applied state has reached ([`hint_reached`]; `segment`: the
/// journal position of the segment being applied, if any) or that is in
/// `superseded` (the segment changes its entry after its position). A
/// streamed transaction retires only rows-confirmed
/// (`apply_segment_rows` converts it).
pub(crate) fn retire_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    completes: &HashSet<Rid>,
    applied_seq: u64,
    segment: Option<JournalPos>,
    superseded: &HashSet<u64>,
) -> Result<usize, MetaError> {
    let mut retired = 0;
    if counter_get(tx, &meta.local, KV_SPEC_LIVE_COUNT)? == 0 {
        return Ok(0);
    }
    let floor = counter_get(tx, &meta.local, KV_SPEC_FLOOR)?;
    let entries: Vec<(u64, LiveEntry)> = {
        let mut out = Vec::new();
        for guard in tx.range(&meta.spec_live, seq_key(floor)..) {
            let (k, v) = guard.into_inner()?;
            out.push((decode_seq(&k)?, crate::record::from_bytes_exact(&v)?));
        }
        out
    };
    for (seq, entry) in entries {
        let done = match entry {
            LiveEntry::Shadow { rid, .. } => completes.contains(&rid),
            LiveEntry::Hint { at, .. } => {
                superseded.contains(&seq) || hint_reached(&*tx, meta, &at, applied_seq, segment)?
            }
            // Rows-confirmed entries are converted by `apply_segment_rows`
            // (their records were skipped). One the tenure shipped past
            // without naming its rows was dropped on the holder, and is
            // stranded there before this runs (never confirmed: its
            // effects are not in the log).
            LiveEntry::Streamed { .. } => false,
            LiveEntry::Local { .. } => false,
        };
        if done {
            tx.remove(&meta.spec_live, seq_key(seq));
            retired += 1;
        }
    }
    counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, -(retired as i64))?;
    Ok(retired)
}

/// The `spec_seq` of the oldest outstanding entry of any kind, looking at
/// `Local` transactions from journal seq `local_from` on (the caller knows
/// everything below is gone). Plan 30 §M3b cost: a counter read per kind,
/// plus one row read per kind that has anything outstanding — never a
/// scan of the retired history or of the outstanding backlog.
fn oldest_outstanding(
    r: &impl Readable,
    meta: &Meta,
    local_from: u64,
) -> Result<Option<u64>, MetaError> {
    let shadow = if counter_get(r, &meta.local, KV_SPEC_LIVE_COUNT)? > 0 {
        let floor = counter_get(r, &meta.local, KV_SPEC_FLOOR)?;
        match r.range(&meta.spec_live, seq_key(floor)..).next() {
            Some(guard) => Some(decode_seq(&guard.into_inner()?.0)?),
            None => None,
        }
    } else {
        None
    };
    // `journal_tx` is in journal order, and captured transactions' rows
    // are in the same order in `spec` (a renumbering keeps it), so the
    // first captured one is the oldest.
    let local = if counter_get(r, &meta.local, KV_LOCAL_SPEC_COUNT)? > 0 {
        local::first_captured_from(r, meta, local_from)?
    } else {
        None
    };
    Ok(match (shadow, local) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    })
}

/// Delete every row older than the oldest outstanding entry — all of
/// them when nothing is outstanding — and raise `spec_floor` to match.
/// Ranges from the floor, so the cost is the rows it deletes (plus any
/// tombstones a rollback or renumbering left in that window), never the
/// history deleted by earlier compactions.
fn compact_tx(tx: &mut SingleWriterWriteTx, meta: &Meta, local_from: u64) -> Result<(), MetaError> {
    let floor = counter_get(tx, &meta.local, KV_SPEC_FLOOR)?;
    let upto = match oldest_outstanding(tx, meta, local_from)? {
        Some(first_live) => first_live,
        // Nothing outstanding: every row may go, up to the next seq the
        // counter will hand out.
        None => match tx.get(&meta.local, KV_NEXT_SPEC_SEQ.as_bytes())? {
            Some(v) => decode_seq(&v)?,
            None => 1,
        },
    };
    if upto <= floor {
        return Ok(());
    }
    let doomed: Vec<Vec<u8>> = tx
        .range(&meta.spec, seq_key(floor)..seq_key(upto))
        .map(|g| g.into_inner().map(|(k, _)| k.to_vec()))
        .collect::<Result<_, _>>()?;
    for key in doomed {
        tx.remove(&meta.spec, key);
    }
    counter_set_tx(tx, &meta.local, KV_SPEC_FLOOR, upto);
    Ok(())
}

/// Where a `journal_tx` scan for outstanding transactions may start: past
/// the acked watermark.
fn journal_from(r: &impl Readable, meta: &Meta) -> Result<u64, MetaError> {
    Ok(crate::store::journal::acked_watermark(r, &meta.local)?.saturating_add(1))
}

/// Whether a journal row of `first..=last` is still here and not in `set`.
fn rows_stay(
    tx: &SingleWriterWriteTx,
    meta: &Meta,
    first: u64,
    last: u64,
    set: &HashSet<u64>,
) -> Result<bool, MetaError> {
    for seq in first..=last {
        if !set.contains(&seq) && tx.get(&meta.journal_ks, seq_key(seq))?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Plan 30 §M3b retirement of this node's own work: the journal rows up
/// to `upto` just shipped (in the segment at `applied_seq`), so every
/// transaction ending at or before it is durable. Called in the ack's
/// transaction, *before* its journal rows are deleted: a retired `Local`
/// row that must survive compaction (something older is still
/// outstanding) is turned into a `Foreign` row carrying its records, so a
/// later rollback past it redoes it as the durable content it now is.
///
/// Plan 30 §M4 (poison-record isolation, `store::held`): a ship may skip
/// held-back transactions, so the shipped set is not always "everything
/// up to `upto`". With `only`, just the transactions it covers retire; a
/// held transaction below `upto` stays outstanding, and every shipped row
/// newer than it becomes a `Foreign` row — shipped out of order, but by
/// construction conflicting with none of its keys (ADR-59: a key they
/// share is a directory's merge on both sides). `None` means everything from
/// the acked watermark through `upto` (`Meta::ack_journal`).
pub(crate) fn retire_local_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    upto: u64,
    applied_seq: u64,
    only: Option<Shipped<'_>>,
) -> Result<Retired, MetaError> {
    // From the acked watermark (not the start of the keyspace): the cost
    // is what just shipped, not everything ever shipped.
    let from = journal_from(tx, meta)?;
    if upto < from {
        return Ok(Retired::default());
    }
    let mut shipped: Vec<(u64, local::JournalTxHead)> = Vec::new();
    // Plan 30 §M4: a transaction in the shipped range that did not ship
    // was held back (`store::held`). Noticed for free on the scan this
    // retirement does anyway, and it is what decides whether any of the
    // held-set work below is needed at all.
    let mut held_below = false;
    for guard in tx.range(&meta.journal_tx, local::tx_key(from)..=local::tx_key(upto)) {
        let (k, v) = guard.into_inner()?;
        let row: local::JournalTxHead = postcard::from_bytes(&v)?;
        let first = local::decode_tx_key(&k)?;
        let in_ship = match only {
            Some(Shipped::Run(start)) => first >= start,
            // A ship carries whole transactions. A set that names only some
            // of one's rows leaves its head for the rows that stay:
            // `local::completed_tx_head` answers from it.
            Some(Shipped::Set(set)) => {
                set.contains(&first) && !rows_stay(tx, meta, first, row.last, set)?
            }
            None => true,
        };
        if row.last <= upto && in_ship {
            shipped.push((first, row));
        } else {
            held_below = true;
        }
    }
    if shipped.is_empty() {
        return Ok(Retired {
            retired: 0,
            held_below,
        });
    }
    let captured = shipped
        .iter()
        .filter(|(_, row)| row.spec_seq.is_some())
        .count();
    for (first, row) in &shipped {
        tx.remove(&meta.journal_tx, local::tx_key(*first));
        local::remove_journal_origin(tx, meta, row.gen, row.idx, *first);
        // A row of a delegation generation that this node shipped itself
        // (a delegate that took the root over and shipped the rows it had
        // journaled as a delegate; a root's own append of a delegate's row
        // is counted at the append, and the raise below is a no-op for it)
        // is in the log from here on. Every other replica counts it at
        // the segment it applies (`apply_segment_rows`), and this node, which
        // applies no segment of its own, counts it here: its `deps` checks
        // read the log's index of the generation, and a row of a later
        // generation that names this one waits for it for good otherwise.
        // Only raised, so a row counted when it was appended stays so.
        if row.gen != 0 {
            local::bump_log_idx_tx(tx, meta, row.gen, row.idx)?;
        }
    }
    counter_add_tx(tx, &meta.local, KV_LOCAL_SPEC_COUNT, -(captured as i64))?;
    let deleg = shipped
        .iter()
        .filter(|(_, row)| row.gen != 0 && row.spec_seq.is_some())
        .count();
    if deleg > 0 {
        counter_add_tx(tx, &meta.local, KV_DELEG_SPEC_COUNT, -(deleg as i64))?;
    }
    counter_add_tx(
        tx,
        &meta.local,
        KV_UNCAPTURED_TX_COUNT,
        -((shipped.len() - captured) as i64),
    )?;
    // A retired row outlives compaction when an older entry is still
    // outstanding: a requester shadow or hint, or (plan 30 §M4) one of
    // this node's own transactions held back below `upto`. Only then does
    // it need converting. `Local` rows otherwise retire in journal order,
    // so with nothing held and no requester entry outstanding there is no
    // boundary and nothing to look up — M3b's fast path, which plan 30 §M4
    // round 1 lost by always computing it from `from` (a counter read per
    // kind plus a `journal_tx` walk over the just-deleted range, twice
    // with the compaction below, on every ack).
    let (boundary, compact_from) = if held_below {
        (oldest_outstanding(tx, meta, from)?, from)
    } else if counter_get(tx, &meta.local, KV_SPEC_LIVE_COUNT)? > 0 {
        (
            oldest_outstanding(tx, meta, upto.saturating_add(1))?,
            upto.saturating_add(1),
        )
    } else {
        (None, upto.saturating_add(1))
    };
    let mut retired = 0;
    for (first, row) in &shipped {
        let Some(seq) = row.spec_seq else { continue };
        retired += 1;
        if !boundary.is_some_and(|b| seq > b) {
            continue;
        }
        if let Some(v) = tx.get(&meta.spec, seq_key(seq))? {
            let mut spec_row: SpecRow = crate::record::from_bytes_exact(&v)?;
            spec_row.kind = SpecKind::Foreign {
                segment_seq: applied_seq,
            };
            spec_row.records = local::journal_records(&*tx, meta, *first, row.last)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            put_row(tx, &meta.spec, seq, &spec_row)?;
        }
    }
    compact_tx(tx, meta, compact_from)?;
    Ok(Retired {
        retired,
        held_below,
    })
}

/// Which journal rows a ship covered, for [`retire_local_tx`] (plan 30
/// §M4): the ordinary contiguous run — checked without building a set —
/// or, when held transactions were skipped, the exact set of seqs.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Shipped<'a> {
    /// Every row from this seq through `upto`.
    Run(u64),
    Set(&'a HashSet<u64>),
}

/// What [`retire_local_tx`] did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Retired {
    /// Captured transactions retired.
    pub retired: usize,
    /// A transaction inside the shipped range did not ship (it is held
    /// back, `store::held`): the journal's acked watermark must stop below
    /// it (`journal::ack_rows_at`).
    pub held_below: bool,
}

/// The earliest before-image of every key touched by the rows from
/// `first` (the oldest outstanding `Local` row) on, for the publisher
/// (`Meta::publish_basis_at`).
///
/// Plan 30 §M4: a `Foreign` row in that range is one of this node's own
/// transactions that shipped while an older one was held back
/// (`store::held`). It is in the log, so its keys keep their current
/// values, which is right only if it conflicts with none of the keys an
/// older outstanding row wrote.
///
/// ADR-59: the ship rule lets a transaction ship past a held one when the
/// only keys they share are ones both write by a directory's commutative
/// merge (`max` times, additive `nlink`). The log prefix of such a key is
/// its value before the first unshipped `Local` row, plus the merges of
/// the rows that shipped: [`LogPrefixView::merge_shipped`] applies them
/// to the view's value (merges commute, so their order does not matter).
/// A shipped row that writes a key of the view exclusively, or merges one
/// that an outstanding row wrote exclusively, cannot be explained that
/// way (the planner never lets it ship past a held row): `None`. So is
/// anything but `Local` and `Foreign` rows in the range: the overlay would
/// not be the log prefix, so the publish defers.
pub(crate) fn local_before_images_from(
    r: &impl Readable,
    meta: &Meta,
    first: u64,
) -> Result<Option<LogPrefixView>, MetaError> {
    let mut view = LogPrefixView::default();
    for (_, row) in read_rows_from(r, &meta.spec, first)? {
        match row.kind {
            SpecKind::Local { .. } => {
                for (key, before) in &row.before {
                    let merged = row
                        .merge
                        .binary_search_by(|(k, _)| k.as_slice().cmp(key.as_slice()))
                        .is_ok();
                    view.note(key, before, merged);
                }
            }
            SpecKind::Foreign { .. } => {
                if row.before.iter().any(|(key, _)| view.contains(key))
                    && !view.merge_shipped(row.before.iter().map(|(key, _)| key), &row.merge)
                {
                    // The planner never lets a row ship past an outstanding
                    // one it conflicts with (`held::conflicts`): counted, an
                    // error in debug builds, and the publish defers.
                    meta.publish_unplaced
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(
                        first,
                        "a shipped row conflicts with an older outstanding write: \
                         the publisher cannot place it, so it defers"
                    );
                    debug_assert!(
                        false,
                        "a shipped row conflicts with an outstanding write of the \
                         publisher's view (held::conflicts is the planner's rule)"
                    );
                    return Ok(None);
                }
            }
            SpecKind::Shadow { .. } | SpecKind::Hint { .. } | SpecKind::Streamed { .. } => {
                return Ok(None)
            }
        }
    }
    Ok(Some(view))
}

/// Of `inos`, those an outstanding transaction here created: an entry the
/// log may not carry (this node's own unshipped one, an accepted or streamed
/// one). A log-built replica that lacks such an inode says nothing about it:
/// the log may never have had it.
pub(crate) fn unsettled_creates_tx(
    r: &impl Readable,
    meta: &Meta,
    inos: &HashSet<Ino>,
) -> Result<HashSet<Ino>, MetaError> {
    let mut out = HashSet::new();
    for (seq, _) in read_live(r, meta)? {
        let Some(v) = r.get(&meta.spec, seq_key(seq))? else {
            // No before-images to tell by: nothing is known to be settled.
            return Ok(inos.clone());
        };
        let row = crate::record::from_bytes_exact::<SpecRow>(&v)?;
        for (key, before) in &row.before {
            if let (Ok(keys::Key::Inode { ino }), None) = (keys::Key::parse(key), before) {
                if inos.contains(&ino) {
                    out.insert(ino);
                }
            }
        }
    }
    for (first, row) in local::read_journal_txs(r, meta)? {
        if row.spec_seq.is_some() {
            continue;
        }
        for (_, rec) in local::journal_records(r, meta, first, row.last)? {
            out.extend(crate::replay::primary_ino(&rec).filter(|ino| inos.contains(ino)));
        }
    }
    Ok(out)
}

/// The namespace is about to be replaced wholesale from a side replica
/// built from the shared log (a deposed holder's fallback rebuild, plan
/// 30 §M3b): every before-image here is meaningless against it. Queue the
/// outstanding shadows and every one of this node's unshipped
/// transactions for replay by rid (their effects are not in the log-built
/// namespace; M2 dedup makes a replay of one that did land harmless),
/// except a gated append of a delegate's row, which its generation
/// re-delivers (`Strand::rebuild`), and drop everything else.
pub(crate) fn reset_for_rebuilt_ns_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rebuilt_pos: Option<crate::session::JournalPos>,
) -> Result<(), MetaError> {
    let live = read_live(tx, meta)?;
    // Plan 43 C1-4: a committed shadow or streamed transaction is not this
    // node's to re-execute and not to drop: dropping it would show a
    // committed effect disappearing to this node's clients, and queueing it
    // would execute a row its group holds a second time. It is re-installed
    // on the rebuilt namespace below, unless the log the rebuild carries
    // completes it or (a streamed one) carries it by position: the rebuilt
    // log's applied position (`rebuilt_pos`) and what it says of each
    // epoch's tail (`member::log_carries_tx`).
    let mut kept: Vec<(u64, LiveEntry)> = Vec::new();
    for (seq, entry) in &live {
        // (Not a delegate's committed answer's shadow, `gen` != 0: the
        // rebuilt log may have ended its generation below the row already,
        // and no later segment would then strand it; it is queued as
        // before, held while the generation is live.)
        if entry.gated()
            && matches!(
                entry,
                LiveEntry::Shadow { gen: 0, .. } | LiveEntry::Streamed { .. }
            )
        {
            kept.push((*seq, *entry));
            continue;
        }
        if let LiveEntry::Shadow { .. } = entry {
            if let Some(v) = tx.get(&meta.spec, seq_key(*seq))? {
                let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                if let SpecKind::Shadow {
                    rid,
                    op,
                    gen,
                    lock_tag,
                    ..
                } = row.kind
                {
                    let key = enqueue_replay_gen_tx(
                        tx,
                        meta,
                        row.origin,
                        rid,
                        op,
                        lock_tag,
                        gen,
                        &row.before,
                    )?;
                    note_replay_origin_tx(tx, meta, key, (None, 0), &row.before)?;
                }
            }
            tx.remove(&meta.spec_live, seq_key(*seq));
        }
        if let LiveEntry::Hint { .. } | LiveEntry::Streamed { .. } = entry {
            tx.remove(&meta.spec_live, seq_key(*seq));
        }
    }
    counter_set_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, kept.len() as u64);
    let journal = local::read_journal_txs(&*tx, meta)?;
    let undone = undone_grants(&*tx, meta, journal.iter().map(|(first, _)| *first))?;
    // M2: every transaction's `deps` on the delegates' rows ahead of it,
    // from the whole journal. The loop below takes each row out before the
    // next is examined, so a pass that read them as it went would find
    // none; a root's own replay must still wait for the delegate rows it
    // was ordered after, above all the ones this pass drops
    // (`Strand::rebuild`), which no queue entry orders it behind. The
    // empty case is a deposed root's retention rebuild (no epoch strand
    // before it) and the own rows the epoch strand leaves; on
    // `recover_deposed` that strand already orders the captured own rows.
    let deps_of = stranded_deps_by_tx(&*tx, meta, &undone)?;
    for (first, row) in journal {
        let (key, before) = match row.spec_seq {
            Some(seq) => match tx.get(&meta.spec, seq_key(seq))? {
                Some(v) => {
                    let spec_row = crate::record::from_bytes_exact::<SpecRow>(&v)?;
                    (spec_row.origin, spec_row.before)
                }
                None => (seq, Vec::new()),
            },
            None => (next_spec_seq_tx(tx, &meta.local)?, Vec::new()),
        };
        strand_local_tx(
            tx,
            meta,
            first,
            key,
            &before,
            &undone,
            Strand {
                member: true,
                quiet: None,
                recall: false,
                given_up: false,
                hold: true,
                deps_of: Some(&deps_of),
                superseded: false,
                lost_from: None,
                gate: None,
                redo_skipped: None,
            },
        )?;
    }
    // The committed entries, in their spec order, on the rebuilt namespace.
    kept.sort_by_key(|(seq, _)| *seq);
    let kept_live: HashMap<u64, LiveEntry> = kept.iter().copied().collect();
    let mut out = Stranded::default();
    for (seq, entry) in kept {
        let Some(v) = tx.get(&meta.spec, seq_key(seq))? else {
            tx.remove(&meta.spec_live, seq_key(seq));
            counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, -1)?;
            continue;
        };
        let row: SpecRow = crate::record::from_bytes_exact(&v)?;
        let completing: Option<Rid> = match &row.kind {
            SpecKind::Shadow { rid, .. } => Some(*rid),
            _ => row.records.iter().find_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            }),
        };
        let in_log = match completing {
            Some(rid) => tx
                .get(&meta.completed, rid.to_key())?
                .and_then(|v| {
                    v.get(0..8)
                        .map(|p| u64::from_be_bytes(p.try_into().expect("8 bytes")))
                })
                .is_some_and(|position| position == 0),
            None => false,
        };
        // A streamed transaction the rebuilt log carries by position (its
        // own epoch's segments, or a successor's re-ship naming its
        // identity): retired too. Matched by rid alone, one that completes
        // none was redone over the namespace holding it already.
        let in_log = in_log
            || match entry {
                LiveEntry::Streamed {
                    epoch, ident, last, ..
                } => {
                    // (A row that was taken over has a record per number. If one is missing here,
                    // this is too high, and no note of the log matches.)
                    let first = match ident {
                        (e, first) if e == epoch => first,
                        _ => (last + 1).saturating_sub(row.records.len() as u64),
                    };
                    rebuilt_pos.is_some_and(|p| p.epoch == epoch && p.jseq >= last)
                        || super::member::log_carries_tx(
                            &*tx,
                            meta,
                            epoch,
                            (first, last),
                            &row.records,
                        )?
                }
                _ => false,
            };
        if in_log {
            // The rebuilt log carries it: retired.
            tx.remove(&meta.spec, seq_key(seq));
            tx.remove(&meta.spec_live, seq_key(seq));
            counter_add_tx(tx, &meta.local, KV_SPEC_LIVE_COUNT, -1)?;
            continue;
        }
        redo_row_tx(
            tx,
            meta,
            &UsageTracker::staging(),
            &kept_live,
            &HashSet::new(),
            &mut out,
            false,
            seq,
            row,
            &HashSet::new(),
            Strand::PLAIN,
        )?;
    }
    // Every journaled transaction is gone now: drop every row.
    let from = journal_from(tx, meta)?;
    compact_tx(tx, meta, from)?;
    Ok(())
}

// ------------------------------------------------- poison isolation

/// The `ns` keys a captured row touched, which of them it wrote only by a
/// directory's merge (ADR-59), and the `spec_seq` it was first recorded
/// under.
pub(crate) struct RowKeys {
    pub keys: Vec<Vec<u8>>,
    /// The sorted subset of `keys` written only by merge; every other key
    /// was written exclusively.
    pub merge: Vec<Vec<u8>>,
    pub origin: u64,
}

/// Plan 30 §M4 (`store::held`): the `ns` keys a captured row touched and
/// the `spec_seq` it was first recorded under, without its values.
pub(crate) fn row_keys_and_origin(
    r: &impl Readable,
    meta: &Meta,
    seq: u64,
) -> Result<Option<RowKeys>, MetaError> {
    match r.get(&meta.spec, seq_key(seq))? {
        Some(v) => {
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            Ok(Some(RowKeys {
                keys: row.before.into_iter().map(|(key, _)| key).collect(),
                merge: row.merge.into_iter().map(|(key, _)| key).collect(),
                origin: row.origin,
            }))
        }
        None => Ok(None),
    }
}

/// `ino`'s manifest just before the captured row `seq`, from the row's
/// before-images. `None`: it had none, or the row did not capture the inode.
pub(crate) fn manifest_before(
    r: &impl Readable,
    meta: &Meta,
    seq: u64,
    ino: constellation_fs_core::Ino,
) -> Result<Option<Vec<u8>>, MetaError> {
    let Some(v) = r.get(&meta.spec, seq_key(seq))? else {
        return Ok(None);
    };
    let row: SpecRow = crate::record::from_bytes_exact(&v)?;
    let key = keys::inode(ino);
    let Some(value) = row
        .before
        .iter()
        .find(|(k, _)| *k == key)
        .and_then(|(_, value)| value.as_deref())
    else {
        return Ok(None);
    };
    let rec = InodeRecord::decode(value)?;
    manifest_bytes(r, &meta.blobs, Some(&rec))
}

/// The merge entries of a captured row (ADR-59 tests).
#[cfg(test)]
pub(crate) struct SpecRowView {
    pub keys: Vec<Vec<u8>>,
    pub merge: Vec<(Vec<u8>, MergeEntry)>,
}

#[cfg(test)]
pub(crate) fn row_view(
    r: &impl Readable,
    meta: &Meta,
    seq: u64,
) -> Result<Option<SpecRowView>, MetaError> {
    Ok(match r.get(&meta.spec, seq_key(seq))? {
        Some(v) => {
            let row = crate::record::from_bytes_exact::<SpecRow>(&v)?;
            Some(SpecRowView {
                keys: row.before.into_iter().map(|(k, _)| k).collect(),
                merge: row.merge,
            })
        }
        None => None,
    })
}

/// Plan 30 §M4's `repair drop-held`: roll back the captured transactions
/// whose `spec_seq`s are `seqs` (and nothing else), in the caller's
/// transaction. Exactly a deposition's stranding (`rewind_tx`), restricted
/// to these rows: their effects are undone, their journal rows deleted,
/// their ops queued for replay by rid under their origin; everything after
/// them that still stands is redone.
pub(crate) fn strand_seqs_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    staged: &UsageTracker,
    seqs: &HashSet<u64>,
) -> Result<(Stranded, Vec<u64>), MetaError> {
    let live: HashMap<u64, LiveEntry> = read_live(tx, meta)?.into_iter().collect();
    let stranded: HashSet<u64> = seqs
        .iter()
        .copied()
        .filter(|seq| matches!(live.get(seq), Some(LiveEntry::Local { .. })))
        .collect();
    let Some(&cutoff) = stranded.iter().min() else {
        return Ok((Stranded::default(), Vec::new()));
    };
    let skipped = RefCell::new(Vec::new());
    let out = rewind_tx(
        tx,
        meta,
        staged,
        &live,
        &stranded,
        cutoff,
        Strand {
            redo_skipped: Some(&skipped),
            ..Strand::PLAIN
        },
        None,
    )?
    .0;
    let from = journal_from(tx, meta)?;
    compact_tx(tx, meta, from)?;
    Ok((out, skipped.into_inner()))
}

/// Plan 46 M0.2 (R1): turn the queued replay at `key` — the stranded
/// transaction whose records are `records` — into a placeholder
/// ([`AwaitRetry`]) when it stands for another node's op whose answer was
/// never given. Returns whether it did.
///
/// *Never given* is read from what the store knows, and only what it can
/// know for certain:
/// - the rid has no outcome anywhere: the strand removed the `completed`
///   row of the rolled-back transaction (`strand_local_tx`), and a row an
///   applied segment carries (position 0) stays: the log has the rid, the
///   drain finds it done, and nothing needs a place;
/// - `unanswered(rid)` says that the answer certainly has not left: it still waits,
///   parked in the core, for the log (a lone sequencer's, `Archive`) or for the group
///   (`RootGroup`, `DelegateNodeGroup`). Its requester asks for it, and will ask again.
///   Otherwise it may have left, and the entry stays the only copy that can execute.
///   The class alone does not say it, not even `Archive`: a change that was answered
///   under a group and queued has that class once a root alone has run it again, and an
///   epoch's hold can release the answer. After a restart nothing is known. An answer
///   that waits for nothing (`Lone`, `NonStealable`) left at once.
///
/// The entry keeps its place (`key`) in the queue, its rid, and the keys
/// its records touched; its op becomes inert and its class `Lone`, so it
/// is never an executable copy (the simulation's I2 (b) union, the
/// drain's execution) nor a gated one.
pub(crate) fn mark_await_retry_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    keys: TouchSet,
    since_ms: i64,
    unanswered: &dyn Fn(Rid) -> bool,
) -> Result<Option<Rid>, MetaError> {
    let Some(v) = tx.get(&meta.pending_replay, seq_key(key))? else {
        return Ok(None);
    };
    let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
    let node: u64 = kv_get_tx(&*tx, &meta.local, KV_NODE_PREFIX)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let never_given = row.class.gated() && unanswered(row.rid);
    if row.rid.node == node
        || !never_given
        || row.refused.is_some()
        || row.await_retry.is_some()
        || tx.get(&meta.completed, row.rid.to_key())?.is_some()
    {
        return Ok(None);
    }
    row.op = MutateOp::Records {
        records: Vec::new(),
    };
    row.await_retry = Some(AwaitRetry { keys, since_ms });
    row.class = RowCommit::LONE;
    row.truncate_base = None;
    row.lock_tag = LockTag::NONE;
    row.deps = Streams::NONE;
    row.gen = 0;
    row.foreign = false;
    row.source = None;
    put_queued_tx(tx, meta, key, &row)?;
    Ok(Some(row.rid))
}

/// ADR-59 part B (D2): the queued replay at `key` is a rolled-back
/// transaction a `DropHeld` retired, redone by its rid. A re-shipped tail row's
/// op is `Records` led by its `TailOf`; replayed as it is, the redo would
/// journal the identity the record retired (the ship plan holds such a
/// transaction, and a retired copy is a hole wherever it is served). The redo
/// is a fresh execution: it goes without the `TailOf`.
pub(crate) fn strip_retired_tail_of_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
) -> Result<(), MetaError> {
    let Some(v) = tx.get(&meta.pending_replay, seq_key(key))? else {
        return Ok(());
    };
    let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
    let MutateOp::Records { records } = &mut row.op else {
        return Ok(());
    };
    if !matches!(records.first(), Some(LogRecord::TailOf { .. })) {
        return Ok(());
    }
    records.remove(0);
    put_queued_tx(tx, meta, key, &row)?;
    Ok(())
}

/// Where a refused replay's conflict copy goes, and whose it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplayDestination {
    pub parent: u64,
    pub name: String,
    /// The source's `(uid, gid, mode)`; `None`: unknown.
    pub owner: Option<(u32, u32, u32)>,
}

/// What is kept beside a queued change of where it comes from. An entry without it is
/// one nobody can say this of.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct ReplayOrigin {
    /// The entry it belongs to: another one can stand at its place.
    rid: Rid,
    /// The epoch of this node's own tenure in which it journaled the change. `None`: not
    /// known who has had the lease or the names since. So it is for a change another
    /// node accepted (that one may have given its hold on, under the same number), for a
    /// member copy, and for a delegate's change, whose generation has ended.
    made_in: Option<u64>,
    /// This node's own stream it was made in; 0: none. While the stream has its names
    /// nobody else changes them, whoever has the lease.
    gen: u64,
    /// [`OwnTenures::stint`] when it was queued: the one its row was journaled in, as a
    /// hold is given away only with an empty journal.
    stint: u64,
    /// The file or directory the source name of a rename stood for.
    moved: Option<u64>,
}

/// This node's tenures, for the question whether another node may have changed
/// something since a change of its own (`Meta::replay_may_run_here`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct OwnTenures {
    /// No other node has been granted the lease above this epoch and up to `last`.
    since: u64,
    /// The highest epoch this node has had, as lease or as an epoch's hold.
    last: u64,
    /// Goes up whenever a hold leaves this node or comes to it from another one: those
    /// do not change the number of the epoch.
    stint: u64,
}

const KV_OWN_TENURES: &str = "own_tenures";

fn own_tenures(r: &impl Readable, meta: &Meta) -> Result<OwnTenures, MetaError> {
    read_faults::check("own tenures")?;
    match r.get(&meta.local, KV_OWN_TENURES.as_bytes())? {
        Some(v) => Ok(crate::record::from_bytes_exact(&v)?),
        None => Ok(OwnTenures::default()),
    }
}

impl Meta {
    fn change_own_tenures(&self, change: impl FnOnce(&mut OwnTenures)) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let mut own = own_tenures(&tx, self)?;
        change(&mut own);
        tx.insert(&self.local, KV_OWN_TENURES, postcard::to_allocvec(&own)?);
        tx.commit()?;
        Ok(())
    }

    /// This node was granted the lease at `epoch`, in place of the lease `replaced`:
    /// `(epoch, whether it was this node's)`.
    pub fn note_own_claim(
        &self,
        epoch: u64,
        replaced: Option<(u64, bool)>,
    ) -> Result<(), MetaError> {
        self.change_own_tenures(|own| {
            own.since = match replaced {
                // (A claim that landed just before a crash is not noted: its number
                // follows on.)
                Some((prev, true))
                    if own.last > 0
                        && prev <= own.last.saturating_add(1)
                        && epoch <= prev.saturating_add(1) =>
                {
                    own.since
                }
                // (The hold this node had on that lease goes on as its lease.)
                Some((_, false)) if epoch == own.last => own.since,
                // (That node may have journaled after a hold of this one.)
                Some((prev, false)) if prev <= own.last => epoch,
                Some((prev, false)) => prev,
                Some((_, true)) | None => epoch,
            };
            own.last = own.last.max(epoch);
        })
    }

    /// The hold of a continuation epoch leaves this node, which journaled under `at`, or
    /// comes to it from another node, to journal under `at`.
    pub fn note_hold_moves(&self, at: u64) -> Result<(), MetaError> {
        self.change_own_tenures(|own| {
            own.stint += 1;
            // (A row of before that is still in the journal is queued under the new stint.)
            own.since = own.since.max(at);
            own.last = own.last.max(at);
        })
    }

    /// Whether the change `queued` may still be run by this node, if it has the lease or
    /// the hold: no other node has had it since the change was made. `false` as well
    /// where that is not known. `at`: the epoch this node has it at now, if it does.
    pub fn replay_may_run_here(
        &self,
        queued: &StrandedOp,
        at: Option<u64>,
    ) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        let own = own_tenures(&r, self)?;
        let origin = replay_origin(&r, self, queued.queue_seq, queued.rid)?;
        // (A claim that could not be noted leaves `last` behind.)
        Ok(at.is_none_or(|at| at == own.last)
            && origin.is_some_and(|origin| {
                origin.stint == own.stint && origin.made_in.is_some_and(|made| made >= own.since)
            }))
    }

    /// The stream of this node that `queued` was made in; 0: none.
    pub fn replay_stream(&self, queued: &StrandedOp) -> Result<u64, MetaError> {
        let origin = replay_origin(&self.db.read_tx(), self, queued.queue_seq, queued.rid)?;
        Ok(origin.map_or(0, |origin| origin.gen))
    }

    /// The highest epoch this node has had, as lease or as an epoch's hold.
    pub fn last_own_epoch(&self) -> Result<u64, MetaError> {
        Ok(own_tenures(&self.db.read_tx(), self)?.last)
    }
}

fn makes_a_name(rec: &LogRecord) -> bool {
    matches!(
        rec,
        LogRecord::Mkdir { .. }
            | LogRecord::Create { .. }
            | LogRecord::Symlink { .. }
            | LogRecord::Mknod { .. }
            | LogRecord::Link { .. }
    )
}

fn snapshot_record(rec: &LogRecord) -> bool {
    matches!(
        rec,
        LogRecord::SnapCreate { .. }
            | LogRecord::SnapCreate2 { .. }
            | LogRecord::SnapDelete { .. }
            | LogRecord::SnapHold { .. }
    )
}

fn replay_origin_key(queue_seq: u64) -> Vec<u8> {
    format!("replay_origin/{queue_seq}").into_bytes()
}

fn replay_origin(
    r: &impl Readable,
    meta: &Meta,
    queue_seq: u64,
    rid: Rid,
) -> Result<Option<ReplayOrigin>, MetaError> {
    let Some(v) = r.get(&meta.local, replay_origin_key(queue_seq))? else {
        return Ok(None);
    };
    let origin: ReplayOrigin = crate::record::from_bytes_exact(&v)?;
    Ok((origin.rid == rid).then_some(origin))
}

/// Notes for the entry just queued at `key` when its change was made, and in which stream
/// of this node. One that ran again
/// is as old as its last run, and moved what it moved at first.
fn note_replay_origin_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    (made_in, gen): (Option<u64>, u64),
    before: &Before,
) -> Result<(), MetaError> {
    let Some(entry) = queued_at(&*tx, meta, key)? else {
        return Ok(());
    };
    let mut moved = replay_origin(&*tx, meta, key, entry.rid)?.and_then(|o| o.moved);
    if let MutateOp::Rename { parent, name, .. } = &entry.op {
        let source = keys::dentry(*parent, name.as_bytes());
        let was = before.iter().find(|(k, _)| *k == source);
        if let Some(value) = was.and_then(|(_, value)| value.as_deref()) {
            moved = Some(constellation_mtree::record::DentryRecord::decode(value)?.ino);
        }
    }
    let origin = ReplayOrigin {
        rid: entry.rid,
        made_in,
        gen,
        stint: own_tenures(&*tx, meta)?.stint,
        moved,
    };
    tx.insert(
        &meta.local,
        replay_origin_key(key),
        postcard::to_allocvec(&origin)?,
    );
    Ok(())
}

/// The `local` key of [`Meta::replay_destination`].
fn replay_dest_key(queue_seq: u64) -> Vec<u8> {
    format!("replay_dest/{queue_seq}").into_bytes()
}

/// The `local` key of [`Meta::replay_given_up`].
fn given_up_key(queue_seq: u64) -> Vec<u8> {
    format!("replay_given_up/{queue_seq}").into_bytes()
}

fn given_up_row(r: &impl Readable, meta: &Meta, key: u64) -> Result<Option<GivenUpRow>, MetaError> {
    match r.get(&meta.local, given_up_key(key))? {
        Some(v) => Ok(Some(crate::record::from_bytes_exact(&v)?)),
        None => Ok(None),
    }
}

fn copy_zeros_key(ino: Ino) -> Vec<u8> {
    [COPY_ZEROS_PREFIX.as_bytes(), &ino.to_be_bytes()].concat()
}

fn read_copies_with_zeros(r: &impl Readable, meta: &Meta) -> Result<Vec<CopyWithZeros>, MetaError> {
    let mut out = Vec::new();
    for guard in r.prefix(&meta.local, COPY_ZEROS_PREFIX) {
        let (k, v) = guard.into_inner()?;
        let ino = k[COPY_ZEROS_PREFIX.len()..].try_into().map_err(|_| {
            MetaError::Invalid("a row of a copy with zeros has no inode in its key".into())
        })?;
        let (zeros, written) = crate::record::from_bytes_exact(&v)?;
        out.push(CopyWithZeros {
            ino: Ino::from_be_bytes(ino),
            zeros,
            written,
        });
    }
    Ok(out)
}

/// Keep what the copy of the queued replay at `key` is made from.
pub(crate) fn put_given_up_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    given_up: &GivenUp,
) -> Result<(), MetaError> {
    tx.insert(
        &meta.local,
        given_up_key(key),
        postcard::to_allocvec(&GivenUpRow::Open(given_up.clone()))?,
    );
    Ok(())
}

/// Replace the queued replay at `key` with `op`, already refused for
/// `refusal`: the drain then materializes `op`'s conflict copy instead of
/// replaying it (`cli::recovery`). Used by `repair drop-held`, whose
/// dropped transaction must never be re-executed.
pub(crate) fn refuse_queued_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    key: u64,
    rid: Rid,
    op: MutateOp,
    refusal: Refusal,
    dropped: bool,
) -> Result<(), MetaError> {
    // Another op now: its copy's destination is its own.
    tx.remove(&meta.local, replay_dest_key(key));
    tx.remove(&meta.local, given_up_key(key));
    let row = QueuedReplay {
        rid,
        op,
        refused: Some(refusal),
        foreign: false,
        source: None,
        gen: 0,
        truncate_base: None,
        lock_tag: LockTag::NONE,
        deps: Streams::NONE,
        class: RowCommit::LONE,
        await_retry: None,
        dropped,
        acked: false,
    };
    put_queued_tx(tx, meta, key, &row)?;
    Ok(())
}

/// Take every queued replay of a rid in `rids` out of the queue (the
/// log refused the rid: nothing to replay). Returns how many.
pub(crate) fn drop_queued_of_rids_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    rids: &HashSet<Rid>,
) -> Result<usize, MetaError> {
    let mut dropped = 0;
    for queued in read_pending_replays(&*tx, meta)? {
        if rids.contains(&queued.rid) {
            remove_queued_tx(tx, meta, queued.queue_seq)?;
            dropped += 1;
        }
    }
    Ok(dropped)
}

/// The log refused the ops of these shadows, which the strand has just queued:
/// they never run. Each leaves the queue, except a content write that an operator
/// dropped (`repair drop-held`). This node wrote it and may still have what the
/// dropper lacked, so the drain, which finds the refusal, makes the usual conflict
/// copy ([`Meta::mark_replay_refused`]). An entry that is refused already waits for
/// its copy, at the dropper too, and is not touched.
fn settle_refused_shadows_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let refused: HashMap<Rid, constellation_types::Code> = records
        .iter()
        .filter_map(|rec| match rec {
            LogRecord::Refused { rid, code } => Some((*rid, *code)),
            _ => None,
        })
        .collect();
    for queued in read_pending_replays(&*tx, meta)? {
        let Some(code) = refused.get(&queued.rid) else {
            continue;
        };
        let content = matches!(
            queued.op,
            MutateOp::SetManifest { .. } | MutateOp::Publish { .. }
        );
        let writers_copy = content && *code == super::held::DROPPED_CODE;
        if queued.refused.is_none() && !writers_copy {
            remove_queued_tx(tx, meta, queued.queue_seq)?;
        }
    }
    Ok(())
}

/// The queued replay at `key`, if any: its rid and the class its row was
/// journaled under (ADR-59: whether its answer may have left).
pub(crate) fn queued_class_at(
    r: &impl Readable,
    meta: &Meta,
    key: u64,
) -> Result<Option<(Rid, RowCommit)>, MetaError> {
    match r.get(&meta.pending_replay, seq_key(key))? {
        Some(v) => {
            let row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
            Ok(Some((row.rid, row.class)))
        }
        None => Ok(None),
    }
}

/// Every queued replay, oldest first, read through `r` (see
/// [`Meta::pending_replays`]).
pub(crate) fn read_pending_replays(
    r: &impl Readable,
    meta: &Meta,
) -> Result<Vec<StrandedOp>, MetaError> {
    let queue = read_queue(r, meta)?;
    // A counter too low lets an op overtake its cause and says nothing: the
    // tests and the simulation compare it at every read of the queue.
    #[cfg(any(debug_assertions, test, feature = "test-util"))]
    assert_eq!(
        counter_get(r, &meta.local, KV_UNDECIDED_REPLAY_COUNT)?,
        count_undecided(&queue),
        "the count of the undecided replays is not the queue's"
    );
    #[cfg(any(debug_assertions, test, feature = "test-util"))]
    {
        let mut seen = HashSet::new();
        let twice = (queue.iter())
            .filter(|e| e.refused.is_none() && !e.is_await_retry() && e.source.is_none())
            .find(|e| !seen.insert(e.rid));
        assert!(twice.is_none(), "a change is queued twice: {twice:?}");
    }
    Ok(queue)
}

fn count_undecided(queue: &[StrandedOp]) -> u64 {
    queue.iter().filter(|e| e.is_undecided_own_change()).count() as u64
}

pub(crate) fn read_queue(r: &impl Readable, meta: &Meta) -> Result<Vec<StrandedOp>, MetaError> {
    if counter_get(r, &meta.local, KV_PENDING_REPLAY_COUNT)? == 0 {
        return Ok(Vec::new());
    }
    scan_queue(r, meta)
}

/// [`read_queue`] from the rows alone, whatever the counters say.
fn scan_queue(r: &impl Readable, meta: &Meta) -> Result<Vec<StrandedOp>, MetaError> {
    let mut out = Vec::new();
    for guard in r.iter(&meta.pending_replay) {
        let (k, v) = guard.into_inner()?;
        let row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
        out.push(StrandedOp {
            queue_seq: decode_seq(&k)?,
            rid: row.rid,
            op: row.op,
            refused: row.refused,
            foreign: row.foreign,
            source: row.source,
            gen: row.gen,
            lock_tag: row.lock_tag,
            deps: row.deps,
            truncate_base: row.truncate_base,
            class: row.class,
            await_retry: row.await_retry,
            dropped: row.dropped,
            acked: row.acked,
        });
    }
    Ok(out)
}

/// Plan 46 M0.2 review: the replay queue, decoded once per generation of
/// the queue (`KV_PENDING_REPLAY_GEN`, bumped in the transaction of every
/// change), with the keys each entry touches. A forward, an own op and a
/// fast-path write ask the queue whether it holds an entry ahead of them on
/// their keys; decoding the whole queue and computing every entry's keys on
/// each such question cost O(queue) per op for as long as any queue
/// existed (an ordinary post-deposition queue included).
///
/// The keys are the entry's own except for an op whose keys depend on the
/// namespace as it stands now (an unlink's or rename's target inode, which
/// the keys name when it resolves): those are computed at the question
/// ([`QueueSnapshot::keys_of`]), the rest are fixed with the entry.
#[derive(Debug, Default)]
pub struct QueueSnapshot {
    /// The generation this was read at.
    pub gen: u64,
    pub entries: Vec<StrandedOp>,
    keys: Vec<TouchSet>,
    lookup_dependent: Vec<bool>,
    /// By rid, the index of its first entry.
    places: std::collections::HashMap<Rid, usize>,
}

impl QueueSnapshot {
    fn build(gen: u64, entries: Vec<StrandedOp>) -> Self {
        let mut keys = Vec::with_capacity(entries.len());
        let mut lookup_dependent = Vec::with_capacity(entries.len());
        let mut places = std::collections::HashMap::with_capacity(entries.len());
        for (i, e) in entries.iter().enumerate() {
            places.entry(e.rid).or_insert(i);
            let (k, dep) = match &e.await_retry {
                Some(a) => (a.keys.clone(), false),
                None => {
                    let mut k = TouchSet::from_op(&e.op);
                    k.inos.extend(created_ino_of(&e.op));
                    (k, op_keys_depend_on_lookup(&e.op))
                }
            };
            keys.push(k);
            lookup_dependent.push(dep);
        }
        QueueSnapshot {
            gen,
            entries,
            keys,
            lookup_dependent,
            places,
        }
    }

    /// Where `rid` stands in the queue.
    pub fn place_of(&self, rid: Rid) -> Option<usize> {
        self.places.get(&rid).copied()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// The keys entry `i` touches; `lookup` resolves a name to its inode
    /// for the ops whose keys name what they take away or move.
    pub fn keys_of(
        &self,
        i: usize,
        lookup: &dyn Fn(u64, &str) -> Option<u64>,
    ) -> std::borrow::Cow<'_, TouchSet> {
        if !self.lookup_dependent[i] {
            return std::borrow::Cow::Borrowed(&self.keys[i]);
        }
        let e = &self.entries[i];
        let mut k = TouchSet::from_op_in(&e.op, lookup);
        k.inos.extend(created_ino_of(&e.op));
        std::borrow::Cow::Owned(k)
    }
}

/// The inode `op` creates (its new name's): the op form names it, but its
/// keys leave it out (`TouchSet::from_op`; the `Records` form counts it).
pub fn created_ino_of(op: &MutateOp) -> Option<constellation_fs_core::Ino> {
    match op {
        MutateOp::Create { ino, .. }
        | MutateOp::Mkdir { ino, .. }
        | MutateOp::Symlink { ino, .. }
        | MutateOp::Mknod { ino, .. } => Some(*ino),
        _ => None,
    }
}

fn op_keys_depend_on_lookup(op: &MutateOp) -> bool {
    match op {
        MutateOp::Unlink { .. }
        | MutateOp::Rmdir { .. }
        | MutateOp::Rename { .. }
        | MutateOp::Exchange { .. } => true,
        MutateOp::Records { records } => records.iter().any(|r| {
            matches!(
                r,
                LogRecord::Unlink { .. }
                    | LogRecord::Rmdir { .. }
                    | LogRecord::Rename { .. }
                    | LogRecord::Exchange { .. }
            )
        }),
        _ => false,
    }
}

// ------------------------------------------------------------ Meta API

/// The rows [`Meta::refresh_replayable`] read, and how far.
#[derive(Clone, Debug, Default)]
pub struct Replayable {
    applied: Option<u64>,
    queue_gen: u64,
    spec_next: u64,
    journal_next: u64,
    /// The seqs, in no order.
    pub seqs: Vec<u64>,
}

fn lock<T>(m: &std::sync::Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Tests only: the injected read failure of the forwarded writes.
pub(super) fn fwd_read_fault() -> Result<(), MetaError> {
    #[cfg(any(test, feature = "test-util"))]
    if FAIL_FWD_READ.with(|c| {
        let n = c.get();
        c.set(n.saturating_sub(1));
        n > 0
    }) {
        return Err(MetaError::Invalid("injected forwarded read failure".into()));
    }
    Ok(())
}

impl Meta {
    /// Install a forwarded op's accepted records ahead of the log, as a
    /// `Shadow` entry (`forward::apply_accepted`). Installs nothing, and
    /// says why in the [`ShadowInstall`] it returns, when:
    /// - this replica's applied log already carries `rid`'s completion:
    ///   the reply lost a race with this node's own tail, so the effect is
    ///   already part of the log prefix, and re-applying it on top of
    ///   later records could move the replica backwards (and would leave
    ///   a shadow that nothing ever retires);
    /// - plan 30 §M3b: this node holds the lease at a higher epoch than
    ///   the one that accepted the op (the reply raced this node's own
    ///   takeover). That epoch can no longer reach the log, so a shadow
    ///   would only let this holder validate against phantom state until
    ///   something stranded it; the op is queued for replay by rid
    ///   instead, in the same transaction, and the replay runs it here;
    /// - the replay skips any of the records ([`ShadowInstall::Unapplied`]):
    ///   this replica is not at the state the sequencer evaluated the op
    ///   against (a stale-base reply), so a shadow of it would claim an
    ///   effect it lacks and a read would trust that coverage. Nothing
    ///   stays behind; the caller waits for the log.
    pub fn install_shadow(
        &self,
        rid: Rid,
        epoch: u64,
        op: &MutateOp,
        records: &[LogRecord],
    ) -> Result<ShadowInstall, MetaError> {
        self.install_shadow_from(rid, epoch, 0, op, &LockTag::NONE, records)
    }

    /// ADR-87 (2.4.2): the writes other sequencers answered this node for
    /// whose outcome the log does not carry yet: the live shadows, the
    /// adopted own ops of a holder's stream, the hints behind `Exists`
    /// refusals, and the pending replays of acknowledged writes. One read
    /// transaction; one counter read when nothing is outstanding.
    pub fn forwarded_awaiting_log(&self) -> Result<Vec<(Rid, FwdKind)>, MetaError> {
        fwd_read_fault()?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        self.forwarded_live(&r, 0, &mut out)?;
        for queued in read_pending_replays(&r, self)? {
            if queued.acked {
                let forgives = queued.op.satisfied_refusal();
                out.push((queued.rid, FwdKind::Replay { forgives }));
            }
        }
        Ok(out)
    }

    /// The part of [`Self::forwarded_awaiting_log`] in the live speculation,
    /// from spec seq `from` on.
    pub(super) fn forwarded_live(
        &self,
        r: &impl Readable,
        from: u64,
        out: &mut Vec<(Rid, FwdKind)>,
    ) -> Result<(), MetaError> {
        if counter_get(r, &self.local, KV_SPEC_LIVE_COUNT)? > 0 {
            let floor = counter_get(r, &self.local, KV_SPEC_FLOOR)?.max(from);
            for guard in r.range(&self.spec_live, seq_key(floor)..) {
                let (k, v) = guard.into_inner()?;
                let entry: LiveEntry = crate::record::from_bytes_exact(&v)?;
                match entry {
                    LiveEntry::Shadow { rid, .. } => out.push((rid, FwdKind::Shadow)),
                    // The rid of these two is in the spec row, not in the
                    // live entry.
                    LiveEntry::Streamed { .. } | LiveEntry::Hint { .. } => {
                        let seq = decode_seq(&k)?;
                        let Some(row) = r.get(&self.spec, seq_key(seq))? else {
                            return Err(MetaError::Invalid(format!(
                                "live speculation entry {seq} has no spec row"
                            )));
                        };
                        let row: SpecRow = crate::record::from_bytes_exact(&row)?;
                        match row.kind {
                            SpecKind::Streamed {
                                own: Some((rid, _, _)),
                                ..
                            } => out.push((rid, FwdKind::StreamedOwn)),
                            SpecKind::Hint { rid: Some(rid), .. } => {
                                out.push((rid, FwdKind::Hint));
                            }
                            SpecKind::Streamed { own: None, .. }
                            | SpecKind::Hint { rid: None, .. }
                            | SpecKind::Shadow { .. }
                            | SpecKind::Foreign { .. }
                            | SpecKind::Local { .. } => {}
                        }
                    }
                    LiveEntry::Local { .. } => {}
                }
            }
        }
        Ok(())
    }

    /// This node's own operations whose outcome the log does not carry yet
    /// ([`Self::forwarded_awaiting_log`]) and that it may have to send again.
    pub(crate) fn own_ops_awaiting_log(&self) -> Result<Vec<(Rid, MutateOp)>, MetaError> {
        let r = self.db.read_tx();
        let mut out: Vec<(Rid, MutateOp)> = read_pending_replays(&r, self)?
            .into_iter()
            .map(|queued| (queued.rid, queued.op))
            .collect();
        for (seq, _) in live_non_local(&r, self)? {
            let Some(row) = r.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let row: SpecRow = crate::record::from_bytes_exact(&row)?;
            match row.kind {
                SpecKind::Shadow { rid, op, .. }
                | SpecKind::Streamed {
                    own: Some((rid, op, _)),
                    ..
                } => out.push((rid, op)),
                // (A hint is a refusal: nothing of it is in any file.)
                SpecKind::Hint { .. }
                | SpecKind::Streamed { own: None, .. }
                | SpecKind::Foreign { .. }
                | SpecKind::Local { .. } => {}
            }
        }
        Ok(out)
    }

    /// ADR-88: brings `known` up to now: the seqs of `(node, incarnation)`
    /// this store may still replay by rid, because the log has not brought
    /// their outcomes here: the shadows and adopted stream rows, the replay
    /// queue and the unshipped journal. Their requester pins them
    /// ([`crate::FloorPins`]).
    ///
    /// All in one read transaction. The rows are read anew when a segment was
    /// applied, which is what retires them, or the queue changed; otherwise
    /// only those recorded since are added (one that went stays listed until
    /// then).
    ///
    /// # Errors
    /// A read error; `known` is unchanged, and no floor may pass what was
    /// decided when it was read.
    pub fn refresh_replayable(
        &self,
        node: u64,
        incarnation: u32,
        known: &mut Replayable,
    ) -> Result<(), MetaError> {
        // (Before the snapshot: a row adopted after it is named next time.)
        let adopted = std::mem::take(&mut *lock(&self.adopted_own));
        let (now, anew, mut rids) = match self.read_replayable(known) {
            Ok(read) => read,
            Err(error) => {
                lock(&self.adopted_own).extend(adopted);
                return Err(error);
            }
        };
        rids.extend(adopted);
        let mut seqs = if anew {
            Vec::new()
        } else {
            std::mem::take(&mut known.seqs)
        };
        seqs.extend(
            rids.into_iter()
                .filter(|rid| (rid.node, rid.incarnation) == (node, incarnation))
                .map(|rid| rid.seq),
        );
        *known = Replayable { seqs, ..now };
        Ok(())
    }

    /// The rows for [`Self::refresh_replayable`]: how far they go, whether
    /// they are all there are, and their rids.
    fn read_replayable(
        &self,
        known: &Replayable,
    ) -> Result<(Replayable, bool, Vec<Rid>), MetaError> {
        fwd_read_fault()?;
        let r = self.db.read_tx();
        let now = Replayable {
            applied: Some(self.applied_seq_at(&r)?),
            queue_gen: counter_get(&r, &self.local, KV_PENDING_REPLAY_GEN)?,
            spec_next: match r.get(&self.local, KV_NEXT_SPEC_SEQ.as_bytes())? {
                Some(v) => decode_seq(&v)?,
                None => 1,
            },
            journal_next: super::journal::peek_next_seq(&r, &self.local)?,
            seqs: Vec::new(),
        };
        let anew = (known.applied, known.queue_gen) != (now.applied, now.queue_gen);
        let (spec_from, journal_from) = if anew {
            (0, 0)
        } else {
            (known.spec_next, known.journal_next)
        };
        let mut rids = Vec::new();
        if spec_from < now.spec_next {
            let mut live = Vec::new();
            self.forwarded_live(&r, spec_from, &mut live)?;
            // (A hint stands behind a refusal: no op of it is replayed.)
            let own = live.into_iter().filter(|(_, kind)| *kind != FwdKind::Hint);
            rids.extend(own.map(|(rid, _)| rid));
        }
        if anew {
            rids.extend(read_pending_replays(&r, self)?.into_iter().map(|q| q.rid));
        }
        if journal_from < now.journal_next
            && counter_get(&r, &self.local, KV_LOCAL_SPEC_COUNT)?
                + counter_get(&r, &self.local, KV_UNCAPTURED_TX_COUNT)?
                > 0
        {
            rids.extend(local::read_journal_tx_rids(&r, self, journal_from)?);
        }
        Ok((now, anew, rids))
    }

    /// ADR-87 (2.4.2): a replay of an acknowledged write settled refused or
    /// as a conflict copy: one record per inode the op mutates (at least
    /// one: `inos` empty records it under inode 0), kept until a barrier
    /// reports it ([`Self::take_fwd_diverged`]). Bounded by the inodes with
    /// an unreported divergence.
    pub fn note_fwd_diverged(&self, rid: Rid, inos: &[Ino]) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let value = rid.to_key();
        if inos.is_empty() {
            tx.insert(&self.local, fwd_diverged_key(0), value.clone());
        }
        for ino in inos {
            tx.insert(&self.local, fwd_diverged_key(*ino), value.clone());
        }
        tx.commit()?;
        Ok(())
    }

    /// ADR-87 (2.4.2): the first unreported divergence that names `ino` or
    /// one of `rids`, removed in the same step: the first `fsync` after a
    /// divergence reports it, as a writeback error is reported once. `None`:
    /// no record matches (nothing is written).
    pub fn take_fwd_diverged(
        &self,
        ino: Option<Ino>,
        rids: &[Rid],
    ) -> Result<Option<Rid>, MetaError> {
        // A read first: this runs at every judgement of a waiting barrier,
        // and the table is empty but for an unreported divergence. The read
        // and the removal below are two transactions: safe only because the
        // core is the single writer of `fwd_diverged` (a record cannot be
        // added, changed or taken between them).
        let r = self.db.read_tx();
        let mut hit: Vec<Vec<u8>> = Vec::new();
        let mut first = None;
        for guard in r.prefix(&self.local, FWD_DIVERGED_PREFIX.as_bytes()) {
            let (k, v) = guard.into_inner()?;
            let rid =
                Rid::from_key(&v).ok_or_else(|| MetaError::Invalid("fwd_diverged row".into()))?;
            let by_ino = ino.is_some_and(|ino| k.as_ref() == fwd_diverged_key(ino).as_slice());
            if by_ino || rids.contains(&rid) {
                first.get_or_insert(rid);
                hit.push(k.to_vec());
            }
        }
        drop(r);
        if hit.is_empty() {
            return Ok(None);
        }
        let mut tx = self.db.write_tx();
        for key in hit {
            tx.remove(&self.local, key);
        }
        tx.commit()?;
        Ok(first)
    }

    /// Chunk metered-own-rows: which of `rids`' ops this replica carries
    /// the effect of — the log delivered it (`completed`), or speculation
    /// of it is outstanding (a shadow, or a streamed transaction
    /// completing it). A stranded one is neither: rolled back and queued
    /// for replay. One read of the live list answers them all (a reply
    /// names up to `OWN_ROWS_CAP` transactions).
    pub fn effects_installed(
        &self,
        rids: &[Rid],
    ) -> Result<std::collections::BTreeSet<Rid>, MetaError> {
        let r = self.db.read_tx();
        let mut found = std::collections::BTreeSet::new();
        let mut open = std::collections::BTreeSet::new();
        for rid in rids {
            if r.get(&self.completed, rid.to_key())?.is_some() {
                found.insert(*rid);
            } else {
                open.insert(*rid);
            }
        }
        if open.is_empty() {
            return Ok(found);
        }
        for (seq, entry) in read_live(&r, self)? {
            match entry {
                LiveEntry::Shadow { rid, .. } if open.contains(&rid) => {
                    // As `shadow_row_for`: the row must still be a shadow.
                    if let Some(v) = r.get(&self.spec, seq_key(seq))? {
                        let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                        if matches!(row.kind, SpecKind::Shadow { .. }) {
                            open.remove(&rid);
                            found.insert(rid);
                        }
                    }
                }
                LiveEntry::Streamed { .. } => {
                    if let Some(v) = r.get(&self.spec, seq_key(seq))? {
                        let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                        for rec in &row.records {
                            if let LogRecord::Completed { rid } = rec {
                                if open.remove(rid) {
                                    found.insert(*rid);
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
            if open.is_empty() {
                break;
            }
        }
        Ok(found)
    }

    /// The OVH run's finding 4: an accepted forward this replica could
    /// not install (the holder evaluated it behind unshipped work on its
    /// keys) whose transaction the holder's pre-S3 stream has installed
    /// here since: adopt it (see `adopt_streamed_tx`) and report `true` —
    /// the op is answered now, not when its segment reaches S3. `false`:
    /// the stream has not carried it (or the log has: `completed`
    /// answers it then).
    pub fn adopt_streamed(
        &self,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
    ) -> Result<bool, MetaError> {
        let mut tx = self.db.write_tx();
        if tx.get(&self.completed, rid.to_key())?.is_some() {
            return Ok(false);
        }
        if adopt_streamed_tx(&mut tx, self, rid, op, tag)? {
            tx.commit()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// [`Self::install_shadow`] for a reply accepted by a delegate of
    /// generation `gen` (plan 30 §M11; 0: the root).
    pub fn install_shadow_from(
        &self,
        rid: Rid,
        epoch: u64,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
    ) -> Result<ShadowInstall, MetaError> {
        self.install_shadow_committed(rid, epoch, gen, op, tag, records, false)
    }

    /// [`Self::install_shadow_from`] for a reply the sequencer answered as
    /// `committed`, and, `non_stealable`, as a non-stealable sequencer's
    /// (plan 46 M0.2, R7): see [`SpecKind::Shadow::non_stealable`].
    #[allow(clippy::too_many_arguments)]
    pub fn install_shadow_answered(
        &self,
        rid: Rid,
        epoch: u64,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
        (committed, non_stealable): (bool, Option<i64>),
    ) -> Result<ShadowInstall, MetaError> {
        self.install_shadow_inner(
            rid,
            epoch,
            gen,
            op,
            tag,
            records,
            (committed, non_stealable),
        )
    }

    /// [`Self::install_shadow_from`] for a reply the holder answered as
    /// committed (`committed`, plan 43 C1-4: its group or the archive held
    /// the row): the shadow is not stranded by a takeover of its epoch.
    #[allow(clippy::too_many_arguments)]
    pub fn install_shadow_committed(
        &self,
        rid: Rid,
        epoch: u64,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
        committed: bool,
    ) -> Result<ShadowInstall, MetaError> {
        self.install_shadow_inner(rid, epoch, gen, op, tag, records, (committed, None))
    }

    #[allow(clippy::too_many_arguments)]
    fn install_shadow_inner(
        &self,
        rid: Rid,
        epoch: u64,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
        (committed, non_stealable): (bool, Option<i64>),
    ) -> Result<ShadowInstall, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        shadow_install_fault::check()?;
        let mut tx = self.db.write_tx();
        if tx.get(&self.completed, rid.to_key())?.is_some() {
            return Ok(ShadowInstall::InLog);
        }
        // Whatever becomes of it below: until the log has the rid, only this
        // node may have the bytes.
        self.hold_chunks_of_forward(rid, op);
        // Plan 30 §M9: the holder's pre-S3 stream may have carried this
        // very op here before its reply (the requester is a subscriber
        // too): it is installed already, as `Streamed`. Applying the
        // records again on top of whatever was streamed *after* it would
        // not converge (backup seed 753: the shadow's unlink removed the
        // name a later streamed create had put back). The streamed entry
        // stays what it is — the segment's skip is the retirement that
        // converges for streamed rows — but adopts the op as this node's
        // own: stranded by a takeover, it replays by rid as a shadow
        // would (a conflict copy on refusal). The reply counts as
        // installed (backup seeds 1122 and 1407: "not installed" sent
        // the op down the lease path a second time).
        if adopt_streamed_tx(&mut tx, self, rid, op, tag)? {
            tx.commit()?;
            return Ok(ShadowInstall::Installed);
        }
        if self.holder_epoch() > epoch {
            let key = next_spec_seq_tx(&mut tx, &self.local)?;
            // A delegate's acceptance keeps its generation: the queued
            // replay is held while the generation is live (the delegate
            // re-streams the op to this new root in its stream order), as
            // a stranded shadow of it would be — replayed at once, the
            // takeover gate executed it ahead of the delegate's earlier
            // transactions (locks-released-delegated seed 198670).
            let key =
                enqueue_replay_gen_tx(&mut tx, self, key, rid, op.clone(), tag.clone(), gen, &[])?;
            note_replay_origin_tx(&mut tx, self, key, (None, 0), &[])?;
            tx.commit()?;
            tracing::info!(
                ?rid,
                epoch,
                holder_epoch = self.holder_epoch(),
                "a forward reply from an older epoch arrived after this node's takeover; \
                 queued for replay instead of installed"
            );
            return Ok(ShadowInstall::QueuedBehindTakeover);
        }
        let kind = SpecKind::Shadow {
            rid,
            epoch,
            op: op.clone(),
            gen,
            lock_tag: tag.clone(),
            gated: committed,
            non_stealable,
        };
        if self.install_speculative_tx(
            tx,
            UsageTracker::staging(),
            kind,
            records,
            OnSkip::Refuse,
        )? {
            Ok(ShadowInstall::Installed)
        } else {
            tracing::warn!(
                ?rid,
                epoch,
                "a forward reply's records do not apply on this replica; no shadow installed"
            );
            Ok(ShadowInstall::Unapplied)
        }
    }

    /// Install the entry behind an `Exists` refusal ahead of the log, as a
    /// `Hint` entry: it retires once the applied log holds everything the
    /// answering holder had (`at`, the reply's position; see
    /// `hint_reached`), and is rolled back if a segment from a later epoch
    /// than the answering holder's arrives first. Not installed: see
    /// [`Self::install_hint_from`].
    pub fn install_hint(
        &self,
        records: &[LogRecord],
        at: Position,
        epoch: u64,
    ) -> Result<HintInstall, MetaError> {
        self.install_hint_from(None, records, at, epoch, 0)
    }

    /// [`Self::install_hint`] for the refusal of `rid` (when known),
    /// answered by a delegate of generation `gen` (plan 30 §M11; 0: the
    /// root). Returns [`HintInstall::Redundant`], and installs nothing, when
    /// this replica is already at or past the state the entry was read from:
    /// - the applied log carries `rid`'s refusal;
    /// - plan 30 §M9: the holder's pre-S3 stream carried the refusal here
    ///   before the reply (which waits for the backup's acknowledgement
    ///   of it), as a `Streamed` entry. The stream installs the holder's
    ///   transactions contiguously, so what it streamed *after* the
    ///   refusal — a rename onto the refused name, an unlink of it — is
    ///   applied already; the hint, read before those, would put the old
    ///   entry back over them, and the segment (skipping the streamed
    ///   rows, retiring the hint) would leave it there (backup sim seed
    ///   600396; M14's lock sim seed 194287: `f3` kept the hint's inode,
    ///   every other replica had the renamed one). The mirror of
    ///   `install_shadow`'s streamed rule;
    /// - live speculation here touches the entry's keys: the store cannot
    ///   order it against the hint, and a hint read *before* it (replies
    ///   overtake each other) would put the old entry back over it
    ///   (backup-crash-slow seed 601075: the `Exists` reply to `create
    ///   f0` arrived after the shadow of the later `rename f0 f1`, and the
    ///   hint left `f0` and `f1` on one inode);
    /// - the entry names an inode this replica holds under another name
    ///   (the holder linked or renamed it there; this replica has not
    ///   applied that yet). Replay's create is idempotent only for the
    ///   same name (`replay::insert_node`); here it would write a fresh
    ///   inode record over the held one — size 0, no manifest, `nlink`
    ///   1 — and the hint's coverage would let every read of either
    ///   name see it at once, until the segment carrying the link
    ///   arrived (plan 45 review).
    ///
    /// - the replay skips any of the entry's records
    ///   ([`HintInstall::Unapplied`]): this replica is not at the state
    ///   the holder read it from, and a hint that lacks part of the entry
    ///   would cover keys it does not show.
    ///
    /// The caller then treats the refusal as uncovered (raises
    /// `observed`), which is always correct.
    pub fn install_hint_from(
        &self,
        rid: Option<Rid>,
        records: &[LogRecord],
        at: Position,
        epoch: u64,
        gen: u64,
    ) -> Result<HintInstall, MetaError> {
        self.install_hint_committed(rid, records, at, epoch, gen, false)
    }

    /// [`Self::install_hint_from`] for a refusal the holder answered as
    /// committed (plan 43 C1-4): not stranded by a takeover of its epoch.
    pub fn install_hint_committed(
        &self,
        rid: Option<Rid>,
        records: &[LogRecord],
        at: Position,
        epoch: u64,
        gen: u64,
        committed: bool,
    ) -> Result<HintInstall, MetaError> {
        let tx = self.db.write_tx();
        if let Some(rid) = rid {
            if tx.get(&self.completed, rid.to_key())?.is_some()
                || streamed_entry_refusing(&tx, self, rid)?.is_some()
            {
                return Ok(HintInstall::Redundant);
            }
        }
        if live_speculation_touches(&tx, self, &TouchSet::from_records(records.iter()))? {
            return Ok(HintInstall::Redundant);
        }
        if hint_names_a_held_inode(&tx, self, records)? {
            return Ok(HintInstall::Redundant);
        }
        let installed = self.install_speculative_tx(
            tx,
            UsageTracker::staging(),
            SpecKind::Hint {
                at,
                epoch,
                gen,
                gated: committed,
                rid,
            },
            records,
            OnSkip::Refuse,
        )?;
        Ok(if installed {
            HintInstall::Installed
        } else {
            HintInstall::Unapplied
        })
    }

    /// The highest journal seq of `epoch` installed here as a `Streamed`
    /// entry still outstanding (`None`: nothing of that epoch): what a
    /// stream-ahead need not deliver again. A scan of the live set,
    /// which is small; one counter read when it is empty.
    pub fn streamed_tip(&self, epoch: u64) -> Result<Option<u64>, MetaError> {
        super::read_faults::check("streamed_tip")?;
        let r = self.db.read_tx();
        streamed_tip_tx(&r, self, epoch)
    }

    /// Plan 46 M1.4 step 4 (ADR-51): promote this replica's speculative
    /// streamed transactions of `epoch` that node `source` streamed, rows
    /// up to journal seq `through`, to committed (`gated`). An epoch
    /// member acknowledges a hold owner's batch by its highest held seq;
    /// the owner answers its clients on that ack, so every copy the ack
    /// covers is the group's committed copy, whether it arrived in the
    /// batch or earlier as a subscriber's uncommitted stream-ahead (a row
    /// streamed before the hold formed, which the hold does not send
    /// again). Both rows of the entry change in one transaction. Returns
    /// how many entries were promoted.
    pub fn promote_streamed(
        &self,
        epoch: u64,
        source: u64,
        through: u64,
    ) -> Result<usize, MetaError> {
        let mut tx = self.db.write_tx();
        if counter_get(&tx, &self.local, KV_SPEC_LIVE_COUNT)? == 0 {
            return Ok(0);
        }
        let mut promoted = 0;
        for (seq, entry) in read_live(&tx, self)? {
            let LiveEntry::Streamed {
                epoch: e,
                ident,
                last,
                gated: false,
            } = entry
            else {
                continue;
            };
            if e != epoch || last > through {
                continue;
            }
            let Some(v) = tx.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let mut row: SpecRow = crate::record::from_bytes_exact(&v)?;
            match &mut row.kind {
                SpecKind::Streamed {
                    source: src, gated, ..
                } if *src == source && !*gated => *gated = true,
                _ => continue,
            }
            put_row(&mut tx, &self.spec, seq, &row)?;
            tx.insert(
                &self.spec_live,
                seq_key(seq),
                postcard::to_allocvec(&LiveEntry::Streamed {
                    epoch,
                    ident,
                    last,
                    gated: true,
                })?,
            );
            promoted += 1;
        }
        if promoted > 0 {
            tx.commit()?;
        }
        Ok(promoted)
    }

    /// The committed streamed transactions this replica still holds ahead of
    /// the log ([`Self::kept_streamed`] of every epoch and source): each one's
    /// epoch and last journal seq.
    pub(crate) fn committed_streamed(&self) -> Result<Vec<(u64, u64)>, MetaError> {
        self.committed_streamed_at(&self.db.read_tx())
    }

    pub(super) fn committed_streamed_at(
        &self,
        r: &impl Readable,
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        super::backup::injected_read_fault()?;
        let live = read_live(r, self)?;
        let of = |(_, entry)| match entry {
            LiveEntry::Streamed {
                epoch,
                last,
                gated: true,
                ..
            } => Some((epoch, last)),
            _ => None,
        };
        Ok(live.into_iter().filter_map(of).collect())
    }

    /// ADR-51: the committed (`gated`) streamed transactions of `epoch` that
    /// node `source` streamed and this replica still holds ahead of the log,
    /// in journal order: the rows an epoch member kept after its hold owner's
    /// retirement, and what a claimant of the fence re-ships. Each is a
    /// [`crate::BackupTx`] with the records as stored (a re-shipped one begins with
    /// its `TailOf`) and the delegation origin it arrived with. Speculative
    /// copies and other sources' are not listed.
    pub fn kept_streamed(
        &self,
        epoch: u64,
        source: u64,
    ) -> Result<Vec<crate::BackupTx>, MetaError> {
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for (seq, entry) in read_live(&r, self)? {
            let LiveEntry::Streamed {
                epoch: e,
                gated: true,
                ..
            } = entry
            else {
                continue;
            };
            if e != epoch {
                continue;
            }
            let Some(v) = r.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            if let SpecKind::Streamed {
                first,
                last,
                source: src,
                origin,
                ..
            } = row.kind
            {
                if src == source {
                    out.push(crate::BackupTx {
                        first,
                        last,
                        records: row.records,
                        origin,
                    });
                }
            }
        }
        out.sort_by_key(|t| t.first);
        Ok(out)
    }

    /// Plan 30 §M9: install one of the holder's backup-acked journal
    /// transactions (rows `first..=last` of its tenure at `epoch`, streamed
    /// by node `source`) ahead of the log, as a `Streamed` entry (see
    /// [`SpecKind::Streamed`]). Installed already (see the first check):
    /// nothing happens.
    pub fn install_streamed(
        &self,
        epoch: u64,
        source: u64,
        first: u64,
        last: u64,
        records: &[LogRecord],
    ) -> Result<(), MetaError> {
        self.install_streamed_committed(epoch, source, first, last, records, false, (0, 0))
    }

    /// [`Self::install_streamed`] for a transaction the holder streamed as
    /// committed (plan 43 C1-4, `StreamAhead.committed`): the entry is not
    /// stranded by a takeover of its epoch, and retires when a segment
    /// carries the row or its re-shipped `TailOf`. `origin` is the
    /// transaction's delegation origin `(gen, idx)` (`(0, 0)` for none): when
    /// it names a row this node holds as its own, the stream's delivery of
    /// that row is recorded, in this transaction (L1:
    /// [`local::note_deleg_streamed_tx`]).
    #[allow(clippy::too_many_arguments)]
    pub fn install_streamed_committed(
        &self,
        epoch: u64,
        source: u64,
        first: u64,
        last: u64,
        records: &[LogRecord],
        committed: bool,
        origin: (u64, u64),
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        // L1: the root's append of this node's own delegate row (the
        // stream delivers it, the early return below installs nothing):
        // from here on, the row is earlier than what the stream delivers.
        let marked = local::note_deleg_streamed_tx(&mut tx, self, epoch, origin)?;
        // Fix "capture under an epoch hold": already installed here —
        // the holder streams its journal from the start again for a
        // (re)subscriber, and a subscriber that restarted lost the
        // in-memory cursor that skipped what it holds while its replica
        // kept the entries (flex-backup seed 1230: a member back from a
        // crash re-applied the epoch journal it already held on top of
        // itself — a rename of a name a later create had reused). The
        // stream is contiguous and in order, so a transaction at or
        // below the highest installed one of this epoch is one this
        // replica has (or a hole it stepped over).
        // One read of the outstanding entries serves every helper below
        // (O1); it is read again after each step that writes them.
        let mut live = LiveSnap::read(&tx, self)?;
        if streamed_tip_in(&tx, self, &live, epoch).is_some_and(|tip| first <= tip) {
            if marked {
                tx.commit()?;
                self.flush_held_releases();
            }
            return Ok(());
        }
        // The mirror of `install_shadow`'s rule: this node's own op,
        // whose reply installed a shadow first, is not applied a second
        // time from the stream. The shadow *becomes* the streamed entry
        // (its effect is in place already): the segment then retires it
        // by skipping its rows like any streamed transaction's — which
        // is what keeps later streamed rows on top of it right (seed
        // 1402: a shadow retired the ordinary way had the segment's
        // unlink re-applied over a later streamed create) — and a
        // takeover strands it as this node's own op.
        // (A `DropHeld` in `records` takes nothing back here, however it is streamed:
        // until the log has it the drop did not happen, and this replica may have the
        // only copy of a row that it names. ADR-59 part B, D2.)
        let staged = UsageTracker::staging();
        // Seed 1678: this node's append, as the root of an earlier
        // tenure, of a delegate's row whose outcome the stream now carries
        // under the new holder's own identity is superseded here, as a
        // segment supersedes it (`superseded_root_appends_tx`): rolled back
        // and stranded quietly, so the stream's transaction installs in
        // log order instead of being skipped as "completed here".
        let mut sup_stranded = false;
        {
            let completes: HashSet<Rid> = records
                .iter()
                .filter_map(|r| match r {
                    LogRecord::Completed { rid } => Some(*rid),
                    _ => None,
                })
                .collect();
            let refused: HashSet<Rid> = records
                .iter()
                .filter_map(|r| match r {
                    LogRecord::Refused { rid, .. } => Some(*rid),
                    _ => None,
                })
                .collect();
            let origins: Vec<(u64, u64)> = if origin == (0, 0) {
                Vec::new()
            } else {
                vec![origin]
            };
            let sup = superseded_root_appends_tx(&tx, self, epoch, &origins, &completes, &refused)?;
            if !sup.is_empty() {
                sup_stranded = true;
                strand_tx(
                    &mut tx,
                    self,
                    &staged,
                    |e| matches!(e, LiveEntry::Local { first, .. } if sup.contains(first)),
                    true,
                    true,
                    None,
                    |e| matches!(e, LiveEntry::Local { first, .. } if sup.contains(first)),
                )?;
                live = LiveSnap::read(&tx, self)?;
            }
        }
        let mut adopt: Option<(u64, Rid, MutateOp, LockTag)> = None;
        for rec in records {
            if let LogRecord::Completed { rid } = rec {
                // Plan 30 §M11 phase 2b: this node's own delegate
                // transaction, executed (and completed) here, comes back
                // on the root's pre-S3 stream; applying it again would
                // replay its effect over what this delegate did since
                // (backup-crash seed 68018: a streamed copy of an unlink
                // removed the file the delegate had created after it).
                // The segment retires it by origin.
                if tx.get(&self.completed, rid.to_key())?.is_some() {
                    // (A marked call must not commit a strand and then skip the apply.)
                    debug_assert!(!sup_stranded || !marked);
                    if marked {
                        tx.commit()?;
                        self.flush_held_releases();
                    }
                    return Ok(());
                }
                if let Some((seq, _, op, tag)) = shadow_row_in(&tx, self, &live, *rid)? {
                    adopt = Some((seq, *rid, op, tag));
                    break;
                }
            }
        }
        // Plan 45 §12 O1, the stream's side (`delegated-backup+links+
        // stalebase` seed 138): a shadow is adopted for the rid it names,
        // but it is the transaction's effect only if its records are the
        // transaction's. A replay of a stranded op answered by the
        // holder's dedup (`Accepted` with no records: the rid was done
        // there, at a position this replica lacks) installed a shadow that
        // applied nothing; adopted in place, the stream's create was never
        // applied here, the rename streamed after it found no entry, and
        // the segment skipped both as confirmed rows. A shadow whose
        // records are not the transaction's effect is rolled back and the
        // transaction's records applied in its place (the rewind below,
        // from the shadow on), still as this node's own op.
        let mut shadow_lacks_effect = None;
        if let Some((seq, ..)) = &adopt {
            if let Some(v) = tx.get(&self.spec, seq_key(*seq))? {
                let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                if !same_effect(&row.records, records) {
                    shadow_lacks_effect = Some(*seq);
                }
            }
        }
        // The stream is contiguous and in the holder's order, so every
        // shadow still outstanding here — a reply the stream has not
        // reached yet — belongs *after* this transaction, and a
        // shadow it confirms belongs *here*, after everything streamed
        // or tailed before it. A reply can overtake the stream (they
        // travel apart, and one backup acknowledgement releases both):
        // then this transaction, or one tailed or streamed before it,
        // sits on top of a shadow it precedes. So can a segment when the
        // reply's `base` fell short (a delegate's did, see
        // `constellation_authority`'s `delegate_execute_now`). Installed
        // at the end, or adopted in place, that order is permanent: the
        // segment skips streamed rows (chaos-soak-4 seed 42, `wf293`:
        // node 0 installed its rebased whole-file write as a shadow, node
        // 3's earlier write then landed on top of it, the stream's copy
        // of node 0's own write adopted the shadow without re-applying
        // it, and node 0 served node 3's content while the log and every
        // other replica ended on node 0's). When that order matters (the
        // keys overlap), roll back to the oldest outstanding shadow and
        // redo in the log's order.
        let out_of_place = streamed_out_of_place(
            &tx,
            self,
            &mut live,
            epoch,
            adopt.as_ref().map(|a| a.0),
            records,
        )?;
        let cutoff = match (out_of_place, shadow_lacks_effect) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let Some(cutoff) = cutoff {
            insert_streamed_tx(
                &mut tx,
                self,
                &staged,
                &mut live,
                cutoff,
                StreamedTx {
                    epoch,
                    source,
                    first,
                    last,
                    records,
                    adopt,
                    gated: committed,
                    origin,
                },
            )?;
            let (bytes, files) = staged.raw_delta();
            adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
            tx.commit()?;
            self.flush_held_releases();
            staged.drain_into(self.usage_tracker());
            return Ok(());
        }
        if let Some((seq, rid, op, tag)) = adopt {
            if let Some(v) = tx.get(&self.spec, seq_key(seq))? {
                let mut row: SpecRow = crate::record::from_bytes_exact(&v)?;
                let gated = committed || matches!(row.kind, SpecKind::Shadow { gated: true, .. });
                row.kind = SpecKind::Streamed {
                    epoch,
                    first,
                    last,
                    source,
                    gated,
                    origin,
                    own: Some((rid, op, tag)),
                };
                put_row(&mut tx, &self.spec, seq, &row)?;
                tx.insert(
                    &self.spec_live,
                    seq_key(seq),
                    postcard::to_allocvec(&LiveEntry::Streamed {
                        epoch,
                        ident: super::member::tail_identity(records).unwrap_or((epoch, first)),
                        last,
                        gated,
                    })?,
                );
            }
            let (bytes, files) = staged.raw_delta();
            adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
            tx.commit()?;
            self.report_rolled_back();
            staged.drain_into(self.usage_tracker());
            return Ok(());
        }
        self.install_speculative_tx(
            tx,
            staged,
            SpecKind::Streamed {
                epoch,
                first,
                last,
                source,
                gated: committed,
                origin,
                own: None,
            },
            records,
            OnSkip::Keep,
        )
        .map(|_| ())
    }

    /// `staged` may carry usage the caller's transaction already moved
    /// (a retraction); it is persisted with this install's.
    ///
    /// `on_skip`: with [`OnSkip::Refuse`], when the replay skips any record (the local state
    /// is not the one the sequencer evaluated the records against), install
    /// nothing: the transaction is dropped unfinished, which aborts it (the
    /// namespace writes, the `dirty` rows the capture wrote in it and the
    /// usage delta staged in `staged`, which is not drained), and `false` is
    /// returned. An entry that applied only part of its records would stand
    /// for an effect it lacks. `true`: installed.
    ///
    /// An aborted pass leaves two effects outside the transaction, both
    /// harmless: `note_snapshot_change` has bumped `snapshot_gen` (a
    /// spurious invalidation) and the hybrid clock has observed the
    /// records' timestamps.
    fn install_speculative_tx(
        &self,
        mut tx: SingleWriterWriteTx,
        staged: UsageTracker,
        kind: SpecKind,
        records: &[LogRecord],
        on_skip: OnSkip,
    ) -> Result<bool, MetaError> {
        let capture = Capture::new();
        let (skipped, applied) = {
            let cx = ApplyCx {
                dirty: self.dirty_capturing(&capture),
                durable: false,
                logged: false,
            };
            apply_batch_tx(
                &mut tx,
                self,
                cx,
                records,
                &TouchSet::default(),
                &staged,
                true,
            )?
        };
        if on_skip == OnSkip::Refuse && skipped > 0 {
            drop(tx);
            // Holds the aborted pass staged are harmless (the flush checks
            // the committed hold key); clear them with this thread's.
            self.flush_held_releases();
            return Ok(false);
        }
        let usage = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, usage.0, usage.1)?;
        record_tx(&mut tx, self, kind, applied, capture.finish(), usage)?;
        tx.commit()?;
        self.flush_held_releases();
        staged.drain_into(self.usage_tracker());
        Ok(true)
    }

    /// Apply one tailed, non-fenced log segment at `seq` (from a holder at
    /// `epoch`), in one transaction with every plan 30 §M3 rule around
    /// it:
    ///
    /// 1. strand every outstanding entry below `epoch` (rollback, redo,
    ///    shadows and this node's own unshipped transactions queued for
    ///    replay) — except a shadow this very segment completes, which
    ///    simply retires below;
    /// 2. apply the records: *before* this node's own outstanding `Local`
    ///    transactions when there are any (they can only ship after this
    ///    segment), otherwise at the end, captured as a `Foreign` row if
    ///    anything is still outstanding. Records colliding with `pending`
    ///    (this node's *uncaptured* unshipped journal —
    ///    [`Meta::pending_touches`]) are skipped;
    /// 3. retire the shadows it completes and the hints its position
    ///    passes, and compact;
    /// 4. advance `applied_seq` to `seq`.
    pub fn apply_segment(
        &self,
        seq: u64,
        epoch: u64,
        records: &[LogRecord],
        pending: &TouchSet,
    ) -> Result<SegmentApplied, MetaError> {
        self.apply_segment_rows(seq, epoch, 0, &[], &[], records, pending)
    }

    /// [`Self::apply_segment`] with the segment's journal bookkeeping
    /// (plan 30 §M9): the shipping tenure's `through` and the journal
    /// seqs of its rows, which retire the `Streamed` entries they
    /// confirm (step 3).
    /// Plan 30 §M11: `origins` are the delegation origins of the rows
    /// (parallel to `rows`; `(0, 0)` for the shipper's own). A row of a
    /// generation this node executed as the delegate is its own
    /// transaction coming back through the log: its records are skipped
    /// (applied here already) and the transaction retires like a shipped
    /// one. A `DelegateNodeEnded` record strands what is left of that generation
    /// here (the delegate's unappended rows, rolled back and queued for
    /// replay by rid).
    #[allow(clippy::too_many_arguments)]
    pub fn apply_segment_rows(
        &self,
        seq: u64,
        epoch: u64,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
        pending: &TouchSet,
    ) -> Result<SegmentApplied, MetaError> {
        self.apply_shipped_rows(false, seq, epoch, through, rows, origins, records, pending)
    }

    /// [`Self::apply_segment_rows`]. `own`: this node shipped the segment, and lost some of its
    /// rows from the journal since (a deposition). Those are applied; one that the journal still
    /// has is in effect here, and retires as shipped.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_shipped_rows(
        &self,
        own: bool,
        seq: u64,
        epoch: u64,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
        pending: &TouchSet,
    ) -> Result<SegmentApplied, MetaError> {
        let applied =
            self.apply_shipped_rows_tx(own, seq, epoch, through, rows, origins, records, pending)?;
        // (After the commit: what the backup's trim takes as applied.)
        if self.backup_tail_top.lock().unwrap().is_some() || self.has_tail_marks() {
            self.shipped_now.lock().unwrap().note(records);
        }
        // (The segment is applied: a failed trim only leaves rows stored.)
        if let Err(e) = self.backup_drop_marked() {
            tracing::warn!(error = %e, "trimming the backup tail failed");
        }
        Ok(applied)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_shipped_rows_tx(
        &self,
        own: bool,
        seq: u64,
        epoch: u64,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
        pending: &TouchSet,
    ) -> Result<SegmentApplied, MetaError> {
        let prev_applied = crate::store::applied_pos_at(&self.db.read_tx(), &self.local)?;
        let first_of_epoch = prev_applied.is_none_or(|pos| pos.epoch < epoch);
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let mut part = if first_of_epoch {
            self.apply_own_markers_tx(&mut tx, &staged, epoch)?.part
        } else {
            AppliedPart::default()
        };
        part += self.apply_segment_tx(
            &mut tx,
            &staged,
            Segment {
                seq,
                epoch,
                through,
                rows,
                origins,
                records,
                pending,
                prev_applied,
                first_of_epoch,
                own,
            },
        )?;
        let AppliedPart {
            done,
            orphan_cuts,
            own_seqs,
        } = part;
        let seg_pos = JournalPos {
            epoch,
            jseq: through,
        };
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let changes = records.iter().any(LogRecord::changes_an_entry);
        crate::store::note_applied_seq_tx(&mut tx, &self.local, seq, changes)?;
        crate::store::note_applied_pos_tx(&mut tx, &self.local, seg_pos)?;
        super::member::note_ahead_tx(&mut tx, self, epoch, rows, records)?;
        super::dropped::settle_along_tx(&mut tx, self)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        tx.commit()?;
        self.lower_deleg_any();
        self.after_drop_plan_commit();
        for (gen, cut) in orphan_cuts {
            tracing::info!(
                gen = %crate::delegation::GenLabel::of(gen),
                cut,
                "a takeover marker ended a delegation generation whose grant never reached the log"
            );
            self.session.void_stream(gen, cut);
            self.session.note_void_cut(gen, cut);
        }
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        if !own_seqs.is_empty() {
            if let Some(&upto) = own_seqs.iter().max() {
                let _ = self.prune_recent_shipped(upto);
            }
        }
        if done.member != Default::default() || self.has_member_copies() {
            let _ = self.refresh_member_copy_flag();
        }
        Ok(done)
    }

    /// Apply this node's own markers, which the log never delivers to it, as
    /// every other replica applied them when it did, oldest first. All but the
    /// last one of `epoch`: the gate that asks judges that one itself, around the
    /// tail it re-ships (`reship_epochs_at_takeover`). Asked by the first
    /// segment of an epoch, by the strand of a claim and by a rebuild.
    pub(crate) fn apply_own_markers_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        staged: &UsageTracker,
        epoch: u64,
    ) -> Result<OwnMarkers, MetaError> {
        let mut kept = Vec::new();
        for guard in tx.prefix(&self.local, OWN_MARKER.as_bytes()) {
            let (k, v) = guard.into_inner()?;
            kept.push((k, postcard::from_bytes::<OwnMarker>(&v)?));
        }
        let mut out = OwnMarkers {
            any: !kept.is_empty(),
            ..OwnMarkers::default()
        };
        for (k, _) in &kept {
            tx.remove(&self.local, k.clone());
        }
        if let Some((_, last)) = kept.pop_if(|(_, last)| last.pos.epoch == epoch) {
            out.last_first = Some(last.first);
        }
        for (_, marker) in kept {
            out.part += self.apply_segment_tx(
                tx,
                staged,
                Segment {
                    seq: marker.seq,
                    epoch: marker.pos.epoch,
                    through: marker.pos.jseq,
                    rows: &[],
                    origins: &[],
                    records: &marker.records,
                    pending: &TouchSet::default(),
                    // (The end of the epoch before was noted with the position.)
                    prev_applied: None,
                    first_of_epoch: marker.first,
                    own: false,
                },
            )?;
        }
        Ok(out)
    }

    /// [`apply_batch_tx`] for the records of segment `seq`. Debug and test
    /// builds check here what [`LogRecord::changes_an_entry`] promises: a
    /// batch without a change marks no key dirty. Around the records' own
    /// apply only: a strand or a marker in the same transaction, and the redo
    /// after a rewind, mark keys of their own.
    #[allow(clippy::too_many_arguments)]
    fn apply_segment_records_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        seq: u64,
        cx: ApplyCx<'_>,
        records: &[LogRecord],
        pending: &TouchSet,
        staged: &UsageTracker,
        keep: bool,
    ) -> Result<(usize, Vec<LogRecord>), MetaError> {
        let check = cfg!(any(test, debug_assertions, feature = "test-util"))
            && !records.iter().any(LogRecord::changes_an_entry);
        let before = match check {
            true => Some(crate::store::last_dirty_seq(&*tx, &self.local)?),
            false => None,
        };
        let out = apply_batch_tx(tx, self, cx, records, pending, staged, keep)?;
        if let Some(before) = before {
            if crate::store::last_dirty_seq(&*tx, &self.local)? != before {
                let marked = crate::store::dirty_after(&*tx, &self.dirty, before)?;
                panic!(
                    "segment {seq} counts as no change of an entry but marked {marked:?} dirty: \
                     {records:?}"
                );
            }
        }
        Ok(out)
    }

    /// The transactions of no stream that a segment of this node's own carries and that its
    /// journal still has, as `(first, last, spec_seq)`. Fails if the journal has another
    /// transaction at such a seq: that is not the segment's journal.
    fn own_root_txs_of_segment(
        &self,
        tx: &SingleWriterWriteTx,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
    ) -> Result<Vec<(u64, u64, Option<u64>)>, MetaError> {
        let no_atime = |rec: &&LogRecord| !matches!(rec, LogRecord::Atime { .. });
        let shipped: HashMap<u64, &LogRecord> = (rows.iter().copied())
            .zip(records.iter().filter(no_atime))
            .enumerate()
            .filter(|(i, _)| origins.get(*i).is_none_or(|o| o.0 == 0))
            .map(|(_, row)| row)
            .collect();
        let mut out = Vec::new();
        let mut done = 0;
        for first in rows.iter().filter(|r| shipped.contains_key(r)) {
            if *first <= done {
                continue;
            }
            read_faults::check("own row of a segment")?;
            let Some(head) = local::get_journal_tx_head(tx, self, *first)? else {
                if local::journal_records(tx, self, *first, *first)?.is_empty() {
                    continue;
                }
                return Err(MetaError::Invalid(format!(
                    "row {first} of the journal is in no transaction"
                )));
            };
            done = head.last;
            let same = local::journal_records(tx, self, *first, head.last)?
                .iter()
                .filter(|(_, rec)| no_atime(&rec))
                .all(|(seq, rec)| shipped.get(seq) == Some(&rec));
            if head.gen != 0 || !same {
                return Err(MetaError::Invalid(format!(
                    "the journal has another transaction at row {first} than the segment that \
                     this node shipped"
                )));
            }
            out.push((*first, head.last, head.spec_seq));
        }
        Ok(out)
    }

    /// What a segment does to this replica but for moving its position, in the
    /// caller's transaction.
    fn apply_segment_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        staged: &UsageTracker,
        segment: Segment<'_>,
    ) -> Result<AppliedPart, MetaError> {
        let Segment {
            seq,
            epoch,
            through,
            rows,
            origins,
            records,
            pending,
            prev_applied,
            first_of_epoch,
            own,
        } = segment;
        // Plan 30 §M11: the generations this segment recalls, from all of
        // its records — a `DelegateNodeEnded` the pre-S3 stream installed here first
        // is among the rows skipped below, and still ends its generation
        // (long-delegated-backup seed 78172: a requester's shadow of the
        // recalled generation was never stranded, and stayed forever).
        let recalled: HashSet<u64> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::DelegateNodeEnded { gen, .. } => Some(*gen),
                _ => None,
            })
            .collect();
        // The generations whose stream this segment's records release (all
        // the records, as for `recalled`).
        let released: Vec<u64> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::StreamReleased { gen, .. } => Some(*gen),
                _ => None,
            })
            .collect();
        // The same records' cuts, all of them also: kept below, in this
        // transaction.
        let ends: Vec<(u64, u64)> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::DelegateNodeEnded { gen, through, .. } => Some((*gen, *through)),
                _ => None,
            })
            .collect();
        let completes: HashSet<Rid> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            })
            .collect();
        // Fix "capture under an epoch hold": the log refuses a rid this
        // node holds a shadow of. The holder accepted the op, then let
        // it go — `repair drop-held` (poisoned or `--remote`) turned it
        // into a refused replay whose conflict copy the holder makes —
        // and journaled the outcome. The shadow's effect never reaches
        // the log: rolled back here. It never runs again; a content write's
        // entry stays queued for a copy of this node's own
        // ([`settle_refused_shadows_tx`]).
        let refused: HashSet<Rid> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::Refused { rid, .. } => Some(*rid),
                _ => None,
            })
            .collect();
        // The journal position this segment brings the replica to,
        // recorded at the end of the transaction; the hint retirement
        // below already counts it.
        let seg_pos = JournalPos {
            epoch,
            jseq: through,
        };
        // Plan 43 C1-4: the identities of re-shipped transactions this
        // segment carries (`TailOf`), and the groups it says the operator
        // abandoned.
        // Defect B: the transactions the holder's `repair drop-held` says it
        // rolled back (`DropHeld`).
        let drops = super::dropped::drops_of(epoch, rows, records)?;
        super::dropped::note_drops_tx(tx, self, &drops)?;
        if !own && !drops.is_empty() {
            super::dropped::keep_what_is_held_tx(tx, self)?;
        }
        let rolled = match drops.is_empty() {
            true => HashSet::new(),
            false => dropped_streamed_tx(tx, self)?,
        };
        let tail_ids: HashSet<(u64, u64)> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::TailOf { epoch, jseq, .. } => Some((*epoch, *jseq)),
                _ => None,
            })
            .collect();
        let abandoned: Vec<(u64, u64)> = records
            .iter()
            .filter_map(|rec| match rec {
                LogRecord::GroupAbandoned {
                    epoch,
                    gen: 0,
                    through_known,
                } => Some((*epoch, *through_known)),
                _ => None,
            })
            .collect();
        // Seed 2560: this node's appends, as a root of an earlier tenure, of
        // delegates' rows whose outcomes this segment carries under another
        // identity (`superseded_root_appends_tx`): stranded below, quietly.
        let superseded_appends =
            superseded_root_appends_tx(&*tx, self, epoch, origins, &completes, &refused)?;
        // ADR-59 part B (drop contiguity): this node's own outstanding stream
        // rows (a delegate's, never appended here) at a position a `DropHeld`
        // of the segment fills: the root's drop rolled their appended copy back
        // and the log carries the record there, not the row. Stranded below,
        // quietly (the root's queue owns the replay or the refusal), as a
        // streamed copy the record retires is.
        let filled_own = filled_own_rows_tx(&*tx, self, records)?;
        // ADR-43 (orphan grants): what the table lists before an operator's
        // abandon, or a takeover that carries no tail, strands the
        // speculation no successor re-ships (read only then; see
        // `orphaned_tx`).
        // Also the generations of the live shadows and hints of delegate
        // replies (`gen != 0`): a requester that never listed the grant
        // holds them, and the strand below may take the entry (queuing its
        // rid for replay, held while the generation lives) without ending
        // the generation.
        // A no-tail record proves nothing on a later marker of an epoch
        // (a root that re-adopts its own lease after a restart keeps its
        // epoch and ships a second marker, while its journal may still hold
        // the tail its first marker announced): only the first segment of
        // the epoch, the claim's own marker, carries the proof.
        let mut proof = OrphanProof::of(records);
        if !first_of_epoch {
            proof.no_tail = None;
        }
        let listed_before: std::collections::BTreeSet<u64> = if proof.is_empty() {
            Default::default()
        } else {
            self.named_generations_tx(&*tx)?
        };
        // Plan 46 M1.4 step 4 (SHOULD-3): a re-ship of this epoch's own
        // tail (a self-sealed holder re-claiming it) that the log announced
        // and has not yet finished: the `TailOf` of a copy the segment
        // passes may ride a later segment of the same re-ship, so the copy
        // stays until its identity is named or the re-ship is past it.
        let (reship_announced, reship_reached) =
            super::member::reship_progress_tx(&*tx, self, epoch, records)?;
        let reship_pending = |ident: (u64, u64)| {
            ident.0 == epoch
                && reship_announced.is_some_and(|t| ident.1 <= t)
                && reship_reached.is_none_or(|m| m < ident.1)
        };
        // (Not a streamed entry that this segment's claim carries, whichever epoch was given up.)
        let carries = super::member::CarriedEnds::of(records);
        let carried = |entry: &LiveEntry| match entry {
            LiveEntry::Streamed {
                epoch, ident, last, ..
            } => {
                // (The identity of a row that the holder had taken over is of an older epoch.)
                let place = if ident.0 == *epoch { ident.1 } else { *last };
                carries.has((*epoch, place), *ident)
            }
            _ => false,
        };
        let given_up = |entry: &LiveEntry| {
            !carried(entry)
                && abandoned
                    .iter()
                    .any(|(a, known)| entry.stranded_by_abandon(*a, *known, &tail_ids))
        };
        let strands = |entry: &LiveEntry| {
            (entry.stranded_by(epoch)
                && !matches!(entry, LiveEntry::Shadow { rid, .. } if completes.contains(rid)))
                || given_up(entry)
                || matches!(entry, LiveEntry::Shadow { rid, .. } if refused.contains(rid))
                || matches!(entry, LiveEntry::Streamed { ident, .. } if rolled.contains(ident))
                || matches!(entry, LiveEntry::Local { first, .. } if superseded_appends.contains(first))
                || matches!(entry, LiveEntry::Local { first, .. } if filled_own.contains(first))
                // A streamed transaction of this tenure the segment ships
                // *past* (`through` at or beyond its last row) without
                // naming its rows is gone from the holder's journal: it
                // was dropped there (`repair drop-held`, the poisoned or
                // the `--remote` case), never shipped, and never will be —
                // `journal_through_after` stops below any row still held
                // back or deferred. Its effects go with it: rolled back
                // here like any stranded speculation (a later streamed
                // transaction on the same keys is rolled back and redone
                // by the rewind; on the holder it was requeued by rid and
                // comes back through the log). Retiring it as confirmed
                // (M9's first rule) kept the dropped write in the member's
                // replica for good.
                // (Plan 43 C1-4: not a committed one. A row the holder's group
                // held and streamed as committed is re-shipped by whoever
                // continues the tenure — a self-sealed holder re-claiming its
                // own epoch numbers its journal on from the old one, so a
                // later segment's `through` passes the committed rows without
                // naming them, and they are in its re-ship.)
                // Plan 46 M1.4 step 4: a hold member's copy of what it
                // acknowledged is committed, and is no different once the
                // segment passes it without naming its rows and no `TailOf`
                // of this segment names it: nothing re-ships it (the owner
                // dropped it, or restarted without it). It strands and its
                // rid replays, as a speculative copy did; kept, it waited
                // for a re-ship that never came.
                // The same for a claim whose marker proves its predecessor's
                // tenure has no tail (`TailFollowsThrough{through: 0}`): the
                // member's copy of a hold row is the only one left, nobody
                // fetches it (a claim by TTL asks the lease's backups), and
                // kept as committed it would wait for ever. Its rid replays.
                || matches!(entry, LiveEntry::Streamed { epoch: e, gated: true, .. }
                    if proof.no_tail.is_some_and(|p| *e == p))
                || matches!(entry, LiveEntry::Streamed { epoch: e, last, gated, ident }
                    if *e == epoch
                        && through >= *last
                        && !rows.contains(last)
                        && (!*gated
                            || !(tail_ids.contains(ident)
                                || reship_pending(*ident))))
        };
        // Only a holder's own captured transactions (`gen` 0) among the
        // `Local` rows can strand here (`LiveEntry::stranded_by`); with
        // none of them outstanding, the other entries decide, and a
        // delegate's own stream rows are read only if the segment needs
        // them (`DelegRows`, below).
        let holder_locals = counter_get(&*tx, &self.local, KV_LOCAL_SPEC_COUNT)?
            > counter_get(&*tx, &self.local, KV_DELEG_SPEC_COUNT)?;
        let stranded = if holder_locals
            || !superseded_appends.is_empty()
            || !filled_own.is_empty()
            || live_non_local(&*tx, self)?
                .iter()
                .any(|(_, entry)| strands(entry))
        {
            // (What the holder rolled back is not queued for replay here:
            // its queue owns the replay or the refusal.)
            strand_tx(tx, self, staged, strands, true, true, None, |entry| {
                matches!(entry, LiveEntry::Streamed { ident, .. } if rolled.contains(ident))
                    || matches!(entry, LiveEntry::Local { first, .. } if superseded_appends.contains(first))
                    || matches!(entry, LiveEntry::Local { first, .. } if filled_own.contains(first))
            })?
        } else {
            Stranded::default()
        };
        if !refused.is_empty() && stranded.shadows > 0 {
            settle_refused_shadows_tx(tx, self, records)?;
        }
        // Plan 30 §M11: this node's own delegate transactions the segment
        // carries — their segment rows are skipped below, and the
        // transactions retire after the apply.
        let mut own_txs = self.journal_seqs_of_origins(&*tx, origins)?;
        let root_rows = match own {
            true => self.own_root_txs_of_segment(&*tx, rows, origins, records)?,
            false => Vec::new(),
        };
        own_txs.extend(&root_rows);
        for (gen, idx) in origins {
            local::bump_log_idx_tx(tx, self, *gen, *idx)?;
        }
        // ADR-59 part B (drop contiguity): a `DropHeld` is the log's no-op
        // row at each stream position it fills. (The dropper meeting its own
        // segment notes them in `own_drop_segment` too: idempotent.)
        for rec in records {
            self.note_drop_fills_tx(tx, rec.stream_fills())?;
        }
        if !drops.is_empty() {
            super::dropped::hole_streamed_tx(tx, self)?;
        }
        if origins.iter().any(|o| o.0 != 0) {
            tracing::trace!(
                seq,
                ?rows,
                ?origins,
                ?own_txs,
                "segment carries delegate origins"
            );
        }
        // Segment row -> the own transaction's `spec_seq` (its `Local`
        // speculation row, if captured).
        let own_rows: HashMap<u64, Option<u64>> = if own_txs.is_empty() {
            HashMap::new()
        } else {
            // (A head that cannot be read fails the segment: an own row
            // taken for another node's would be applied a second time.)
            let mut own_rows = HashMap::new();
            for (r, o) in rows.iter().zip(origins.iter()).filter(|(_, o)| o.0 != 0) {
                for (first, last, spec_seq) in &own_txs {
                    read_faults::check("own row of a segment")?;
                    if local::get_journal_tx_head(&*tx, self, *first)?
                        .is_some_and(|h| (h.gen, h.idx) == *o && h.last == *last)
                    {
                        own_rows.insert(*r, *spec_seq);
                        break;
                    }
                }
            }
            for (first, last, spec_seq) in &root_rows {
                own_rows.extend((*first..=*last).map(|r| (r, *spec_seq)));
            }
            own_rows
        };
        // Every outstanding entry — or, with no holder's own captured
        // transaction outstanding, every one but the delegation origins'
        // `Local` rows, read below only where the segment needs them
        // (`live_full`). Nothing else here looks at a `Local` entry.
        let mut live_full = holder_locals;
        let mut live: HashMap<u64, LiveEntry> = if live_full {
            read_live(&*tx, self)?.into_iter().collect()
        } else {
            live_non_local(&*tx, self)?.into_iter().collect()
        };
        let any_local = counter_get(&*tx, &self.local, KV_LOCAL_SPEC_COUNT)? > 0;
        // The hints this segment ends: the log now holds everything their
        // refusal was read at, or it changes their entry after that (the
        // later change ships only with or after the entry's own row: a
        // row touching a held-back row's keys is held too, plan 30 §M4).
        // Either way the log speaks for the entry from here on; a hint
        // kept past a later change would be redone over it by a rewind
        // (flex-zero seed 1000: `f0` put back over the rename that
        // replaced it, while rows held for their chunks kept `through`
        // below the refusal's position).
        let mut superseded: HashSet<u64> = HashSet::new();
        let mut hints_ending: HashSet<u64> = HashSet::new();
        for (spec_seq, entry) in &live {
            let LiveEntry::Hint { at, .. } = entry else {
                continue;
            };
            let later = touched_after(at, seq, epoch, rows, origins, records);
            let changed = !later.dentries.is_empty() || !later.inos.is_empty();
            if changed {
                if let Some(v) = tx.get(&self.spec, seq_key(*spec_seq))? {
                    let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                    if supersedes(&later, &row.records) {
                        superseded.insert(*spec_seq);
                        hints_ending.insert(*spec_seq);
                        continue;
                    }
                }
            }
            if hint_reached(&*tx, self, at, seq, Some(seg_pos))? {
                hints_ending.insert(*spec_seq);
            }
        }
        // Plan 30 §M9: the streamed transactions this segment carries are
        // applied already. Re-applying their records would not converge
        // (a `Create` re-runs once a later speculation renamed the name
        // away: two dentries on one inode), so their rows are skipped —
        // the outcome rows excepted: `Completed`, `Refused`, `InboxAck`,
        // `RequesterFloor` and `Unvouched` touch no namespace key, and the
        // streamed install (not durable) recorded none of them: the
        // `completed` row, the inbox watermark, the floor and the
        // `unvouched:` row only exist once the segment writes them.
        // (Long-backup seed 50412: a skipped `Refused` left the next
        // holder unaware of the refusal, and its inbox drain executed
        // the refused op.) The entry becomes a durable `Foreign` row
        // below: a later redo still carries its effect.
        let mut confirmed: Vec<(u64, u64, u64)> = Vec::new();
        for (spec_seq, entry) in &live {
            let LiveEntry::Streamed { epoch: e, last, .. } = entry else {
                continue;
            };
            if *e != epoch || !rows.contains(last) {
                continue;
            }
            if let Some(v) = tx.get(&self.spec, seq_key(*spec_seq))? {
                if let SpecKind::Streamed { first, .. } =
                    crate::record::from_bytes_exact::<SpecRow>(&v)?.kind
                {
                    confirmed.push((*spec_seq, first, *last));
                }
            }
        }
        // Plan 43 C3: a committed streamed transaction of an earlier tenure
        // that this segment completes (or refuses) by its rid under no
        // identity it names:
        // a root's append of a delegate's row that the next root appended
        // again from the delegate's re-stream (a successor's tail without
        // it: the tail a claimant fetched from a member copy). It is the
        // segment's record now, as one its `TailOf` names: rolled back and
        // applied in its place, and retired (left, it was redone over the
        // segment's own copy and waited for a `TailOf` for ever).
        let mut completed_streams: HashSet<u64> = HashSet::new();
        if !completes.is_empty() || !refused.is_empty() {
            for (spec_seq, entry) in &live {
                let LiveEntry::Streamed {
                    epoch: e,
                    ident,
                    gated: true,
                    ..
                } = entry
                else {
                    continue;
                };
                if *e >= epoch || tail_ids.contains(ident) {
                    continue;
                }
                if let Some(v) = tx.get(&self.spec, seq_key(*spec_seq))? {
                    let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                    // (A refusal's row too: its outcome is the record.)
                    if row.records.iter().any(|r| match r {
                        LogRecord::Completed { rid } => completes.contains(rid),
                        LogRecord::Refused { rid, .. } => refused.contains(rid),
                        _ => false,
                    }) {
                        completed_streams.insert(*spec_seq);
                    }
                }
            }
        }
        // Plan 30 §M11: with a `Local` row outstanding the segment is
        // inserted by a rewind (below), which rolls back every row from
        // the oldest one on. A streamed or own-delegate transaction that
        // the rewind rolls back is *not* applied any more: its records
        // apply from the segment, in log order (epoch seed 64010: redone
        // after the segment instead, a delegate's `Create` came back
        // after the rename the segment carried and the name diverged).
        //
        // A delegate's own stream transactions (`Local` rows of a
        // generation) are the exception: the segment goes under the
        // oldest one it conflicts with, not under the oldest one. Their
        // keys are the subtree's, which the log changes only through
        // this delegate's own rows (skipped below, or rolled back with
        // their row) or after a `DelegateNodeEnded` (which strands them); a segment
        // that touches none of them commutes with them, so it applies on
        // top, captured as a `Foreign` row — the state every replica
        // reaches when they ship after it (B-2's rule below, for the
        // delegate's rows). Rewinding them all for every segment made
        // each tailed segment cost the delegate's whole unappended stream
        // (`stress-ng-fs-nodes`: 110–240 transactions, 100–400 ms per
        // segment against ~150 segments a second; its core fell minutes
        // behind the holder's log, and its stream acknowledgements and
        // renewal answers with it). A holder's own unshipped rows keep
        // the rewind (gen 0: they may conflict with a late segment of
        // the previous tenure anywhere).
        let first_local = {
            let mut skipped: HashSet<u64> = confirmed
                .iter()
                .flat_map(|(_, first, last)| *first..=*last)
                .collect();
            skipped.extend(own_rows.keys());
            let mut jseqs = rows.iter();
            let touch = TouchSet::from_records(records.iter().filter(|rec| {
                if matches!(rec, LogRecord::Atime { .. }) {
                    return true;
                }
                let jseq = jseqs.next().copied();
                !jseq.is_some_and(|j| skipped.contains(&j))
            }));
            // Without a holder's own row, the delegation origins' rows are
            // all there is to look at: read only if one may touch the
            // segment's keys.
            if !live_full && any_local && deleg_rows_may_overlap(&*tx, self, &touch)? {
                live.extend(read_live(&*tx, self)?);
                live_full = true;
            }
            let holder_first = live
                .iter()
                .filter(|(_, entry)| matches!(entry, LiveEntry::Local { gen: 0, .. }))
                .map(|(seq, _)| *seq)
                .min();
            let mut delegate_rows: Vec<u64> = live
                .iter()
                .filter(|(seq, entry)| {
                    matches!(entry, LiveEntry::Local { gen, .. } if *gen != 0)
                        && holder_first.is_none_or(|h| **seq < h)
                })
                .map(|(seq, _)| *seq)
                .collect();
            delegate_rows.sort_unstable();
            let mut first = holder_first;
            for spec_seq in delegate_rows {
                let Some(v) = tx.get(&self.spec, seq_key(spec_seq))? else {
                    continue;
                };
                let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                if row_touches(&*tx, self, &row)?.overlaps(&touch) {
                    first = Some(spec_seq);
                    break;
                }
            }
            first
        };
        // EC2 campaign 4 B-2: the same for outstanding speculation of any
        // other kind that this segment's records overlap (or that it
        // retires): the segment is earlier in the log than it, so its
        // records must apply *under* it, not on top. Applied on top, a
        // record re-runs against state that already holds its own effect
        // and later ones, and replay is not idempotent across that: git's
        // loose object — `create tmp`, `link tmp obj`, `unlink tmp` — shadowed
        // here before the segment with the `create` arrived, re-created the
        // inode with `nlink 1` (the tmp name was gone), the `link` found
        // `obj` already there and added no link, and the `unlink tmp`
        // then dropped the inode under `obj`. A dangling `obj` on this
        // replica, published by it as the next holder: every fresh node
        // lost the object. A shadow the segment completes and a streamed
        // row it confirms are its own records; the rest are later ops.
        let first_overlap = {
            let incoming = incoming_touches(&*tx, self, records)?;
            let mut first: Option<u64> = None;
            for (spec_seq, entry) in &live {
                let candidate = match entry {
                    LiveEntry::Local { .. } => false,
                    LiveEntry::Streamed { .. }
                        if confirmed.iter().any(|(s, _, _)| s == spec_seq) =>
                    {
                        false
                    }
                    LiveEntry::Shadow { rid, .. } if completes.contains(rid) => true,
                    // Plan 43 C1-4: a committed streamed transaction the
                    // successor re-ships (its `TailOf` names it) is its
                    // segment's record now: rolled back and applied in its
                    // place, as a shadow this segment completes.
                    LiveEntry::Streamed { ident, .. }
                        if tail_ids.contains(ident) || completed_streams.contains(spec_seq) =>
                    {
                        true
                    }
                    _ => match tx.get(&self.spec, seq_key(*spec_seq))? {
                        Some(v) => {
                            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                            row_touches(&*tx, self, &row)?.overlaps(&incoming)
                        }
                        None => false,
                    },
                };
                if candidate && first.is_none_or(|f| *spec_seq < f) {
                    first = Some(*spec_seq);
                }
            }
            first
        };
        let first_rewind = match (first_local, first_overlap) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let rolled_back = |spec_seq: u64| first_rewind.is_some_and(|cutoff| spec_seq >= cutoff);
        let mut skipped_rows: HashSet<u64> = confirmed
            .iter()
            .filter(|(spec_seq, _, _)| !rolled_back(*spec_seq))
            .flat_map(|(_, first, last)| *first..=*last)
            .collect();
        let own_rolled_back: HashSet<u64> = own_rows
            .iter()
            .filter(|(_, spec_seq)| spec_seq.is_some_and(&rolled_back))
            .map(|(r, _)| *r)
            .collect();
        skipped_rows.extend(own_rows.keys().filter(|r| !own_rolled_back.contains(r)));
        let mut own_seqs: Vec<u64> = own_txs
            .iter()
            .flat_map(|(first, last, _)| *first..=*last)
            .collect();
        own_seqs.sort_unstable();
        // What the log says of the epochs' tails (the member copies' facts)
        // is in every record of the segment, installed ahead or not.
        let all_records = records;
        let own_tail = super::member::shipped_tails(&*tx, self, &own_seqs)?.unwrap_or_default();
        super::member::look_for_control_rows_again_tx(&*tx, self, all_records, &own_tail)?;
        let filtered: Vec<LogRecord>;
        let records: &[LogRecord] = if skipped_rows.is_empty() {
            records
        } else {
            let mut jseqs = rows.iter();
            filtered = records
                .iter()
                .filter(|rec| {
                    if matches!(rec, LogRecord::Atime { .. }) {
                        return true;
                    }
                    let jseq = jseqs.next().copied();
                    matches!(
                        rec,
                        LogRecord::Completed { .. }
                            | LogRecord::Refused { .. }
                            | LogRecord::InboxAck { .. }
                            | LogRecord::RequesterFloor { .. }
                            | LogRecord::Unvouched { .. }
                    ) || !jseq.is_some_and(|j| skipped_rows.contains(&j))
                })
                .cloned()
                .collect();
            &filtered
        };
        let mut inserted_before_local = false;
        let skipped = if let Some(cutoff) = first_rewind {
            inserted_before_local = first_local.is_some();
            // Plan 30 §M11: a delegate holds `Local` rows (its unretired
            // stream transactions) older than its shadows and hints, so
            // the insert-and-redo path is its ordinary one. What this
            // segment retires — a shadow whose completion it carries, a
            // hint whose floor it reaches, a streamed row it confirms —
            // is retired speculation whose effect the segment carries:
            // redone after it, a hint would resurrect the entry the
            // segment's later records moved (epoch seed 64010).
            let own_spec: HashSet<u64> = own_txs.iter().filter_map(|(_, _, s)| *s).collect();
            if !live_full {
                live.extend(read_live(&*tx, self)?);
            }
            let live_after: HashMap<u64, LiveEntry> = live
                .iter()
                .filter(|(spec_seq, entry)| match entry {
                    LiveEntry::Shadow { rid, .. } => !completes.contains(rid),
                    // Not "the segment reaches its floor": the next
                    // segment need not carry the entry, and one that does
                    // not must find it redone over itself.
                    LiveEntry::Hint { .. } => !hints_ending.contains(spec_seq),
                    LiveEntry::Streamed { ident, .. } => {
                        !confirmed.iter().any(|(s, _, _)| s == *spec_seq)
                            && !tail_ids.contains(ident)
                            && !completed_streams.contains(*spec_seq)
                    }
                    LiveEntry::Local { .. } => !own_spec.contains(spec_seq),
                })
                .map(|(s, e)| (*s, *e))
                .collect();
            rewind_tx(
                tx,
                self,
                staged,
                &live_after,
                &HashSet::new(),
                cutoff,
                Strand::PLAIN,
                Some(Inserted {
                    segment_seq: seq,
                    records,
                    pending,
                }),
            )?
            .1
        } else if !live.is_empty() || any_local {
            let capture = Capture::new();
            let row_staged = UsageTracker::staging();
            let (skipped, applied) = {
                let cx = ApplyCx {
                    dirty: self.dirty_capturing(&capture),
                    durable: true,
                    logged: true,
                };
                self.apply_segment_records_tx(tx, seq, cx, records, pending, &row_staged, true)?
            };
            let usage = row_staged.raw_delta();
            staged.adjust(usage.0, usage.1);
            record_tx(
                tx,
                self,
                SpecKind::Foreign { segment_seq: seq },
                applied,
                capture.finish(),
                usage,
            )?;
            skipped
        } else {
            let cx = ApplyCx {
                dirty: self.dirty_for_ns(),
                durable: true,
                logged: true,
            };
            self.apply_segment_records_tx(tx, seq, cx, records, pending, staged, false)?
                .0
        };
        let mut retired = retire_tx(tx, self, &completes, seq, Some(seg_pos), &superseded)?;
        // Plan 43 C1-4: the committed streamed transactions this segment
        // re-ships (`TailOf`) are in the log now; their entries retire.
        for (spec_seq, entry) in &live {
            let LiveEntry::Streamed { ident, .. } = entry else {
                continue;
            };
            if (tail_ids.contains(ident) || completed_streams.contains(spec_seq))
                && tx.get(&self.spec_live, seq_key(*spec_seq))?.is_some()
            {
                tx.remove(&self.spec_live, seq_key(*spec_seq));
                counter_add_tx(tx, &self.local, KV_SPEC_LIVE_COUNT, -1)?;
                retired += 1;
            }
        }
        for (spec_seq, _, _) in &confirmed {
            if let Some(v) = tx.get(&self.spec, seq_key(*spec_seq))? {
                let mut row: SpecRow = crate::record::from_bytes_exact(&v)?;
                row.kind = SpecKind::Foreign { segment_seq: seq };
                put_row(tx, &self.spec, *spec_seq, &row)?;
            }
            if tx.get(&self.spec_live, seq_key(*spec_seq))?.is_some() {
                tx.remove(&self.spec_live, seq_key(*spec_seq));
                counter_add_tx(tx, &self.local, KV_SPEC_LIVE_COUNT, -1)?;
                retired += 1;
            }
        }
        // Plan 30 §M11: the own delegate transactions this segment
        // carries are in the log now: retire them (journal rows deleted,
        // their `Local` rows converted or dropped, the acked watermark
        // moved as an out-of-order ship would, M4's rule).
        if !own_seqs.is_empty() {
            self.ack_rows_tx(tx, &own_seqs, seq, true)?;
            self.ship_holds_stale
                .store(true, std::sync::atomic::Ordering::SeqCst);
            retired += own_txs.len();
        }
        // The cut of every generation this segment ends, kept for a restart
        // and for an install that waits for the end
        // (`Meta::deleg_gens_awaiting_end`), in this transaction: a record
        // the root's stream installed first is among the rows skipped above
        // and is not applied again, and a cut written after the commit is
        // lost to a crash in between (the restart then voided at the log's
        // index of the generation, or not at all, below the record's cut).
        // Only raised, as the durable apply of the record does. (From every
        // record of the segment: `records` here is what was not skipped.)
        for (gen, through) in &ends {
            local::bump_void_cut_tx(tx, &self.local, *gen, *through)?;
            self.release_ended_gen_tx(tx, *gen)?;
            local::clear_released_whole_tx(tx, &self.local, *gen)?;
        }
        // ADR-43: a generation whose grant the segment proves will never be
        // in the log (an abandon, or a takeover that carries no tail) is
        // ended here as the log's `DelegateNodeEnded` would end it, at what the log
        // holds of it (`orphaned_tx`). The cut loop
        // above must run first: a generation this segment ends (the
        // stream installed the end before the marker) then has its cut key,
        // which the rule's exclusions read, and is not ended again at cut 0.
        let orphaned = if proof.is_empty() {
            Vec::new()
        } else {
            self.orphaned_tx(&*tx, &proof, &listed_before, &recalled)?
        };
        let mut orphan_cuts: Vec<(u64, u64)> = Vec::new();
        for gen in &orphaned {
            let cut = local::bump_void_cut_at_log_idx_tx(tx, &self.local, *gen)?;
            self.release_ended_gen_tx(tx, *gen)?;
            local::clear_released_whole_tx(tx, &self.local, *gen)?;
            orphan_cuts.push((*gen, cut));
        }
        let recalled: HashSet<u64> = recalled.iter().chain(orphaned.iter()).copied().collect();
        // Plan 30 §M11: a generation the log recalls strands whatever of
        // it this node still holds unappended (past the cut: everything
        // appended is before the `DelegateNodeEnded` record, hence retired above).
        let mut stranded = stranded;
        if !recalled.is_empty() {
            let more = strand_ended_tx(
                tx,
                self,
                staged,
                &recalled,
                (all_records.iter()).any(|r| matches!(r, LogRecord::GroupAbandoned { .. })),
            )?;
            stranded.shadows += more.shadows;
            stranded.hints += more.hints;
            stranded.locals += more.locals;
            stranded.deleg_dropped += more.deleg_dropped;
            stranded.answered_lost += more.answered_lost;
            stranded.deleg_append_queued += more.deleg_append_queued;
            // L1: the log ended these generations, so no `Local` row of
            // them is left to order (`local::note_deleg_streamed_tx`). Here
            // as well as in `replay::apply_one`: a `DelegateNodeEnded` the stream
            // installed first is among the rows skipped above, and the
            // streamed install must not clear the mark itself.
            for gen in &recalled {
                local::clear_deleg_streamed_tx(tx, &self.local, *gen);
            }
            // Phase 2b: stranding a delegate's own transaction drops its
            // rid's `completed` row (it never reached the log *as that
            // transaction*) — but this very segment may carry the rid's
            // completion or refusal (the root executed the requester's
            // retry): that outcome is the log's and stays, or a later
            // reply for the rid would install a shadow nothing retires
            // (delegated-partition seed 63000).
            let now_ms = constellation_fs_core::types::now_ns() / 1_000_000;
            for rec in records {
                let (rid, refused) = match rec {
                    LogRecord::Completed { rid } => (*rid, None),
                    LogRecord::Refused { rid, code } => (*rid, Some(*code)),
                    _ => continue,
                };
                if tx.get(&self.completed, rid.to_key())?.is_some() {
                    continue;
                }
                let row = match refused {
                    Some(code) => Meta::encode_refused_row(0, now_ms, code, &self.local),
                    None => Meta::encode_completed_row(0, now_ms, &self.local),
                };
                self.completed.put(tx, rid, row);
            }
        }
        // L1 (plan 46 M1.2 step 11): a holder's release is the last row of
        // its stream, carried by the log only after the rows the holder
        // ordered before it: its mark goes with it, as with the end. Here as
        // well as in `replay::apply_one` (a streamed install of the release
        // is among the rows skipped).
        for gen in &released {
            local::clear_deleg_streamed_tx(tx, &self.local, *gen);
        }
        // Plan 43 C1-4: what the log delivered tells the member copies
        // (coverage, `TailFollowsThrough`, an abandon, a newer marker).
        super::member::note_log_tail_tx(tx, self, epoch, all_records, prev_applied)?;
        super::aside::note_reshipped_tx(tx, self, all_records)?;
        if !drops.is_empty() {
            super::dropped::hole_dropped_tx(tx, self)?;
        }
        let member = super::member::member_rules_tx(
            tx,
            self,
            &super::member::Facts {
                epoch,
                through,
                rows,
                records: all_records,
                first_of_epoch,
                own: false,
            },
        )?;
        Ok(AppliedPart {
            done: SegmentApplied {
                skipped,
                stranded,
                retired,
                inserted_before_local,
                member,
            },
            orphan_cuts,
            own_seqs,
        })
    }

    /// Strand every outstanding entry accepted (or executed) below `epoch`.
    /// Three callers:
    /// - the takeover gate (plan 30 §M3a), with the epoch this node is
    ///   about to hold. The caller has tailed to head, so anything such an
    ///   entry's holder shipped has already retired it; what is left can
    ///   never reach the log any more;
    /// - a deposed holder (plan 30 §M3b, `cli::recovery::recover_deposed`),
    ///   with an epoch above its own: its unshipped transactions are
    ///   rolled back and queued for replay through the new holder;
    /// - the replay drain on a holder, for older-epoch leftovers.
    ///
    /// Queued ops are replayed by rid by the caller (`cli::recovery`).
    pub fn strand_below_epoch(&self, epoch: u64) -> Result<Stranded, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let stranded = strand_tx(
            &mut tx,
            self,
            &staged,
            |entry| entry.stranded_by_takeover(epoch),
            true,
            true,
            None,
            |_| false,
        )?;
        if !stranded.any() {
            return Ok(stranded);
        }
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        tx.commit()?;
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        Ok(stranded)
    }

    /// Plan 46 M1.2 step 7 (c3-spec §6.1): a deposition's strand.
    /// [`Self::strand_below_epoch`]'s fates, and a delegate's row this node
    /// appended as the root (`Local`, `appended`, journaled under a lease
    /// epoch below `floor`) is rolled back from its before-images, leaves the
    /// journal (and the generation's log index retracts) and is kept verbatim
    /// as a member copy of its generation (`backup_tail[DELEG_BACKUP_BASE +
    /// gen]`, key `idx`), in the same transaction. Never queued: the delegate
    /// holds the row until the log carries it and the next root's `DelegSeal`
    /// of a backup-less generation reads this copy. This node's own rows as a
    /// delegate are not appended rows: left alone (its live stream).
    pub fn strand_deposed(&self, floor: u64) -> Result<Stranded, MetaError> {
        self.strand_deposed_with(floor, false)
    }

    /// [`Self::strand_deposed`]. `own_stream` is the simulation's negative
    /// control (`Config::deposed_root_strands_own_stream`, ADR-55 R-I5): the
    /// rows this node journaled as the holder of its own stream (`Final`,
    /// answered) are rolled back with the root's rows. Never set by the
    /// daemon.
    pub fn strand_deposed_with(&self, floor: u64, own_stream: bool) -> Result<Stranded, MetaError> {
        self.strand_journal_with(|entry| {
            entry.stranded_by_takeover(floor)
                || Self::is_appended_below(entry, floor)
                || (own_stream
                    && matches!(
                        entry,
                        LiveEntry::Local { epoch, gen, appended: false, .. }
                            if *gen != 0 && *epoch != 0 && *epoch < floor
                    ))
        })
    }

    /// A delegate's row this node appended as the root, journaled under an
    /// epoch below `floor` ([`Self::strand_deposed`]'s kept-as-copy clause).
    fn is_appended_below(entry: &LiveEntry, floor: u64) -> bool {
        matches!(
            entry,
            LiveEntry::Local { epoch, gen, appended: true, .. }
                if *gen != 0 && *epoch < floor
        )
    }

    /// The strand both deposition strands share: the entries `pred` names
    /// are rolled back, delegates' appended rows kept as member copies, and
    /// the journal compacted, in one transaction.
    fn strand_journal_with(
        &self,
        pred: impl Fn(&LiveEntry) -> bool,
    ) -> Result<Stranded, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let stranded = strand_tx(&mut tx, self, &staged, pred, true, true, None, |_| false)?;
        if !stranded.any() {
            return Ok(stranded);
        }
        // b677: the rows this tenure's clients were told are committed left
        // its journal for the member copy of their epoch, so the tenure can
        // never be revived (its journal no longer holds them): the epoch is
        // sealed in the same transaction (a later claim of the lease takes
        // the copy as the tail and lands above it), and the copy is made
        // contiguous for that claim.
        let mut sealed = false;
        if stranded.member_copied_epoch > 0 {
            super::member::fill_gaps_tx(&mut tx, self, stranded.member_copied_epoch)?;
            sealed = super::backup::raise_seal_tx(&mut tx, self, stranded.member_copied_epoch)?;
            // The mark says "this deposition sealed the epoch, nobody was
            // answered": only where the seal rose here. A seal that already
            // stood came from a claimant's seal this node answered (its key
            // is forgotten at a restart), and that sealer's claim keeps the
            // ordinary rules. Synced with the seal below.
            if sealed {
                super::backup::raise_deposed_mark_tx(&mut tx, self, stranded.member_copied_epoch)?;
            }
        }
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        tx.commit()?;
        #[cfg(any(test, feature = "test-util"))]
        if FAIL_STRAND_AFTER_COMMIT.with(|c| c.replace(false)) {
            return Err(MetaError::Io(std::io::Error::other(
                "injected strand fault after the commit (testing only)",
            )));
        }
        if sealed {
            // On stable storage before the caller acts on the strand (M16,
            // as `backup_seal`): a seal forgotten on a power loss would let
            // the claim revive the tenure over a journal without its rows.
            self.sync()?;
        }
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        // The strand took rows out of the journal: an appends' tip left above
        // the shipped watermark costs every dependency check a range scan.
        // Best effort: the strand has committed, and a failed lowering only
        // leaves the tip high (a scan), so it must not turn into an error
        // that skips the caller's bookkeeping of the stranded rows.
        if let Err(error) = self.lower_holder_append_tip() {
            tracing::warn!(%error, "lowering the holder append tip after a strand failed");
        }
        Ok(stranded)
    }

    /// The appended-row half of [`Self::strand_deposed`] alone, for a node
    /// that holds no lease and learns that a newer tenure (a segment of epoch
    /// `floor`) has begun: a restarted old root. A delegate's row this node
    /// appended as the root (`Local`, `appended`, journaled under an epoch
    /// below `floor`) and never shipped can no longer reach the log of that
    /// tenure. It is rolled back from its before-images, kept as a member
    /// copy of its generation, and the generation's log index retracts below
    /// it, in one transaction. Left in the journal it counted as part of the
    /// log in a dependency wait of this node's own stream (`reaches`), and an
    /// op executed on it was answered on a row the log may never carry.
    /// Every other entry is left to the segment's own apply
    /// ([`Self::apply_segment_rows`]).
    pub fn strand_appended_below(&self, floor: u64) -> Result<Stranded, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        if FAIL_STRAND_APPENDED.with(|c| c.replace(false)) {
            return Err(MetaError::Io(std::io::Error::other(
                "injected strand fault (testing only)",
            )));
        }
        self.strand_journal_with(|entry| Self::is_appended_below(entry, floor))
    }

    /// The takeover gate's strand (plan 30 §M3a × §M9 × §M11): everything
    /// [`Self::strand_below_epoch`] strands, and this node's own
    /// transactions as the *delegate* of generations `own_gens` (a
    /// `Local` row of one of them; the fast path may have executed some
    /// after the lease was acquired, under its epoch). A delegate that
    /// takes the root over has those rows in its journal *before* the predecessor's backup
    /// tail it is about to re-apply, but the log orders them the other
    /// way: the tail holds the predecessor's appends of them (after the
    /// `DelegateNode` that granted them, and before whatever it appended
    /// later), and the rest were never appended. Shipped in journal
    /// order, they overtook the predecessor's tail (delegated-holder-cut
    /// seed 772: a create in `d1` shipped ahead of the tail's rename of
    /// the same name out of `d1`). Stranded here, the tail re-journals
    /// the appended ones in their place (completing their rids) and the
    /// queued replay re-executes the rest by rid after it, in order.
    ///
    /// Every own generation is marked in the same transaction
    /// ([`Meta::deleg_ended_at_gate`], plan 46 M1.2 step 6, c3-spec D7): it
    /// ends at this gate, and this node never executes in it again. The
    /// rows the predecessor never appended leave the journal here (the
    /// tail re-journals the appended ones, the gate re-appends the rest
    /// verbatim under their generation when it can, and what does not go
    /// back is replayed by rid as root rows), so the stream has no hole:
    /// its counter is set to what the log holds of it at the end of this
    /// transaction, and again after the gate's re-append
    /// ([`local::end_own_streams_at_log_tx`]). The generation ends at that,
    /// by this node once its gate opens, or by whichever root inherits it
    /// if this node crashes or loses the lease first
    /// (`locks-unlinked-delegated-dbackup-random` seeds 2477 and 2982: the
    /// delegate-turned-root crashed inside its takeover gate, restarted as
    /// the generation's delegate and streamed index 6 to a root waiting
    /// for 3, forever). The mark is never cleared: generations are never
    /// reused (ADR-43: a number carries the epoch of the tenure that
    /// minted it, so no two tenures mint the same one).
    ///
    /// The mark is also the gate's fence. The strand, the backup tail
    /// and the replay are separate store transactions, and nothing of
    /// this node may execute on the replica between the strand and the
    /// end of the replay; the delegate's own fast path executes straight
    /// against the store, admitted by the engine's mirror of the core's
    /// delegation table, which lags the core by an event. A write that
    /// had been admitted before the strand and reached the writer lock
    /// after it landed first, under the stranded rows' names (`f7`: the
    /// replay found the name taken, the stranded rename moved the fresh
    /// inode). [`Meta::begin_local`] therefore refuses a delegate's own
    /// execution under a marked generation (`MetaError::NotAdmitted`),
    /// unwritten, at the write under the writer lock, and the engine
    /// sends the op through the core, whose gate parks it until the
    /// replay is done.
    pub fn strand_for_takeover(
        &self,
        epoch: u64,
        own_gens: &[u64],
        abandoned: Option<u64>,
    ) -> Result<Stranded, MetaError> {
        let proof = OrphanProof {
            upto: abandoned,
            upto_through: 0,
            no_tail: None,
        };
        self.strand_for_takeover_carrying(epoch, own_gens, abandoned, &HashSet::new(), &proof)
    }

    /// [`Self::strand_for_takeover`], with the rids of the delegate rows the
    /// tail the gate re-applies carries (`carried`): a committed shadow of
    /// a delegate's answer is taken out only if the tail carries its row
    /// ([`LiveEntry::superseded_by_takeover`]).
    ///
    /// ADR-43 (orphan grants): `proof` is what this claim's own marker proves
    /// ([`OrphanProof::of`] its records). The claimant never applies its own
    /// marker as a segment, so the rule `apply_segment_rows` runs on every
    /// other replica runs here, in the strand's transaction: a generation the
    /// log will never grant is ended at what the log holds of it (0), and this
    /// node's own rows of it as its delegate are rolled back and replayed by
    /// rid. Left in the journal, they shipped as this root's first rows,
    /// rows of a generation with no `DelegateNode` in the log, ahead of the
    /// stranded root rows they were executed on.
    pub fn strand_for_takeover_carrying(
        &self,
        epoch: u64,
        own_gens: &[u64],
        abandoned: Option<u64>,
        carried: &HashSet<Rid>,
        proof: &OrphanProof,
    ) -> Result<Stranded, MetaError> {
        Ok(self
            .reship_at_takeover(
                Some(StrandArgs {
                    epoch,
                    own_gens,
                    abandoned,
                    carried,
                    proof,
                    marker: &[],
                    own_lost_from: &BTreeMap::new(),
                    reappend_version: 0,
                }),
                None,
            )?
            .stranded)
    }

    /// Plan 46 M1.2 step 5 (c3-spec D3, D4): a takeover's re-ship, in ONE
    /// store transaction: the strand (`strand`: everything
    /// [`Self::strand_for_takeover_carrying`] does, which includes the
    /// successor's own entries the tail carries — C1-4's `superseded` — and
    /// the fence mark of every own generation) and then the predecessor's
    /// sealed tail (`tail`), verbatim: each transaction of its contiguous
    /// prefix journaled with the records as the tail holds them, in order
    /// (an `Atime`, a `Refused` and an `InboxAck` row included), under its
    /// identity (`TailOf`) and its delegation origin, then the tail's move
    /// into the member copy of its epoch and its clear. Both halves or
    /// neither commit.
    ///
    /// A record that does not apply is [`MetaError::TailDiverged`]: the
    /// tail extends the archive prefix this replica holds (the strand took
    /// out what it carries), so every record applies exactly; one that does
    /// not is a broken premise, reported, never journaled, and nothing of
    /// the strand or of the tail's earlier rows is visible. The caller
    /// keeps the takeover gate closed. The same tail fails the same way on
    /// a retry, so the retry is idempotent and the node does not serve as
    /// root until the premise is repaired (the operator's decision: stop
    /// this node so another claimant fetches the tail, or abandon the
    /// group). There is no recovery that drops the rows.
    ///
    /// V3 (c3-spec §8): no reader and no writer of the successor sees a
    /// state between the rollback of a committed entry and its
    /// re-application, and a crash between the strand and the tail (two
    /// transactions before) cannot leave the strand without the tail it
    /// made room for. The cost is the writer lock for the whole tail
    /// (measured: `reship_lock_hold_over_a_large_tail`).
    ///
    /// A transaction of the tail whose rid already has an outcome here is
    /// skipped (`tail_done`: the log carried it), a hole or a transaction
    /// past the sealed hold's contiguous prefix (`through`; never
    /// acknowledged, its client retries by rid) is not re-shipped.
    pub fn reship_at_takeover(
        &self,
        strand: Option<StrandArgs<'_>>,
        tail: Option<TailArgs>,
    ) -> Result<ReshipReport, MetaError> {
        self.reship_epochs_at_takeover(strand, tail.as_slice())
    }

    /// This node's appends of delegates' rows, each with its place among `order`.
    fn own_rows_tx(
        &self,
        tx: &impl Readable,
        tails: &[(TailArgs, Vec<crate::BackupTx>)],
        order: &[(usize, usize)],
        report: &mut ReshipReport,
    ) -> Result<OwnRows, MetaError> {
        // Where each row and each position of a stream is.
        let mut places: HashMap<(u64, u64), usize> = HashMap::new();
        let mut in_stream: HashMap<(u64, u64), Vec<usize>> = HashMap::new();
        // The last index of each stream that a tail names at or below its `through`.
        let mut top: HashMap<u64, u64> = HashMap::new();
        for (at, &(ti, i)) in order.iter().enumerate() {
            let (t, bt) = (&tails[ti].0, &tails[ti].1[i]);
            if bt.origin.0 != 0 && bt.last <= t.through {
                let top = top.entry(bt.origin.0).or_default();
                *top = (*top).max(bt.origin.1);
            }
            if bt.records.is_empty() {
                continue;
            }
            places.entry(ident_of(t, bt)).or_insert(at);
            if bt.origin.0 != 0 {
                in_stream.entry(bt.origin).or_default().push(at);
            }
        }
        // (A copy has some of its rows only as holes, so the epoch and the seq count.)
        let held = |epoch: u64, last: u64| {
            let mut tails = tails.iter().filter(|(t, _)| t.epoch == epoch).peekable();
            tails.peek().is_none() || tails.any(|(t, _)| last <= t.through)
        };

        // This node's rows in the order of its journal, each with its place.
        let mut rows = Vec::new();
        let mut own_stream: Vec<TouchSet> = Vec::new();
        let mut crossed: Vec<(u64, usize)> = Vec::new();
        let mut behind = 0;
        for (first, j) in local::read_journal_tx_heads(tx, self)? {
            // (All of a root's row is seldom needed.)
            let whole = j.gen != 0 || !own_stream.is_empty();
            let upto = if whole { j.last } else { first };
            let records: Vec<LogRecord> = (local::journal_records(tx, self, first, upto)?)
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            if j.gen != 0 && !j.appended {
                // (This node's own stream: put back behind the tails.)
                own_stream.push(TouchSet::from_records(records.iter()));
                continue;
            }
            let ident = crate::store::member::tail_identity(&records).unwrap_or((j.epoch, first));
            if j.gen == 0 {
                let slot = behind.max(places.get(&ident).map_or(0, |at| at + 1));
                let keys = TouchSet::from_records(records.iter());
                if own_stream.iter().any(|of| of.overlaps(&keys)) {
                    crossed.push((first, slot));
                }
                behind = slot;
                continue;
            }
            let named = named_last(&records);
            let ident_last = named.map_or(j.last, |(_, last)| last);
            let head = local::get_journal_tx(tx, self, first)?
                .ok_or_else(|| MetaError::Invalid(format!("journal row {first} without a head")))?;
            let mut row = OwnAppend {
                ident,
                ident_last,
                held_as: None,
                first,
                last: j.last,
                epoch: j.epoch,
                origin: (j.gen, j.idx),
                deps: head.deps,
                class: j.class,
                captured: j.spec_seq.is_some(),
                confirmed: top.get(&j.gen).is_some_and(|top| j.idx <= *top)
                    || held(j.epoch, j.last)
                    || held(ident.0, ident_last),
                records,
            };
            let mut same = in_stream.remove(&row.origin).unwrap_or_default();
            same.retain(|at| {
                let (ti, i) = order[*at];
                let (t, bt) = (&tails[ti].0, &tails[ti].1[i]);
                let same = row.is(bt);
                if !same {
                    note_other_content(report, row.origin, t.epoch, bt.first);
                }
                same
            });
            row.held_as = same.iter().rev().find_map(|at| {
                let (ti, i) = order[*at];
                let (t, bt) = (&tails[ti].0, &tails[ti].1[i]);
                let last = named_last(&bt.records).map_or(bt.last, |(_, last)| last);
                (bt.last <= t.through).then(|| (ident_of(t, bt), last))
            });
            behind = behind.max(same.first().map_or(0, |at| at + 1));
            rows.push((row, behind, same));
        }
        Ok(OwnRows { rows, crossed })
    }

    /// The order in which the gate journals the tails and this node's own rows (B5).
    ///
    /// The strand takes the root's own rows out of the journal, and the gate
    /// journals them again at its end, with every row of the tails that this
    /// journal lacks. An own append that stayed in place would ship ahead of all of
    /// them, whatever it depends on. So each own append has a place in the order
    /// ([`reship_order`]): where a tail names it, and never before a row that
    /// precedes it in this journal; one that no tail names goes right behind the row
    /// before it. From the first row on that the gate has to journal, they all leave
    /// the journal and are journaled in their places. What lies before that row stays.
    /// So they do from the first own append on that has no rid ([`has_outcome`]): only
    /// its identity (`TailOf`) tells the members that the log has what they hold a copy
    /// of, and a row that stays ships without it.
    ///
    /// The streams in `returned` lose their rows from the index given there on, and
    /// with them whatever rests on those.
    fn reship_plan_tx(
        &self,
        tx: &impl Readable,
        tails: &[(TailArgs, Vec<crate::BackupTx>)],
        strands: bool,
        returned: &BTreeMap<u64, u64>,
        report: &mut ReshipReport,
    ) -> Result<ReshipPlan, MetaError> {
        let order = reship_order(tails);
        let mut plan = ReshipPlan {
            back: returned.clone(),
            ..Default::default()
        };
        let OwnRows { rows, crossed } = match strands {
            true => self.own_rows_tx(tx, tails, &order, report)?,
            false => OwnRows::default(),
        };

        // Where the order starts to change: the first row that the gate journals.
        let mine: HashSet<usize> = rows.iter().flat_map(|(_, _, s)| s).copied().collect();
        let mut start: Option<usize> = None;
        for (at, &(ti, i)) in order.iter().enumerate() {
            let (t, bt) = (&tails[ti].0, &tails[ti].1[i]);
            if bt.records.is_empty() {
                continue;
            }
            let key = (t.epoch, bt.first);
            if self.tail_row_in_log(tx, t.epoch, bt)? {
                plan.in_log.insert((ti, i));
                continue;
            }
            if drop_says_tx(tx, self, t.epoch, (bt.first, bt.last), None, &bt.records)?
                != DropSays::Nothing
            {
                continue;
            }
            if bt.last <= t.through {
                if start.is_none() && !mine.contains(&at) && !bt.records.iter().any(is_drop) {
                    start = Some(at + 1);
                }
                continue;
            }
            match self.own_journal_row_tx(tx, t.epoch, bt)? {
                Some(j) if j.gen == 0 && j.class.gated() => plan.gated_past.insert(key),
                Some(j) if j.gen == 0 => plan.ungated_past.insert(key),
                _ => false,
            };
        }

        // What stays where it is: the log has it, or a drop retired it.
        let mut stays: Vec<bool> = Vec::new();
        for (row, ..) in &rows {
            stays.push(
                self.row_in_log_tx(tx, row.epoch, (row.first, row.last))?
                    || self.row_in_log_tx(tx, row.ident.0, (row.ident.1, row.ident_last))?
                    || drop_says_tx(
                        tx,
                        self,
                        row.epoch,
                        (row.first, row.last),
                        None,
                        &row.records,
                    )? != DropSays::Nothing,
            );
        }

        let nameless = rows.iter().zip(&stays).find_map(|((row, at, _), stays)| {
            (!stays && !order.is_empty() && !crate::store::member::has_outcome(&row.records))
                .then_some(*at)
        });
        let leave_from = start.into_iter().chain(nameless).min();

        let mut behind: HashMap<usize, Vec<usize>> = HashMap::new();
        for ((row, at, same), stays) in rows.into_iter().zip(stays) {
            let (gen, idx) = row.origin;
            let gone = |gen: u64, idx: u64| plan.back.get(&gen).is_some_and(|from| idx >= *from);
            let returns = !stays
                && (gone(gen, idx) || row.deps.streams.iter().any(|(gen, idx)| gone(gen, idx)));
            if returns && (row.confirmed || !row.captured) {
                return Err(row.diverged(format!(
                    "it rests on a change that does not apply any more: {:?}",
                    row.records
                )));
            }
            if returns {
                let from = plan.back.entry(gen).or_insert(idx);
                *from = (*from).min(idx);
            }
            let leaves = !stays && leave_from.is_some_and(|s| at >= s);
            if leaves && !returns && !row.captured {
                note_left_ahead(report, row.epoch, row.first);
            }
            let moves = leaves && !returns && row.captured;
            for at in same {
                plan.is_own.insert(order[at], moves || returns);
            }
            if returns {
                plan.returned.insert((row.epoch, row.first));
            } else if moves {
                behind.entry(at).or_default().push(plan.moved.len());
                plan.moved.push(row);
            }
        }
        // (The own stream's rows go behind all, also behind a row that followed them.)
        for (first, at) in crossed {
            if start.is_some_and(|s| at >= s) {
                note_left_ahead(report, self.holder_epoch(), first);
            }
        }
        let mut own_at = |at: usize| {
            let own = behind.remove(&at).unwrap_or_default();
            own.into_iter().map(ReshipStep::Own)
        };
        plan.steps.extend(own_at(0));
        for (at, (ti, i)) in order.into_iter().enumerate() {
            plan.steps.push(ReshipStep::Tail(ti, i));
            plan.steps.extend(own_at(at + 1));
        }
        Ok(plan)
    }

    /// Journals an own append again that the strand took out: from this node's own
    /// copy, with the kind of class it had (`Singleton`, S1: the root's group never
    /// committed it, and a `Group` row in a later member copy would be replayed by rid
    /// on an abandon), in the version in force in the journal it goes back into: the
    /// lease's (`reappend_version`) for a row on the root's group, else the
    /// generation's, as at its first append. `None`: the log has its outcome.
    ///
    /// It keeps its identity, by which other copies of it are known, unless the claim's
    /// `marker` or the log declares that one never committed, and neither carries the row by
    /// its place in a later epoch. Then it takes the one that a carried copy has, if any,
    /// and is else a row of this tenure like any other.
    ///
    /// (Copies may know one row by both: an earlier claim carried its place, and it then stayed
    /// here over a claim without a tail, whose group got it under that epoch. It ships under the
    /// first name. A copy under the other goes by the row's outcome, and stays if it has none,
    /// a release: kept too long, and that node's `leave` waits.)
    fn journal_own_append_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        row: &OwnAppend,
        marker: &[LogRecord],
        reappend_version: u64,
        report: &mut ReshipReport,
    ) -> Result<Option<local::JournaledTx>, MetaError> {
        // Journaled twice or never, it would break the stream.
        if let Some(j) = local::get_journal_tx_head(&*tx, self, row.first)? {
            if j.epoch == row.epoch {
                return Err(row.diverged("the strand left the row in the journal".into()));
            }
        }
        let completes = row.records.iter().find_map(|r| match r {
            LogRecord::Completed { rid } => Some(*rid),
            _ => None,
        });
        let outcome = completes.or(row.records.iter().find_map(|r| match r {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        }));
        if let Some(rid) = outcome {
            // (A second refusal of a rid is journaled for its place in the stream, as
            // [`Self::apply_delegate_tx`] does it.)
            let has = crate::store::inbox::completed_outcome_tx(&*tx, self, rid)?;
            let again = completes.is_none()
                && matches!(
                    has,
                    Some(crate::store::inbox::CompletedOutcome::Refused { .. })
                );
            if has.is_some() && !again {
                report.tail_dedup += 1;
                local::bump_log_idx_tx(tx, self, row.origin.0, row.origin.1)?;
                return Ok(None);
            }
        }
        let mut records = Vec::with_capacity(row.records.len() + 1);
        let place = (row.epoch, row.first);
        let names = std::iter::once((row.ident, row.ident_last)).chain(row.held_as);
        for (ident, last) in names {
            if !crate::store::member::ident_ended_tx(&*tx, self, ident, place, marker)? {
                let (epoch, jseq) = ident;
                records.push(LogRecord::TailOf { epoch, jseq, last });
                break;
            }
        }
        let named = |r: &&LogRecord| !matches!(r, LogRecord::TailOf { .. });
        records.extend(row.records.iter().filter(named).cloned());
        let class = match row.class {
            RowCommit::Group {
                on: GroupOn::Root, ..
            } => RowCommit::group(reappend_version, GroupOn::Root),
            class => class,
        };
        let _class = crate::store::journal::PendingClass::set_stream_version(class);
        let one = self
            .journal_tail_tx(tx, &records, completes, row.origin, row.deps)
            .map_err(|e| match e {
                MetaError::TailDiverged { why, .. } => row.diverged(why),
                other => other,
            })?;
        report.own_moved += 1;
        Ok(Some(one))
    }

    /// Whether the log carries the row `bt` of the tail of `epoch`: by the identity
    /// it had, or by its place in that epoch's journal, under which a row that was
    /// journaled again shipped.
    ///
    /// A row with an outcome that shipped again in a third epoch is in the log when
    /// that carried its identity with its very records ([`Self::reship_in_log_tx`]).
    /// The outcome of its rid is not asked: it is trimmed some time after the requester
    /// is done with it, and the row would take effect a second time, over what came
    /// after it. One without an outcome, a grant or a release, is in the log when that
    /// named its identity or, of a delegate's stream, reached its index: carried twice,
    /// it would undo what came between.
    pub(super) fn tail_row_in_log(
        &self,
        tx: &impl Readable,
        epoch: u64,
        bt: &crate::BackupTx,
    ) -> Result<bool, MetaError> {
        let own = crate::store::member::tail_identity(&bt.records);
        if self.row_in_log_tx(tx, epoch, (bt.first, bt.last))? {
            return Ok(true);
        }
        if let (Some((_, first)), Some((epoch, last))) = (own, named_last(&bt.records)) {
            if self.row_in_log_tx(tx, epoch, (first, last))? {
                return Ok(true);
            }
        }
        let ident = own.unwrap_or((epoch, bt.first));
        if crate::store::member::has_outcome(&bt.records) {
            let says = drop_says_tx(tx, self, epoch, (bt.first, bt.last), None, &bt.records)?;
            return Ok(says != DropSays::Dropped && self.reship_in_log_tx(tx, ident, &bt.records)?);
        }
        if crate::store::member::log_named_tx(tx, self, ident)? {
            return Ok(true);
        }
        let (gen, idx) = bt.origin;
        // (A drop's fill also counts in the index.)
        if gen == 0 || local::is_stream_fill_tx(tx, self, gen, idx)? {
            return Ok(false);
        }
        // (The index counts what this journal appended, too.)
        let here = local::journal_origins_at(tx, self, gen, idx)?;
        let reached = kv_get_tx(tx, &self.local, &local::deleg_log_idx_key(gen))?
            .and_then(|v| v.parse::<u64>().ok());
        Ok(here.is_empty() && reached.is_some_and(|reached| idx <= reached))
    }

    /// The journal row at `bt.first` when it is this node's own copy of `bt`
    /// (the same epoch, last seq and records).
    fn own_journal_row_tx(
        &self,
        tx: &impl Readable,
        epoch: u64,
        bt: &crate::BackupTx,
    ) -> Result<Option<local::JournalTxHead>, MetaError> {
        let Some(j) = local::get_journal_tx_head(tx, self, bt.first)? else {
            return Ok(None);
        };
        if j.epoch != epoch || j.last != bt.last {
            return Ok(None);
        }
        let own: Vec<LogRecord> = local::journal_records(tx, self, bt.first, bt.last)?
            .into_iter()
            .map(|(_, rec)| rec)
            .collect();
        Ok((own == bt.records).then_some(j))
    }

    /// W6: the class of a transaction `bt` of tail `t` past `t.through` that
    /// the gate does not re-ship (behaviour unchanged: it counts, never
    /// writes). In this order: the log carries it (by identity, by position,
    /// by a `DropHeld` that retired it, or as a re-ship whose outcome is
    /// here); it carries a `DropHeld` the log lacks; it is this node's own
    /// append of a delegate's row, which stays in the journal; its rid has an
    /// outcome of its own kind here (counted apart from the log-carried);
    /// else it is live and goes to the core with whether the store's
    /// contiguous hold `hold` reaches it. The log test comes before the hold
    /// test: a kept merge leaves out a copy above its tip that the log
    /// carries, and that copy can lie at or below the hold.
    #[allow(clippy::too_many_arguments)] // the one row's context, read once per tail
    fn classify_beyond_gap_tx(
        &self,
        tx: &impl Readable,
        t: &TailArgs,
        (bt, in_log): (&crate::BackupTx, bool),
        hold: u64,
        replayable: bool,
        queued_now: &HashSet<Rid>,
        report: &mut ReshipReport,
    ) -> Result<(), MetaError> {
        // (Another change under a dropped number is kept aside when the tail goes.)
        let says = drop_says_tx(tx, self, t.epoch, (bt.first, bt.last), None, &bt.records)?;
        if in_log || says != DropSays::Nothing {
            report.tail_beyond_gap_in_log += 1;
            return Ok(());
        }
        let completed = bt.records.iter().find_map(|r| match r {
            LogRecord::Completed { rid } => Some(*rid),
            _ => None,
        });
        let refused = bt.records.iter().find_map(|r| match r {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        });
        let rid = completed.or(refused);
        // The row is this node's own ungated one, and the strand of this
        // very transaction queued its rid for replay: it re-executes there
        // (plan 30 §M3b), so the tail's copy must not ship. The sim fails the
        // seed unless the log ends up carrying its outcome or the row.
        if replayable && rid.is_some_and(|r| queued_now.contains(&r)) {
            report.beyond_gap_replayed.push(BeyondGapTx {
                epoch: t.epoch,
                first: bt.first,
                last: bt.last,
                rid,
                held: bt.last <= hold,
            });
            return Ok(());
        }
        if bt
            .records
            .iter()
            .any(|r| matches!(r, LogRecord::DropHeld { .. }))
        {
            report.tail_beyond_gap_fenced += 1;
            return Ok(());
        }
        if self
            .own_journal_row_tx(tx, t.epoch, bt)?
            .is_some_and(|j| j.gen != 0 && j.appended)
        {
            report.tail_beyond_gap_own_append += 1;
            return Ok(());
        }
        if let Some(r) = rid {
            if let Some(outcome) = crate::store::inbox::completed_outcome_tx(tx, self, r)? {
                // (The outcome must be the row's own kind: a refusal of the
                // rid is no proof that its executed row is carried.)
                let same_kind = match outcome {
                    crate::store::inbox::CompletedOutcome::Executed { .. } => completed.is_some(),
                    crate::store::inbox::CompletedOutcome::Refused { .. } => completed.is_none(),
                };
                if same_kind {
                    report.tail_beyond_gap_done += 1;
                    return Ok(());
                }
            }
        }
        report.beyond_gap_live.push(BeyondGapTx {
            epoch: t.epoch,
            first: bt.first,
            last: bt.last,
            rid,
            held: bt.last <= hold,
        });
        Ok(())
    }

    /// Whether the log has the row `first..=last` of `epoch`'s own journal: as the session knows it,
    /// or, after a restart, the store ([`super::member::log_has_row_tx`]).
    fn row_in_log_tx(
        &self,
        tx: &impl Readable,
        epoch: u64,
        (first, last): (u64, u64),
    ) -> Result<bool, MetaError> {
        Ok(self.session().row_in_log(epoch, last)
            || super::member::log_has_row_tx(tx, self, epoch, (first, last))?)
    }

    /// Whether the log carried a re-ship of identity `ident` whose
    /// transaction is `records` (less a `TailOf` of their own), through its
    /// outcome and the inbox acknowledgements behind it
    /// (`member::log_carries_reship_tx`, kept per re-shipped identity when
    /// the segment applied), never an epoch's re-ship mark.
    fn reship_in_log_tx(
        &self,
        tx: &impl Readable,
        ident: (u64, u64),
        records: &[LogRecord],
    ) -> Result<bool, MetaError> {
        let body = match records.first() {
            Some(LogRecord::TailOf { .. }) => &records[1..],
            _ => records,
        };
        super::member::log_carries_reship_tx(tx, self, ident, body)
    }

    /// [`Self::reship_at_takeover`] for the tails of several epochs, ascending
    /// (ADR-51: a claim that took the rows a hold journaled under the
    /// tenure's epoch and under the one a handover moved it to): the strand
    /// runs once and the tails are re-journaled in the one transaction, in the
    /// order of [`reship_order`]. A transaction that two tails carry (a later
    /// epoch's may have the re-ship of an earlier one's rows) is journaled once.
    ///
    /// An own append of a delegate's row that no longer applies in its place (what it
    /// stood on was confirmed nowhere and is gone) keeps the gate shut only if a
    /// group confirmed it. Else it goes back to its stream, with what follows it
    /// there: the strand keeps it as the stream's copy and lowers the stream's log
    /// index, so its delegate sends it again.
    pub fn reship_epochs_at_takeover(
        &self,
        strand: Option<StrandArgs<'_>>,
        tails: &[TailArgs],
    ) -> Result<ReshipReport, MetaError> {
        let mut returned: BTreeMap<u64, u64> = BTreeMap::new();
        loop {
            let mut stuck = None;
            match self.reship_epochs_once(strand, tails, &returned, &mut stuck) {
                Err(error @ MetaError::TailDiverged { .. }) => {
                    let Some((gen, idx)) = stuck else {
                        return Err(error);
                    };
                    tracing::warn!(
                        gen = %crate::delegation::GenLabel::of(gen),
                        idx,
                        %error,
                        "a delegate's change that no backup confirmed does not apply any more after the takeover; its delegate has to send it again"
                    );
                    let from = returned.entry(gen).or_insert(idx);
                    *from = (*from).min(idx);
                }
                done => return done,
            }
        }
    }

    /// Whether the tenure `epoch` has carried `tails` over already: they are carried
    /// over once (ADR-138). What it carried may have shipped since, or stand in the
    /// journal behind new rows, so a second time could not keep the order. Other tails
    /// than those it carried: an error, and nothing changes.
    fn carried_before_tx(
        &self,
        tx: &impl Readable,
        epoch: u64,
        tails: &[TailArgs],
    ) -> Result<bool, MetaError> {
        let noted = kv_get_tx(tx, &self.local, KV_TAILS_CARRIED)?;
        let Some(before) = noted
            .as_deref()
            .and_then(|n| n.strip_prefix(&format!("{epoch}:")))
        else {
            return Ok(false);
        };
        let now = tails_text(tails);
        if let Some(t) = tails.first().filter(|_| before != now) {
            return Err(MetaError::TailDiverged {
                prev: t.epoch,
                first: 0,
                last: t.through,
                why: format!(
                    "the tenure of epoch {epoch} carried the tails {before} over, not {now}"
                ),
            });
        }
        tracing::warn!(
            epoch,
            tails = now,
            "this tenure read a tail again that it had carried over already; left out"
        );
        Ok(true)
    }

    /// One attempt of [`Self::reship_epochs_at_takeover`], one transaction. An own
    /// append that does not apply and that no group confirmed is named in `stuck`.
    fn reship_epochs_once(
        &self,
        strand: Option<StrandArgs<'_>>,
        tails: &[TailArgs],
        returned: &BTreeMap<u64, u64>,
        stuck: &mut Option<(u64, u64)>,
    ) -> Result<ReshipReport, MetaError> {
        // (Asked before every publish: no writer is waited for when no marker is
        // kept.)
        if strand.is_none() && tails.is_empty() && !keeps_own_marker(&self.db.read_tx(), self)? {
            return Ok(ReshipReport::default());
        }
        let mut tail_txs: Vec<(TailArgs, Vec<crate::BackupTx>)> = Vec::new();
        for t in tails {
            tail_txs.push((*t, self.backup_tail(t.epoch)?));
        }
        let txs: Vec<&crate::BackupTx> = tail_txs.iter().flat_map(|(_, v)| v.iter()).collect();
        // Plan 30 §M12: a grant or a recall changes who may execute what;
        // the fast path checks that under the shared side. Taken before the
        // write transaction (the fast path's order: gate, then database).
        // (Also with a tail and own rows, which may move or go back behind it: a
        // delegate's row may carry a release record.)
        let reappends_own = !tails.is_empty() && strand.is_some_and(|a| !a.own_gens.is_empty());
        let gate = ((strand.is_some() && !tails.is_empty())
            || txs.iter().flat_map(|t| t.records.iter()).any(|r| {
                matches!(
                    r,
                    LogRecord::DelegateNode { .. }
                        | LogRecord::SubtreeReleased { .. }
                        | LogRecord::StreamReleased { .. }
                        | LogRecord::ReleaseCut { .. }
                        | LogRecord::DelegateNodeEnded { .. }
                )
            }))
        .then(|| self.hold_deleg_gate());
        let marks = self.mark_writes();
        let mut tx = self.db.write_tx();
        let held_since_ms = self.wait_clock_ms();
        let tenure = strand.map_or_else(|| self.holder_epoch(), |args| args.epoch);
        if !tails.is_empty() && tenure != 0 && self.carried_before_tx(&tx, tenure, tails)? {
            // (Judged: the journal may have some of them still, and an entry
            // goes once the log has its change.)
            crate::store::backup::backup_clear_tx(&mut tx, self, &Default::default())?;
            tx.commit()?;
            *lock(&self.backup_tail_floor) = None;
            *lock(&self.backup_tail_top) = None;
            self.forget_tail_marks();
            drop(marks);
            return Ok(ReshipReport {
                carried_before: true,
                ..Default::default()
            });
        }
        let staged = UsageTracker::staging();
        let mut report = ReshipReport::default();
        let mut part = StrandPart::default();
        // B5 (`long-delegated-late-answers` seed 876): a node that sealed its
        // own epoch for a claimant and then won the lease itself reads its own
        // tail back, once or several times. Computed before `tail_idents`: the
        // moved rows are re-applied by this gate, so they name a copy too. (Only
        // with a strand: it is what takes the rows out.)
        let plan = self.reship_plan_tx(&tx, &tail_txs, strand.is_some(), returned, &mut report)?;
        let taken = plan.taken();
        debug_assert!(
            gate.is_some() || (plan.moved.is_empty() && plan.returned.is_empty()),
            "an own row moves or goes back without the delegation gate held"
        );
        // Only the transactions this takeover re-applies name a copy:
        // a hole names nothing, and one past the sealed prefix
        // (`bt.last > through`) is counted `tail_beyond_gap` and never
        // re-applied, unless it is an own append that moves.
        let mut tail_idents: HashSet<(u64, u64)> = HashSet::new();
        for (ti, (t, txs)) in tail_txs.iter().enumerate() {
            for (i, bt) in txs.iter().enumerate() {
                let moves = plan.is_own.get(&(ti, i)) == Some(&true);
                let goes_back = moves
                    && bt.origin.0 != 0
                    && plan
                        .back
                        .get(&bt.origin.0)
                        .is_some_and(|f| bt.origin.1 >= *f);
                if !bt.records.is_empty() && !goes_back && (bt.last <= t.through || moves) {
                    tail_idents.insert(
                        crate::store::member::tail_identity(&bt.records)
                            .unwrap_or((t.epoch, bt.first)),
                    );
                }
            }
        }
        // Plan 43 C3 item 3: this node's own rows as the delegate of its
        // generations, as the journal holds them now (the strand takes them
        // out), to be put back after the tail in this same transaction.
        let own_rows = match strand {
            Some(args) if reappends_own => self.own_delegate_rows_tx(&tx, args.own_gens)?,
            _ => Vec::new(),
        };
        // Streams with a hole (a rebuild took the next row for the log).
        let holed_gens = match strand {
            Some(args) => self.holed_own_gens_tx(&tx, args.own_gens)?,
            None => Vec::new(),
        };
        // W6: the replays the strand queues, found by the queue before and
        // after it (only with an own ungated row past `through` to judge).
        let queued_before: HashSet<Rid> = if plan.ungated_past.is_empty() {
            HashSet::new()
        } else {
            read_pending_replays(&tx, self)?
                .into_iter()
                .map(|o| o.rid)
                .collect()
        };
        if let Some(args) = strand {
            part =
                self.strand_part_tx(&mut tx, &staged, args, &tail_idents, &taken, &plan.returned)?;
        } else {
            // (A claim after a release: an earlier one's gate may not have run.)
            let own_markers = self.apply_own_markers_tx(&mut tx, &staged, u64::MAX)?;
            part.work = own_markers.any;
            part.stranded = own_markers.part.done.stranded;
            part.member = own_markers.part.done.member;
            part.orphan_cuts = own_markers.part.orphan_cuts;
        }
        report.stranded = part.stranded;
        let queued_now: HashSet<Rid> = if plan.ungated_past.is_empty() {
            HashSet::new()
        } else {
            read_pending_replays(&tx, self)?
                .into_iter()
                .map(|o| o.rid)
                .filter(|r| !queued_before.contains(r))
                .collect()
        };
        let marker = strand.map_or(&[][..], |args| args.marker);
        let reappend_version = strand.map_or(0, |args| args.reappend_version);
        if !tails.is_empty() && !super::facts::whole_tx(&tx, self)? {
            tracing::warn!(
                "this node does not know all that the log said before it was loaded: a row of the \
                 tail that the log has already may not be recognised (see `status`)"
            );
        }
        let mut journaled: Vec<((u64, u64), local::JournaledTx)> = Vec::new();
        let mut applied: Vec<&[LogRecord]> = Vec::new();
        let mut seen: HashSet<(u64, u64)> = HashSet::new();
        let mut in_stream: HashMap<(u64, u64), &[LogRecord]> = HashMap::new();
        // The tails' rows that `in_stream` and `seen` were filled from, to tell
        // whether a second copy of one is carried on as well.
        let mut stream_at: HashMap<(u64, u64), (u64, u64)> = HashMap::new();
        let mut rebuilt: HashMap<(u64, u64), Rebuilt> = HashMap::new();
        // The rows of the tails this gate carries on itself, by (epoch, first
        // seq): the others are judged as the tails go.
        let mut carried_on: HashSet<(u64, u64)> = HashSet::new();
        let hold_of = |(_, txs): &(TailArgs, Vec<crate::BackupTx>)| {
            super::backup::contiguous_hold(txs.iter().map(|x| (x.first, x.last)))
        };
        let holds: Vec<_> = tail_txs.iter().map(hold_of).collect();
        let mut moved: Vec<Vec<crate::BackupTx>> = vec![Vec::new(); tail_txs.len()];
        report.own_returned = plan.returned.len();
        for step in &plan.steps {
            let (ti, i) = match *step {
                ReshipStep::Tail(ti, i) => (ti, i),
                ReshipStep::Own(at) => {
                    let row = &plan.moved[at];
                    // (The strand took the row out: it must end in the journal again.)
                    if !seen.insert(row.ident) {
                        return Err(row.diverged("another row has its identity".into()));
                    }
                    in_stream.insert(row.origin, &row.records);
                    match self.journal_own_append_tx(
                        &mut tx,
                        row,
                        marker,
                        reappend_version,
                        &mut report,
                    ) {
                        Ok(Some(one)) => {
                            journaled.push((row.origin, one));
                            applied.push(&row.records);
                        }
                        Ok(None) => {}
                        Err(error) => {
                            if !row.confirmed {
                                *stuck = Some(row.origin);
                            }
                            return Err(error);
                        }
                    }
                    continue;
                }
            };
            let (t, txs) = &tail_txs[ti];
            let bt = &txs[i];
            let _class = t.class.map(crate::store::journal::PendingClass::set);
            if bt.last > t.through {
                report.beyond_gap_spans.push((t.epoch, bt.first, bt.last));
            }
            if bt.records.is_empty() {
                // A hole: rows the holder had shipped (or rolled back)
                // before it streamed past them; nothing to re-apply.
                continue;
            }
            let in_log = plan.in_log.contains(&(ti, i));
            // (An own append that leaves its place has a step of its own.)
            let is_own = plan.is_own.get(&(ti, i)).copied();
            if is_own == Some(true) {
                // (This node's journal or stream has it.)
                carried_on.insert((t.epoch, bt.first));
                continue;
            }
            if bt.last > t.through {
                if plan.gated_past.contains(&(t.epoch, bt.first))
                    && !self.row_in_log_tx(&tx, t.epoch, (bt.first, bt.last))?
                {
                    // Not reached by any sweep (S1 spec 2): `through` is
                    // the sealed copy's tip for a self-sealed claim. The
                    // row was answered to its client and is lost here.
                    // Behaviour is unchanged; the cause belongs where
                    // `through` is computed.
                    report.tail_own_gated_beyond_gap += 1;
                    tracing::error!(
                        epoch = t.epoch,
                        first = bt.first,
                        last = bt.last,
                        through = t.through,
                        "an own committed row of a self-reclaimed tail lies past the sealed hold: it would not be re-shipped"
                    );
                    debug_assert!(
                        false,
                        "an own committed row of a self-reclaimed tail lies past the sealed hold"
                    );
                }
                report.tail_beyond_gap += 1;
                let replayable = plan.ungated_past.contains(&(t.epoch, bt.first));
                let stays = (
                    report.tail_beyond_gap_own_append,
                    report.beyond_gap_replayed.len(),
                );
                self.classify_beyond_gap_tx(
                    &tx,
                    t,
                    (bt, in_log),
                    holds[ti],
                    replayable,
                    &queued_now,
                    &mut report,
                )?;
                // (One that stays in the journal or is queued to run again is
                // carried on. Whatever else it was classed as, only the log's
                // content says the change is in: `aside` asks when the tail
                // goes.)
                if (
                    report.tail_beyond_gap_own_append,
                    report.beyond_gap_replayed.len(),
                ) != stays
                {
                    carried_on.insert((t.epoch, bt.first));
                }
                continue;
            }
            // ADR-51: an identity an earlier epoch's tail re-journaled
            // already is not journaled twice.
            let ident =
                crate::store::member::tail_identity(&bt.records).unwrap_or((t.epoch, bt.first));
            let body = match bt.records.first() {
                Some(LogRecord::TailOf { .. }) => &bt.records[1..],
                _ => &bt.records[..],
            };
            if !seen.insert(ident) {
                report.tail_dedup += 1;
                if rebuilt
                    .get(&ident)
                    .is_some_and(|(at, b)| b == body && carried_on.contains(at))
                {
                    carried_on.insert((t.epoch, bt.first));
                }
                continue;
            }
            rebuilt.insert(ident, ((t.epoch, bt.first), body.to_vec()));
            // The log carries the transaction itself: a copy that outlived its
            // epoch, of a row shipped ahead of one the tenure held.
            if in_log {
                report.tail_in_log += 1;
                continue;
            }
            // ADR-59 part B (D2): a transaction a `DropHeld` of the log
            // retired is never re-shipped (a member's copy that missed
            // the record is how it reaches this gate). One that carries
            // a `DropHeld` the log lacks (checked above) is its
            // deposed dropper's undecided drop: it never happened, and
            // the identities it names are not retired. (The check is by
            // class, not by owner: a node's own unshipped record read back
            // from its own sealed tail is fenced here too, harmlessly, for
            // its journal row stays and ships by the ordinary path.)
            let says = drop_says_tx(&tx, self, t.epoch, (bt.first, bt.last), None, &bt.records)?;
            if says != DropSays::Nothing {
                let row = crate::MemberTx::from_backup(bt.clone());
                row_goes_tx(&mut tx, self, t.epoch, &row, says)?;
                tracing::info!(
                    epoch = t.epoch,
                    first = bt.first,
                    ident = ?ident,
                    "a row of the sealed tail was rolled back by a drop-held in the log; not re-shipped"
                );
                carried_on.insert((t.epoch, bt.first));
                report.tail_retired += 1;
                continue;
            }
            if is_own == Some(false) {
                tracing::info!(
                    epoch = t.epoch,
                    first = bt.first,
                    origin = ?bt.origin,
                    "a row of the sealed tail is this node's own append of it; left in place"
                );
                carried_on.insert((t.epoch, bt.first));
                report.tail_same_row += 1;
                continue;
            }
            if bt.records.iter().any(is_drop) {
                tracing::warn!(
                    epoch = t.epoch,
                    first = bt.first,
                    "a drop-held of the sealed tail is not in the log: its dropper lost the lease \
                     before deciding; the drop never happened"
                );
                carried_on.insert((t.epoch, bt.first));
                report.tail_drop_fenced += 1;
                continue;
            }
            // A delegate's row has an identity in each tenure that appended it. Its
            // rid tells a second copy, but a release has none.
            if bt.origin.0 != 0 && is_own.is_none() {
                match in_stream.get(&bt.origin) {
                    Some(first) if same_row(first, &bt.records) => {
                        // (Without a tail's row first, the journal has it.)
                        if stream_at
                            .get(&bt.origin)
                            .is_none_or(|at| carried_on.contains(at))
                        {
                            carried_on.insert((t.epoch, bt.first));
                        }
                        report.tail_dedup += 1;
                        continue;
                    }
                    Some(_) => note_other_content(&mut report, bt.origin, t.epoch, bt.first),
                    None => {
                        in_stream.insert(bt.origin, &bt.records);
                        stream_at.insert(bt.origin, (t.epoch, bt.first));
                    }
                }
            }
            let rid = bt.records.iter().find_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            });
            let refused = bt.records.iter().find_map(|r| match r {
                LogRecord::Refused { rid, .. } => Some(*rid),
                _ => None,
            });
            // Any outcome of the rid here is done (ADR-59 part B, MUST-B2):
            // a `Refused` one is the drop's, and a row journaled before it
            // must not land as `Completed` after its own refusal.
            let existing = match rid.or(refused) {
                Some(rid) => crate::store::inbox::completed_outcome_tx(&tx, self, rid)?,
                None => None,
            };
            let done = existing.is_some();
            // The outcome may stem from a row of this node's journal, still
            // unshipped, that has the tail's row's epoch and journal seq, so
            // the same identity.
            if done {
                if let Some(r) = rid.or(refused) {
                    if let Some((first, epoch, last)) =
                        crate::store::inbox::outcome_row_tx(&tx, self, r)?
                    {
                        if (first, epoch) == (bt.first, t.epoch) {
                            // The same (epoch, journal seq) names one row
                            // written once; compare the records anyway, so
                            // a tail that merely shares the name with
                            // different content diverges instead of being
                            // taken for the node's own row.
                            let own: Vec<LogRecord> =
                                crate::store::local::journal_records(&tx, self, first, last)?
                                    .into_iter()
                                    .map(|(_, rec)| rec)
                                    .collect();
                            if own != bt.records {
                                return Err(MetaError::TailDiverged {
                                    prev: t.epoch,
                                    first: bt.first,
                                    last: bt.last,
                                    why: format!(
                                        "the tail's row {first} of epoch {epoch} is not the \
                                     journal's own row of that name"
                                    ),
                                });
                            }
                            tracing::info!(
                                epoch = t.epoch,
                                first = bt.first,
                                rid = ?r,
                                "a row of the sealed tail is this node's own journal row; left in place"
                            );
                            carried_on.insert((t.epoch, bt.first));
                            report.tail_same_row += 1;
                            continue;
                        }
                    }
                }
            }
            if done {
                tracing::warn!(
                    epoch = t.epoch,
                    first = bt.first,
                    last = bt.last,
                    origin = ?bt.origin,
                    rid = ?rid.or(refused),
                    "a row of the sealed tail already has an outcome here; not re-shipped"
                );
                report.tail_done += 1;
                if let Some(crate::store::inbox::CompletedOutcome::Refused { code }) = existing {
                    report.tail_done_refused += 1;
                    if rid.is_some() && code == ABANDONED_CODE {
                        tracing::error!(
                            epoch = t.epoch,
                            first = bt.first,
                            rid = ?rid,
                            "a row of the sealed tail executed, and its rid was refused \
                             Abandoned here: a settle was answered ahead of the tail"
                        );
                        report.tail_abandoned_over_executed += 1;
                    }
                }
                continue;
            }
            // The log has the name with other records: a holder that lost the end of its journal
            // gives a number out again. If the outcome of this row was never here, it is the other
            // one of the two. If it may have been trimmed, nothing tells which.
            if let Some(rid) = rid.or(refused) {
                // (An answer still in memory: this node ran it, so it isn't trimmed, but done.)
                if crate::store::member::log_named_tx(&tx, self, ident)?
                    && (self.recent_outcome(rid).is_some() || self.outcome_trimmed_tx(&tx, rid)?)
                {
                    return Err(MetaError::TailRowUnproven {
                        prev: t.epoch,
                        first: bt.first,
                        last: bt.last,
                    });
                }
            }
            // Plan 43 C1-4 (D10): the transaction's identity travels with
            // it, as its first record: the journal that first held it.
            // One that carries one already keeps it (re-shipped twice,
            // A to B to C, it is A's still); a root's append of a
            // delegate's row too (the delegation's identity is its
            // origin, the `TailOf` the tenure's).
            let records: std::borrow::Cow<'_, [LogRecord]> =
                if crate::store::member::tail_identity(&bt.records).is_none() {
                    let mut r = Vec::with_capacity(bt.records.len() + 1);
                    r.push(LogRecord::TailOf {
                        epoch: t.epoch,
                        jseq: bt.first,
                        last: bt.last,
                    });
                    r.extend(bt.records.iter().cloned());
                    std::borrow::Cow::Owned(r)
                } else {
                    std::borrow::Cow::Borrowed(&bt.records)
                };
            let one = self
                .journal_tail_tx(&mut tx, &records, rid, bt.origin, Default::default())
                .map_err(|e| match e {
                    MetaError::TailDiverged { why, .. } => MetaError::TailDiverged {
                        prev: t.epoch,
                        first: bt.first,
                        last: bt.last,
                        why,
                    },
                    other => other,
                })?;
            carried_on.insert((t.epoch, bt.first));
            journaled.push((bt.origin, one));
            applied.push(&bt.records);
            // This node's journal holds the row now; the group's copy
            // stays as a member copy until the log carries it.
            if bt.origin == (0, 0) {
                moved[ti].push(bt.clone());
            }
        }
        for ((t, txs), moved) in tail_txs.iter().zip(moved) {
            // Plan 43 C1-4 (S4): the successor keeps the committed rows it
            // re-ships as a member copy of the epoch they were committed in,
            // so that a claimant of its lease that fetches the inherited
            // tail finds them here whatever happens to its journal, until
            // the log carries their identities.
            //
            // The copy stays contiguous below its top row: every transaction
            // of the sealed prefix it does not keep with records (a hole, a
            // delegate's row, one the log carries or a drop-held retired, a
            // dedup) is kept as a hole, as the tail held it. A later
            // claimant that fetches this copy (`seal_tail_hold` case 3)
            // counts its contiguous hold (`backup_acked`) to the top, not to
            // the first such transaction: otherwise its gate would drop the
            // committed rows past it as never committed.
            report.tail_moved += moved.len();
            if let Some(top) = moved.iter().map(|m| m.last).max() {
                let kept: HashSet<u64> = moved.iter().map(|m| m.first).collect();
                let mut rows = moved;
                rows.extend(
                    txs.iter()
                        .filter(|bt| {
                            bt.first < top && bt.last <= t.through && !kept.contains(&bt.first)
                        })
                        .map(|bt| crate::BackupTx {
                            first: bt.first,
                            last: bt.last,
                            records: Vec::new(),
                            // (Its origin stays, as a covered row's hole
                            // keeps it.)
                            origin: bt.origin,
                        }),
                );
                rows.sort_unstable_by_key(|r| r.first);
                crate::store::member::put_rows_tx(&mut tx, self, t.epoch, t.config_version, &rows)?;
            }
        }
        if !tails.is_empty() {
            // The rows the tail carried are back in the namespace: the
            // holds the strand above set on them go (ADR-57).
            self.release_reshipped_tx(&mut tx, &tail_idents)?;
            report.tail_applied = journaled.len();
            crate::store::backup::backup_clear_tx(&mut tx, self, &carried_on)?;
            let carried = format!("{tenure}:{}", tails_text(tails));
            kv_set_tx(&mut tx, &self.local, KV_TAILS_CARRIED, &carried);
        }
        // A hole that no row of a tail closed: the lost change runs again by its rid,
        // and so do the rows above it unless they can go back below. The claim must not
        // write a release row: it would get the number of the lost one.
        for (gen, given_out) in &holed_gens {
            let has =
                crate::store::kv_number_tx(&tx, &self.local, &local::deleg_log_idx_key(*gen))?;
            let next = has.unwrap_or(0) + 1;
            if *given_out >= next && !own_rows.iter().any(|row| row.origin == (*gen, next)) {
                local::mark_deleg_claim_replayed_tx(&mut tx, &self.local, *gen);
            }
        }
        // The streams this gate ended hold what the log holds of them from
        // here on (the tail's rows counted): no row past it stays in the
        // journal, so the counter has no hole.
        for gen in &part.ended {
            local::settle_deleg_idx_at_log_tx(&mut tx, &self.local, *gen)?;
        }
        // The claimant never applies its own marker as a segment: the rules
        // every other replica runs on its member copies there (rows past a
        // sealed `through`, the epochs a claim without a tail settles) run
        // here, after the strand and the tail, in the same transaction. A
        // copy this strand just made of a row past `through` goes with its
        // hold; none outlives the gate with nothing to release it.
        let mut member = part.member;
        let mut facts_noted = false;
        let judged = |a: &StrandArgs<'_>| !a.marker.is_empty() || part.first_marker == Some(true);
        if let Some(args) = strand.filter(judged) {
            super::member::look_for_control_rows_again_tx(&tx, self, args.marker, &[])?;
            facts_noted =
                super::member::note_log_tail_tx(&mut tx, self, args.epoch, args.marker, None)?;
            member += super::member::member_rules_tx(
                &mut tx,
                self,
                &super::member::Facts {
                    epoch: args.epoch,
                    through: 0,
                    rows: &[],
                    records: args.marker,
                    first_of_epoch: part.first_marker != Some(false),
                    own: false,
                },
            )?;
        }
        let mut own_journaled: Vec<((u64, u64), local::JournaledTx)> = Vec::new();
        if let (Some(args), false) = (strand, own_rows.is_empty()) {
            self.reappend_own_rows_tx(
                &mut tx,
                args,
                &own_rows,
                &tail_txs,
                &part.orphan_cuts,
                &mut report,
                &mut own_journaled,
            )?;
        }
        if !part.work && tails.is_empty() && member == Default::default() && !facts_noted {
            // Nothing to strand and no tail: nothing to commit.
            return Ok(report);
        }
        self.note_lost_tx(&tx, &part.left_queue, &mut report.stranded)?;
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        #[cfg(any(test, feature = "test-util"))]
        {
            let ms = DELAY_RESHIP_BEFORE_COMMIT_MS.with(|c| c.replace(0));
            if ms > 0 {
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
        }
        #[cfg(any(test, feature = "test-util"))]
        if FAIL_RESHIP_BEFORE_COMMIT.with(|c| c.replace(false)) {
            return Err(MetaError::Io(std::io::Error::other(
                "injected re-ship commit fault (testing only)",
            )));
        }
        tx.commit()?;
        self.lower_deleg_any();
        for ((gen, idx), one) in own_journaled {
            one.staged.drain_into(self.usage_tracker());
            one.moved.drain_into(self.usage_tracker());
            self.note_unshipped(&one.applied);
            // (As `Replica::apply_backup_tx_journaled`: the session's
            // position of the generation follows the row.)
            self.session.note_stream(gen, idx);
        }
        if report.own_reappended > 0 {
            self.flush_held_releases();
            // (Rows queued before the gate under a re-appended rid left the
            // queue in the transaction: a read waiting on their keys may go.)
            self.session.notify();
        }
        if member != Default::default() {
            if let Err(error) = self.refresh_member_copy_flag() {
                tracing::warn!(%error, "the member copy flag could not be refreshed after the gate's marker rules");
            }
        }
        report.hold_ms = u64::try_from(self.wait_clock_ms() - held_since_ms).unwrap_or(0);
        for (gen, cut) in part.orphan_cuts {
            tracing::info!(
                gen = %crate::delegation::GenLabel::of(gen),
                cut,
                "this claim ended a delegation generation whose grant never reached the log"
            );
            self.session.void_stream(gen, cut);
            self.session.note_void_cut(gen, cut);
        }
        // The predecessor's rows are in the namespace only now: a backup has
        // them in its tail alone, and a holder applies no segment of its own
        // tenure that would report them.
        for records in applied {
            self.tell_foreign_applied(records);
        }
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        if !tails.is_empty() {
            *self.backup_tail_floor.lock().unwrap() = None;
            *self.backup_tail_top.lock().unwrap() = None;
            self.forget_tail_marks();
        }
        // (Before the flush to disk: `status` need not wait for that.)
        drop(marks);
        if !tails.is_empty() {
            for ((gen, idx), one) in journaled {
                one.staged.drain_into(self.usage_tracker());
                one.moved.drain_into(self.usage_tracker());
                self.note_unshipped(&one.applied);
                // A root's append of a delegate's row, re-shipped: the
                // session's per-generation position follows (the core's
                // `deps` checks and the delegate's acknowledgement read it).
                if gen != 0 {
                    self.session.note_stream(gen, idx);
                }
            }
            if report.tail_moved > 0 {
                self.note_member_copies(true);
                // The transaction has committed (it reached the OS, as every
                // commit does: a process crash loses nothing); this `fsync`
                // only closes the power-loss window of the member copy. Its
                // failure must not turn the call into an `Err`: `Err` means
                // nothing changed, the caller would retry over a cleared
                // tail and skip its bookkeeping (the strand's rollback
                // accounting, the stats). It is reported in the result and
                // the next sync (any other safety write's) covers the rows.
                if let Err(e) = reship_sync(self) {
                    tracing::warn!(
                        error = %e,
                        "the re-ship committed but the sync that follows it failed; the next sync covers it"
                    );
                    report.sync_failed = true;
                }
            }
        }
        Ok(report)
    }

    /// Plan 43 C3 item 3: this node's own journal transactions of the
    /// delegation generations `gens`, whole and in journal order (which is
    /// each generation's index order), with the dependencies each was
    /// journaled with. Read before the strand takes them out.
    fn own_delegate_rows_tx(
        &self,
        tx: &impl Readable,
        gens: &[u64],
    ) -> Result<Vec<OwnRow>, MetaError> {
        let mut firsts: Vec<u64> = Vec::new();
        for gen in gens.iter().filter(|g| **g != 0) {
            for found in local::journal_origins_from(tx, self, *gen, 0)? {
                firsts.push(found?.1);
            }
        }
        firsts.sort_unstable();
        firsts.dedup();
        let mut out = Vec::with_capacity(firsts.len());
        for first in firsts {
            let Some(row) = local::get_journal_tx(tx, self, first)? else {
                continue;
            };
            if !gens.contains(&row.gen) {
                continue;
            }
            let records: Vec<LogRecord> = local::journal_records(tx, self, first, row.last)?
                .into_iter()
                .map(|(_, rec)| rec)
                .collect();
            if records.is_empty() {
                continue;
            }
            out.push(OwnRow {
                origin: (row.gen, row.idx),
                records,
                deps: row.deps,
            });
        }
        Ok(out)
    }

    /// Those of `gens` that gave out an index the log lacks and whose next row
    /// for the log is not in the journal, each with the last index it gave out.
    fn holed_own_gens_tx(
        &self,
        tx: &SingleWriterWriteTx,
        gens: &[u64],
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        let number = |key: String| -> Result<u64, MetaError> {
            Ok(crate::store::kv_number_tx(tx, &self.local, &key)?.unwrap_or(0))
        };
        let mut holed = Vec::new();
        for gen in gens {
            let next = number(local::deleg_log_idx_key(*gen))? + 1;
            let given_out = number(local::deleg_idx_key(*gen))?;
            if given_out >= next && local::journal_origins_at(tx, self, *gen, next)?.is_empty() {
                holed.push((*gen, given_out));
            }
        }
        Ok(holed)
    }

    /// Plan 43 C3 item 3 (§5.4: a delegate that takes the root over): this
    /// node's own rows as the delegate of a generation, which the strand
    /// above took out ahead of the predecessor's tail, go back into the
    /// journal after it, verbatim and under their stream origin `(gen,
    /// idx)`, in index order: the root's append of its own stream. All in the
    /// re-ship's transaction, so no crash leaves the strand without them (the
    /// restarted gate would find nothing to put back and re-execute them by
    /// rid under a new identity: I2c).
    ///
    /// A row the tail carries already (by origin) or the log carries
    /// (`idx <= log_stream_idx`) is skipped. From the first row that cannot
    /// go back nothing more of any generation does (a row of one generation
    /// may depend on an earlier row of another, ADR-39): one the tail ended,
    /// the table does not list after the tail (ADR-43, orphan grants), that
    /// is not the log's next index, without an outcome rid (a release row
    /// of a claim excepted: it has nothing to replay), past a lost
    /// dependency (`own_lost_from`, or its own `deps`), or that depends on
    /// an own generation's row not yet in the log. Those stay queued for
    /// replay by rid, as the strand queued them. The rids that went back
    /// leave the queue.
    ///
    /// Why they apply as they did (the ownership argument): the root
    /// executes nothing on the keys of a live generation, so no tail row but
    /// the generation's own touches them, unless the tail ends the
    /// generation, after which root rows may. Such a generation's rows are
    /// left to the replay: those above the cut were never committed.
    #[allow(clippy::too_many_arguments)]
    fn reappend_own_rows_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        args: StrandArgs<'_>,
        rows: &[OwnRow],
        tail_txs: &[(TailArgs, Vec<crate::BackupTx>)],
        orphan_cuts: &[(u64, u64)],
        report: &mut ReshipReport,
        journaled: &mut Vec<((u64, u64), local::JournaledTx)>,
    ) -> Result<(), MetaError> {
        let own_gens: BTreeSet<u64> = rows.iter().map(|r| r.origin.0).collect();
        let mut carried: HashSet<(u64, u64)> = HashSet::new();
        let mut ended: BTreeSet<u64> = BTreeSet::new();
        for (t, txs) in tail_txs {
            for bt in txs
                .iter()
                .filter(|bt| !bt.records.is_empty() && bt.last <= t.through)
            {
                if bt.origin.0 != 0 {
                    carried.insert(bt.origin);
                }
                for r in &bt.records {
                    if let LogRecord::DelegateNodeEnded { gen, .. } = r {
                        ended.insert(*gen);
                    }
                }
            }
        }
        let log_idx = |tx: &SingleWriterWriteTx, gen: u64| -> Result<u64, MetaError> {
            Ok(kv_get_tx(tx, &self.local, &local::deleg_log_idx_key(gen))?
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(0))
        };
        // The generation the table does not list once the tail is
        // re-applied has no grant in the log (one the tail or the log ended
        // is in `ended`, or its rows were stranded by the log's recall).
        let listed: BTreeSet<u64> = crate::delegation::read_table_tx(&*tx, self)?
            .gens()
            .collect();
        // (This transaction's orphan cuts are voided in the session after
        // it commits: a dependency past one is lost all the same.)
        let orphan_lost = |deps: &crate::session::Position| {
            deps.streams.iter().any(|(g, i)| {
                orphan_cuts
                    .iter()
                    .any(|(og, cut)| *og == g && i > 0 && i > *cut)
            })
        };
        // Stamped with the configuration in force in this tenure's journal.
        let _class = crate::store::journal::PendingClass::set(RowCommit::group(
            args.reappend_version,
            GroupOn::Root,
        ));
        let mut halted = false;
        let mut appended: HashSet<Rid> = HashSet::new();
        for row in rows {
            let (gen, idx) = row.origin;
            let cursor = log_idx(tx, gen)?;
            tracing::debug!(
                gen = %crate::delegation::GenLabel::of(gen),
                idx,
                cursor,
                carried = carried.contains(&row.origin),
                ended = ended.contains(&gen),
                halted,
                "own delegate row at the gate"
            );
            if carried.contains(&row.origin) || idx <= cursor {
                // The tail or the log carries it already.
                continue;
            }
            // Its outcome's rid: a row without one could not leave the
            // replay queue by it.
            let outcome = row.records.iter().find_map(|r| match r {
                LogRecord::Completed { rid } | LogRecord::Refused { rid, .. } => Some(*rid),
                _ => None,
            });
            // Past a lost dependency the row was never committed (the stream
            // stops there, ADR-39), whether or not a batch found it before
            // (`own_lost_from`, in memory only): judged by the row's own
            // deps too. A dependency on another of this node's generations
            // must be in the log or re-appended already.
            let mut lost = args.own_lost_from.get(&gen).is_some_and(|l| idx >= *l)
                || self.deps_lost_deps(&row.deps)
                || orphan_lost(&row.deps);
            if !lost {
                for (g, i) in row.deps.streams.iter() {
                    if g != gen && own_gens.contains(&g) && i > log_idx(tx, g)? {
                        lost = true;
                        break;
                    }
                }
            }
            // A claim's release row (ADR-60) or a holder's cut row (ADR-64)
            // has no rid and no op: nothing replays it, and it goes back
            // verbatim like the rows below it.
            let release_only = outcome.is_none()
                && !row.records.is_empty()
                && row.records.iter().all(LogRecord::is_release_class);
            if halted
                || ended.contains(&gen)
                || !listed.contains(&gen)
                || idx != cursor + 1
                || (outcome.is_none() && !release_only)
                || lost
            {
                halted = true;
                report.own_halted_gens.insert(gen);
                // (Durable with the rest: a crash right after the commit
                // must not let a claim release the generation behind rows
                // the replay journals by rid.)
                local::mark_deleg_claim_replayed_tx(tx, &self.local, gen);
                continue;
            }
            // (The rid the transaction completes, as the tail passes it; a
            // refusal's row carries its outcome as a record.)
            let completes = row.records.iter().find_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            });
            let one = self
                .journal_adopted_from_tx(tx, &row.records, completes, row.origin)
                .inspect_err(|error| {
                    tracing::warn!(
                        gen = %crate::delegation::GenLabel::of(gen),
                        idx,
                        %error,
                        "re-appending this node's own delegate row failed; the re-ship fails and the gate retries"
                    );
                })?;
            journaled.push((row.origin, one));
            report.own_reappended += 1;
            appended.extend(outcome);
        }
        if !appended.is_empty() {
            // (Queued by the strand above in this transaction; never to
            // run: the log is to carry the row as it stands.)
            drop_queued_of_rids_tx(tx, self, &appended)?;
            tracing::info!(
                rows = appended.len(),
                "re-appended this node's own delegate rows after the predecessor's tail"
            );
        }
        // Plan 46 M1.2 step 6 (c3-spec D7): the generations end here at what
        // the log holds of them, the rows just re-appended counted. A row
        // that did not go back left the journal (replayed by rid as a root
        // row), so no stream index of the generation is past the log's: no
        // hole, and a recall of it is answered from the counter.
        let gens: Vec<u64> = own_gens.into_iter().collect();
        local::end_own_streams_at_log_tx(tx, &self.local, &gens)
    }

    /// Which of the `dropped` rows are lost, now that the tails are in the journal: those
    /// that are not done. The strand counted them all in `archive_dropped`.
    fn note_lost_tx(
        &self,
        r: &impl Readable,
        dropped: &[LeftQueue],
        stranded: &mut Stranded,
    ) -> Result<(), MetaError> {
        for row in dropped {
            stranded.archive_dropped -= 1;
            let outcome = crate::store::inbox::completed_outcome_tx(r, self, row.rid)?;
            if let Some(crate::store::inbox::CompletedOutcome::Executed { .. }) = outcome {
                continue;
            }
            stranded.answered_lost += 1;
            tracing::error!(
                place = ?row.place,
                rid = ?row.rid,
                paths = ?row.paths,
                records = ?row.records,
                "a change that a program may have been told was saved is gone: it had been \
                 taken back once and ran again here, and its upload did not come through \
                 before the lease ended"
            );
        }
        Ok(())
    }

    /// The strand of [`Self::reship_at_takeover`], in the caller's
    /// transaction (everything [`Self::strand_for_takeover`] documents).
    fn strand_part_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        staged: &UsageTracker,
        args: StrandArgs<'_>,
        tail_idents: &HashSet<(u64, u64)>,
        taken: &HashSet<(u64, u64)>,
        returned: &HashSet<(u64, u64)>,
    ) -> Result<StrandPart, MetaError> {
        let StrandArgs {
            epoch,
            own_gens,
            abandoned,
            carried,
            proof,
            ..
        } = args;
        let own_markers = self.apply_own_markers_tx(tx, staged, epoch)?;
        let applied = own_markers.part;
        let mut proof = *proof;
        if own_markers.last_first == Some(false) {
            // (As at every other replica: `apply_segment_tx`.)
            proof.no_tail = None;
        }
        let proof = &proof;
        // (Plan 46 M0.4 MUST-1, below: the table before the strand.)
        let table_before: std::collections::BTreeSet<u64> =
            crate::delegation::read_table_tx(&*tx, self)?
                .gens()
                .collect();
        let listed_before = if proof.is_empty() {
            Default::default()
        } else {
            self.named_generations_tx(&*tx)?
        };
        let own = |entry: &LiveEntry| match entry {
            LiveEntry::Local { gen, .. } if *gen != 0 && own_gens.contains(gen) => Some(*gen),
            _ => None,
        };
        // Plan 43 C1-4: a committed entry of this node's own (a requester's
        // shadow, a subscriber's streamed transaction of the tenure being
        // taken over) is taken out here too: the gate re-applies the
        // predecessor's tail, which carries the row, so the entry would
        // apply it twice. Not queued — unless the operator abandoned the
        // group, whose rows no one re-ships.
        let abandons = |entry: &LiveEntry| {
            abandoned.is_some_and(|a| entry.stranded_by_abandon(a, proof.upto_through, tail_idents))
        };
        let left_queue = RefCell::default();
        let stranded = strand_tx(
            tx,
            self,
            staged,
            |entry| {
                entry.stranded_by_takeover(epoch)
                    || own(entry).is_some()
                    || entry.superseded_by_takeover(epoch, carried, tail_idents)
                    || entry.uncarried_by_takeover(epoch, tail_idents)
                    || abandons(entry)
                    || (entry.local_ident())
                        .is_some_and(|i| taken.contains(&i) || returned.contains(&i))
            },
            true,
            true,
            Some((epoch, &left_queue)),
            // (An append that moves is dropped from the journal, not copied:
            // the gate journals this node's copy of it again.)
            |entry| {
                (entry.superseded_by_takeover(epoch, carried, tail_idents)
                    || entry.local_ident().is_some_and(|i| taken.contains(&i)))
                    && !abandons(entry)
            },
        )?;
        // Plan 46 M0.4 (MUST-1): this node's own delegate rows of a
        // generation the table does not list are taken out whatever the
        // claim carries, not only with a tail (`own_gens`). With no tail,
        // nothing the predecessors' journals held past the log ever ships,
        // and this tenure mints in its own block only: an unlisted
        // generation's rows can never follow a `DelegateNode` in the log. They
        // are rolled back, queued for replay by rid (deduped against the
        // rid's outcome in the log), and the generation ends here at what the
        // log holds of it.
        //
        // Unlisted both before the strand above and after it. Not after it
        // only: the strand takes out a committed streamed entry the log
        // carries (`superseded_by_takeover`), its `DelegateNode` among them,
        // and the log's copy still lists the generation. Not before it
        // only: an outstanding streamed-ahead end of the deposed tenure
        // unlists a generation the log granted, and the strand takes the
        // end out and lists the generation again (the orphan rule judges it
        // after the strand for the same reason); its rows then ship
        // verbatim under the log's grant. So a second pass, in the same
        // transaction; the replay queue is keyed by the entries' own
        // sequence, so the replay order is still the journal's.
        let unlisted_own: Vec<u64> = {
            let listed: std::collections::BTreeSet<u64> =
                crate::delegation::read_table_tx(&*tx, self)?
                    .gens()
                    .chain(table_before.iter().copied())
                    .collect();
            let mut out = Vec::new();
            for g in local::deleg_gens_awaiting_end_tx(&*tx, self, &listed)? {
                if !own_gens.contains(&g) && local::deleg_idx_assigned_tx(&*tx, &self.local, g)? {
                    out.push(g);
                }
            }
            out
        };
        let mut stranded = stranded;
        stranded += applied.done.stranded;
        if !unlisted_own.is_empty() {
            let more = strand_tx(
                tx,
                self,
                staged,
                |entry| matches!(entry, LiveEntry::Local { gen, .. } if *gen != 0 && unlisted_own.contains(gen)),
                true,
                // No hold: these generations end below (the cut at what the
                // log holds), their rows never come back under the grant
                // that was never in the log, and nothing would release it.
                false,
                None,
                |_| false,
            )?;
            stranded.shadows += more.shadows;
            stranded.hints += more.hints;
            stranded.locals += more.locals;
            stranded.member_copied += more.member_copied;
            stranded.deleg_member_copied += more.deleg_member_copied;
            stranded.deleg_append_queued += more.deleg_append_queued;
            stranded.superseded += more.superseded;
            stranded.committed_rolled_back += more.committed_rolled_back;
            stranded.gated_queued += more.gated_queued;
            stranded.deleg_dropped += more.deleg_dropped;
        }
        let own_gens: Vec<u64> = own_gens.iter().chain(&unlisted_own).copied().collect();
        let own_gens = own_gens.as_slice();
        let orphaned = self.orphaned_tx(&*tx, proof, &listed_before, &HashSet::new())?;
        let mut orphan_cuts = applied.orphan_cuts;
        let past_orphans: Vec<u64> = orphan_cuts.iter().map(|(gen, _)| *gen).collect();
        for gen in &past_orphans {
            // (As below, for the ones this claim's marker ends.)
            local::mark_deleg_ended_at_gate_tx(tx, &self.local, *gen);
        }
        for gen in &unlisted_own {
            if orphaned.contains(gen) {
                continue;
            }
            let cut = local::bump_void_cut_at_log_idx_tx(tx, &self.local, *gen)?;
            self.release_ended_gen_tx(tx, *gen)?;
            local::clear_released_whole_tx(tx, &self.local, *gen)?;
            orphan_cuts.push((*gen, cut));
        }
        if !orphaned.is_empty() {
            for gen in &orphaned {
                let cut = local::bump_void_cut_at_log_idx_tx(tx, &self.local, *gen)?;
                self.release_ended_gen_tx(tx, *gen)?;
                local::clear_released_whole_tx(tx, &self.local, *gen)?;
                orphan_cuts.push((*gen, cut));
                // Never executed in again (`Meta::begin_local`).
                local::mark_deleg_ended_at_gate_tx(tx, &self.local, *gen);
            }
            let ended: HashSet<u64> = orphaned.iter().copied().collect();
            let more = strand_ended_tx(tx, self, staged, &ended, proof.upto.is_some())?;
            stranded.shadows += more.shadows;
            stranded.hints += more.hints;
            stranded.locals += more.locals;
            stranded.deleg_dropped += more.deleg_dropped;
            stranded.answered_lost += more.answered_lost;
            stranded.deleg_append_queued += more.deleg_append_queued;
            for gen in &orphaned {
                local::clear_deleg_streamed_tx(tx, &self.local, *gen);
            }
        }
        if !stranded.any() && own_gens.is_empty() && orphan_cuts.is_empty() {
            return Ok(StrandPart {
                left_queue: Vec::new(),
                stranded,
                orphan_cuts,
                work: own_markers.any,
                first_marker: own_markers.last_first,
                ended: Vec::new(),
                member: applied.done.member,
            });
        }
        // Every generation this node holds as the delegate ends here,
        // whether or not the strand took rows of it: from this
        // transaction on, under the writer lock, its own delegate
        // execution is refused (`Meta::begin_local`), and the op goes
        // through the core, whose gate parks it until the replay is done.
        // The core's own `stopped` (set from this mark after the strand
        // returns) and the engine's mirror of it lag by an event; the
        // store is the fence. A write the fast path had admitted before
        // the strand and that reached the writer lock after it used to
        // land first, under the stranded rows' names: the replay then
        // found `f7` taken, the stranded rename moved the fresh inode,
        // and acknowledged writes were lost (load campaign
        // `load-probe-takeover` under `pause:lock-lapse+500:10000@b`,
        // seeds 55/69/75/77). Nothing of this node executes on the
        // replica between this strand and the end of the gate's replay.
        let mut ended: Vec<u64> = own_gens.to_vec();
        for gen in own_gens {
            local::mark_deleg_ended_at_gate_tx(tx, &self.local, *gen);
        }
        ended.extend(orphaned.iter().chain(&past_orphans).copied());
        ended.sort_unstable();
        ended.dedup();
        Ok(StrandPart {
            left_queue: left_queue.into_inner(),
            stranded,
            orphan_cuts,
            work: true,
            first_marker: own_markers.last_first,
            ended,
            member: applied.done.member,
        })
    }

    /// ADR-43 (the restart path): the generations whose end only
    /// outstanding requester or subscriber speculation carries: a
    /// `DelegateNodeEnded` among the records of a live `Shadow` or
    /// `Streamed` entry, of a generation this replica has no durable end of
    /// (`deleg_void_cut`, written only by the log's apply of the record).
    /// Such an install writes the table row without the void
    /// (`replay::apply_one`, `durable = false`), and may strand, which
    /// relists the generation and lifts no void: the session seeding treats
    /// these as live. `Local` rows are not counted (this root's own
    /// journaled end voids at once, and its strand stages the unvoid).
    pub(crate) fn speculatively_ended_generations(
        &self,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        self.speculatively_ended_generations_at(&self.db.read_tx())
    }

    /// ADR-43 (orphan grants): the generations a segment's proof
    /// ([`OrphanProof`]: an operator's abandon of the root group of an epoch,
    /// or a takeover marker that says no tail of the epoch it took over
    /// follows) shows the log will never grant, after the segment's strands.
    /// A number is minted, and its `DelegateNode` journaled, by the tenure of its
    /// epoch only (`gen_epoch`), and a row of a generation is appended only
    /// after its grant; the proof says that nothing of the epochs it covers
    /// that the log does not carry yet ever will be (the strand above already
    /// rolls back the outstanding entries of those epochs on that premise,
    /// `LiveEntry::stranded_by_abandon`, `LiveEntry::stranded_by`). So a
    /// generation of such an epoch that the table no longer lists, that this
    /// replica holds no trace of in the log (no `deleg_void_cut`, no
    /// `deleg_log_idx`), that no outstanding speculation ends and that this
    /// segment does not recall was granted only by speculation the proof
    /// stranded: the log holds nothing of it and never will. The candidates
    /// are the ones named before the strand (`listed_before`,
    /// [`Self::named_generations_tx`]) and the ones this node holds its own
    /// delegate rows of (`deleg_gens_awaiting_end`: a delegate that executed
    /// under the stranded grant; they would block its installs for good,
    /// `delegation_sync`, and a claimant would ship them as root rows of a
    /// generation the log never granted). The cut loop of the segment runs
    /// before this rule: that ordering keeps a generation the segment ends
    /// in the same transaction out, by its cut key. Numbers of the old mint
    /// (epoch 0) are left alone: their minting tenure is unknown.
    fn orphaned_tx(
        &self,
        tx: &SingleWriterWriteTx,
        proof: &OrphanProof,
        listed_before: &std::collections::BTreeSet<u64>,
        recalled: &HashSet<u64>,
    ) -> Result<Vec<u64>, MetaError> {
        if proof.is_empty() {
            return Ok(Vec::new());
        }
        let listed: std::collections::BTreeSet<u64> =
            crate::delegation::read_table_tx(tx, self)?.gens().collect();
        let mut candidates = listed_before.clone();
        candidates.extend(local::deleg_gens_awaiting_end_tx(tx, self, &listed)?);
        let candidates: Vec<u64> = candidates
            .into_iter()
            .filter(|g| {
                proof.covers(crate::delegation::gen_epoch(*g))
                    && !listed.contains(g)
                    && !recalled.contains(g)
            })
            .collect();
        if candidates.is_empty() {
            return Ok(candidates);
        }
        let speculative = self.speculatively_ended_generations_at(tx)?;
        let mut out = Vec::new();
        for g in candidates {
            if speculative.contains(&g)
                || kv_get_tx(tx, &self.local, &local::deleg_void_cut_key(g))?.is_some()
                || kv_get_tx(tx, &self.local, &local::deleg_log_idx_key(g))?.is_some()
            {
                continue;
            }
            out.push(g);
        }
        Ok(out)
    }

    /// ADR-43 (orphan grants): the generations this replica names before a
    /// strand that may take their grant ([`Self::orphaned_tx`]'s candidates):
    /// the table's (a streamed grant installs there), those of the live
    /// shadows and hints of delegate replies (`gen != 0`: a requester that
    /// never listed the grant holds them, and the strand may take the entry,
    /// queuing its rid for replay, held while the generation lives, without
    /// ending the generation), and those a live entry's records grant (a
    /// streamed `DelegateNode` whose `DelegateNodeEnded` streamed too: the install took
    /// the generation out of the table again, and a dependency on it waited
    /// for an end nothing applies, the N4 wait).
    fn named_generations_tx(
        &self,
        tx: &SingleWriterWriteTx,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        let mut named: std::collections::BTreeSet<u64> =
            crate::delegation::read_table_tx(tx, self)?.gens().collect();
        for (seq, entry) in live_non_local(tx, self)? {
            if let LiveEntry::Shadow { gen, .. } | LiveEntry::Hint { gen, .. } = entry {
                if gen != 0 {
                    named.insert(gen);
                }
            }
            let Some(v) = tx.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            for rec in &row.records {
                if let LogRecord::DelegateNode { gen, .. } = rec {
                    named.insert(*gen);
                }
            }
        }
        Ok(named)
    }

    /// Plan 46 M1.2 step 8b (M1.0 answer 4): the generations whose
    /// `DelegateNode` record this replica holds only as a streamed entry the
    /// root did not stream as committed (`StreamAhead.committed` unset: its
    /// configuration does not hold the row, a lone root's journal above all).
    /// The table lists such a grant already, but it is not honoured: no
    /// archive and no group holds it, and a root deposed meanwhile is
    /// succeeded by a claimant that adopts the archive alone and ends the
    /// number as an orphan. The segment that carries the row retires the
    /// entry; the grant is committed from then on.
    pub fn uncommitted_streamed_grants(
        &self,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        let r = self.db.read_tx();
        let mut out = std::collections::BTreeSet::new();
        let mut cache = self.streamed_grant_gens.lock().unwrap();
        let mut live = std::collections::BTreeSet::new();
        for (seq, entry) in live_non_local(&r, self)? {
            if !matches!(entry, LiveEntry::Streamed { gated: false, .. }) {
                continue;
            }
            live.insert(seq);
            if let Some(gens) = cache.get(&seq) {
                out.extend(gens.iter().copied());
                continue;
            }
            let Some(v) = r.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            let gens: Vec<u64> = row
                .records
                .iter()
                .filter_map(|rec| match rec {
                    LogRecord::DelegateNode { gen, .. } => Some(*gen),
                    _ => None,
                })
                .collect();
            out.extend(gens.iter().copied());
            cache.insert(seq, gens);
        }
        cache.retain(|seq, _| live.contains(seq));
        Ok(out)
    }

    /// [`Self::speculatively_ended_generations`] under `r` (the read path
    /// takes it in the snapshot it reads the table in).
    pub(crate) fn speculatively_ended_generations_at(
        &self,
        r: &impl Readable,
    ) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        let mut out = std::collections::BTreeSet::new();
        for (seq, entry) in live_non_local(r, self)? {
            if matches!(entry, LiveEntry::Hint { .. }) {
                continue;
            }
            let Some(v) = r.get(&self.spec, seq_key(seq))? else {
                continue;
            };
            let row: SpecRow = crate::record::from_bytes_exact(&v)?;
            for rec in &row.records {
                if let LogRecord::DelegateNodeEnded { gen, .. } = rec {
                    if kv_get_tx(r, &self.local, &local::deleg_void_cut_key(*gen))?.is_none() {
                        out.insert(*gen);
                    }
                }
            }
        }
        Ok(out)
    }

    /// Plan 30 §M11 on the root: it ended generation `gen` itself (its
    /// own `DelegateNodeEnded` journaled, never applied from a segment here), so the
    /// segment path's recall strand never runs on its replica. Its own
    /// shadows and hints from that delegate's replies are stranded here
    /// the same way (rolled back, queued for replay by rid once the
    /// generation is gone); its own `Local` rows of `gen` are the
    /// delegate's appended stream, before the `DelegateNodeEnded`, and stay.
    /// Without this, the root kept a shadow of its own create that the
    /// delegate never streamed (partitioned, outwaited), executed its
    /// next op on top of it and journaled an `unlink` of a name the log
    /// never created (long-delegated seed 72780).
    pub fn strand_recalled_speculation(&self, gen: u64) -> Result<Stranded, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let stranded = strand_tx(
            &mut tx,
            self,
            &staged,
            |entry| {
                matches!(
                    entry,
                    LiveEntry::Shadow { gen: g, .. } | LiveEntry::Hint { gen: g, .. } if *g == gen
                )
            },
            false,
            false,
            None,
            |_| false,
        )?;
        if !stranded.any() {
            return Ok(stranded);
        }
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        tx.commit()?;
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        Ok(stranded)
    }

    /// Tests only (the simulation's power loss, `LoseAfterPeerExec` with
    /// `Keep::Synced`): the journal as a power loss leaves it. A designee's
    /// or sticky holder's commits reach the OS, not the disk, until a sync
    /// (`Meta::sync`); `synced` is, per generation, the highest stream index
    /// the node had on disk. Every own row of a generation above its entry
    /// (none: 0) is rolled back from its before-images and leaves the
    /// journal with its `completed` row, and the generation's index counter
    /// goes back to the entry, so the node journals on from what its disk
    /// kept and its next rows take the lost indices. Nothing is queued for
    /// replay: the process that held the rows is gone, and so is its queue.
    /// Returns the rows lost.
    #[cfg(any(test, feature = "test-util"))]
    pub fn truncate_unsynced_journal(
        &self,
        synced: &BTreeMap<u64, u64>,
    ) -> Result<usize, MetaError> {
        let doomed: HashSet<u64> = {
            let r = self.db.read_tx();
            local::read_journal_tx_heads(&r, self)?
                .into_iter()
                .filter(|(_, row)| {
                    row.gen != 0
                        && !row.appended
                        && row.idx > synced.get(&row.gen).copied().unwrap_or(0)
                })
                .map(|(first, _)| first)
                .collect()
        };
        if doomed.is_empty() {
            return Ok(0);
        }
        let gens: BTreeSet<u64> = {
            let r = self.db.read_tx();
            local::read_journal_tx_heads(&r, self)?
                .into_iter()
                .filter(|(first, _)| doomed.contains(first))
                .map(|(_, row)| row.gen)
                .collect()
        };
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let lost = |entry: &LiveEntry| matches!(entry, LiveEntry::Local { first, .. } if doomed.contains(first));
        // (Every stranded row is "quiet": dropped, not queued, as a row the
        // log supersedes.)
        let stranded = strand_tx(&mut tx, self, &staged, lost, false, false, None, lost)?;
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        for gen in &gens {
            let back = synced.get(gen).copied().unwrap_or(0);
            crate::store::kv_set_tx(
                &mut tx,
                &self.local,
                &local::deleg_idx_key(*gen),
                &back.to_string(),
            );
        }
        tx.commit()?;
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        for gen in &gens {
            self.session
                .lose_stream_rows(*gen, synced.get(gen).copied().unwrap_or(0));
        }
        Ok(stranded.deleg_dropped)
    }

    /// Plan 45 §12 M2: the root appends a delegate's refusal of `rid`
    /// (`Meta::apply_delegate_tx`) over its own live shadow of that rid.
    /// The delegate had accepted the op, the root forwarded it and
    /// installed the reply, and then `repair drop-held` on the delegate
    /// let the transaction go and journaled the refusal; the shadow's
    /// effect never reaches the log. It is stranded by rid in the
    /// refusal's transaction, before the refusal's own `Local` bracket
    /// opens (what the root installed after it is redone on top, as in
    /// every rewind), and its queued replay is dropped: the outcome is
    /// final. This is the segment path's rule for a refused rid's shadow
    /// (`apply_segment_rows`), and the refusal's face of the append's
    /// unwind by rid (`unwind_shadow_for_append_tx`). Before, the shadow
    /// stayed live under the journaled refusal, and the refusal's ship
    /// retired it in place (`Meta::ack_rows_tx`): the refused op's effect
    /// stayed in the root's replica and reached its next publish.
    pub(crate) fn journal_refusal_over_shadow(
        &self,
        rid: Rid,
        code: constellation_types::Code,
    ) -> Result<Stranded, MetaError> {
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let stranded = if counter_get(&tx, &self.local, KV_SPEC_LIVE_COUNT)? > 0 {
            strand_tx(
                &mut tx,
                self,
                &staged,
                |entry| matches!(entry, LiveEntry::Shadow { rid: r, .. } if *r == rid),
                false,
                false,
                None,
                |_| false,
            )?
        } else {
            Stranded::default()
        };
        if stranded.shadows > 0 {
            settle_refused_shadows_tx(&mut tx, self, &[LogRecord::Refused { rid, code }])?;
        }
        self.journal_refusal_tx(&mut tx, rid, code)?;
        if stranded.any() {
            let from = journal_from(&tx, self)?;
            compact_tx(&mut tx, self, from)?;
            let (bytes, files) = staged.raw_delta();
            adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        }
        tx.commit()?;
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        if stranded.any() {
            tracing::debug!(?rid, "root append of a refusal strands its shadow");
        }
        Ok(stranded)
    }

    /// Whether any shadow or hint is outstanding: this replica is then not
    /// a log prefix, and must not be published (plan 30 §M3a's publish
    /// rule). Queued replays do not count — their effects are already
    /// rolled back — and neither does this node's own `Local` speculation,
    /// which the publisher substitutes instead (`Meta::publish_basis_at`).
    ///
    /// One counter read (`store::KV_SPEC_LIVE_COUNT`): `spec_live`'s own
    /// first key would walk the tombstones of every retired shadow.
    /// Whether any stranded op is queued for replay (one counter read). An
    /// unreadable counter counts as one.
    pub fn has_pending_replays(&self) -> bool {
        let r = self.db.read_tx();
        let count = read_faults::check("replay queue count")
            .and_then(|()| counter_get(&r, &self.local, KV_PENDING_REPLAY_COUNT));
        self.held_read(|| FaultRow::ReplayQueue, count)
            .map_or(true, |n| n > 0)
    }

    /// Whether an outstanding streamed transaction, shadow or hint (not
    /// this node's own `Local` work: that is its unshipped journal)
    /// touches any of `keys`. A delegate's forward reply names no `base`
    /// then (`constellation_authority`'s `delegate_execute_now`): its
    /// replica evaluated the op on state ahead of the log that the
    /// requester may not have. One counter read when nothing is
    /// outstanding.
    pub fn speculation_touches(&self, keys: &TouchSet) -> Result<bool, MetaError> {
        let r = self.db.read_tx();
        for (seq, _) in live_non_local(&r, self)? {
            if let Some(v) = r.get(&self.spec, seq_key(seq))? {
                let row: SpecRow = crate::record::from_bytes_exact(&v)?;
                if TouchSet::from_records(row.records.iter()).overlaps(keys) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// An unreadable counter counts as outstanding: nothing is published.
    pub fn has_outstanding_speculation(&self) -> bool {
        let r = self.db.read_tx();
        let count = read_faults::check("speculation count")
            .and_then(|()| counter_get(&r, &self.local, KV_SPEC_LIVE_COUNT));
        self.held_read(|| FaultRow::Speculation, count)
            .map_or(true, |n| n > 0)
    }

    /// Outstanding entries and queued replays, for `status` (polled as
    /// often as every few milliseconds): three counter reads under one
    /// snapshot, never a scan — plan 30 §M3b's hot-path rule.
    /// Every live speculation entry, for diagnostics.
    pub fn speculation_live_debug(&self) -> Vec<String> {
        let r = self.db.read_tx();
        read_live(&r, self)
            .map(|v| v.into_iter().map(|(s, e)| format!("{s}:{e:?}")).collect())
            .unwrap_or_default()
    }

    pub fn speculation_counts(&self) -> Result<SpeculationCounts, MetaError> {
        read_faults::check("speculation counts")?;
        let r = self.db.read_tx();
        Ok(SpeculationCounts {
            outstanding: counter_get(&r, &self.local, KV_SPEC_LIVE_COUNT)?,
            pending_replay: counter_get(&r, &self.local, KV_PENDING_REPLAY_COUNT)?,
            local: counter_get(&r, &self.local, KV_LOCAL_SPEC_COUNT)?,
        })
    }

    /// Plan 46 M0.2 review (R7): strand the shadows of non-stealable
    /// answers installed before `before_ms` (wall clock of the installing
    /// core). A non-stealable shadow ends by the rid's outcome in the log or
    /// this node's own takeover; if its owner's journal was lost, or the
    /// owner retired, neither comes. After the bound it is rolled back and
    /// queued for replay by rid like any strand. A read of the live entries
    /// first: nothing is written unless one is that old.
    pub fn strand_stale_shadows(&self, before_ms: i64) -> Result<Stranded, MetaError> {
        let stale = |entry: &LiveEntry| matches!(entry, LiveEntry::Shadow { non_stealable: Some(at), .. } if *at < before_ms);
        {
            let r = self.db.read_tx();
            if counter_get(&r, &self.local, KV_SPEC_LIVE_COUNT)? == 0 {
                return Ok(Stranded::default());
            }
            let floor = counter_get(&r, &self.local, KV_SPEC_FLOOR)?;
            let mut any = false;
            for guard in r.range(&self.spec_live, seq_key(floor)..) {
                let (_, v) = guard.into_inner()?;
                let entry: LiveEntry = crate::record::from_bytes_exact(&v)?;
                any |= stale(&entry);
            }
            if !any {
                return Ok(Stranded::default());
            }
        }
        let mut tx = self.db.write_tx();
        let staged = UsageTracker::staging();
        let stranded = strand_tx(&mut tx, self, &staged, stale, true, false, None, |_| false)?;
        if !stranded.any() {
            return Ok(stranded);
        }
        let from = journal_from(&tx, self)?;
        compact_tx(&mut tx, self, from)?;
        let (bytes, files) = staged.raw_delta();
        adjust_usage_tx(&mut tx, &self.local, bytes, files)?;
        tx.commit()?;
        self.report_rolled_back();
        staged.drain_into(self.usage_tracker());
        Ok(stranded)
    }

    /// At open: count the replay queue, and the undecided own changes in it,
    /// from its rows. A stored count that is too low would let an op overtake
    /// its cause without a word; a restart puts it right.
    pub(crate) fn init_replays_queued(&self) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let queue = scan_queue(&tx, self)?;
        let undecided = count_undecided(&queue);
        let mut wrong = false;
        for (key, count) in [
            (KV_PENDING_REPLAY_COUNT, queue.len() as u64),
            (KV_UNDECIDED_REPLAY_COUNT, undecided),
        ] {
            let stored = counter_get(&tx, &self.local, key)?;
            if stored != count {
                tracing::warn!(key, stored, count, "a count of the replay queue was wrong");
                counter_set_tx(&mut tx, &self.local, key, count);
                wrong = true;
            }
        }
        if wrong {
            tx.commit()?;
        }
        self.replays_queued
            .store(undecided != 0, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    /// Tests: how often [`Self::queue_snapshot`] was asked for.
    #[cfg(any(test, feature = "test-util"))]
    pub fn queue_reads(&self) -> u64 {
        self.queue_reads.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The replay queue as a [`QueueSnapshot`], decoded once per
    /// generation of the queue. One counter read when it is empty.
    pub fn queue_snapshot(&self) -> Result<std::sync::Arc<QueueSnapshot>, MetaError> {
        #[cfg(any(test, feature = "test-util"))]
        self.queue_reads
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        read_faults::check("replay queue")?;
        let r = self.db.read_tx();
        if counter_get(&r, &self.local, KV_PENDING_REPLAY_COUNT)? == 0 {
            return Ok(std::sync::Arc::new(QueueSnapshot::default()));
        }
        let gen = counter_get(&r, &self.local, KV_PENDING_REPLAY_GEN)?;
        if let Some(cached) = &*self.queue_cache.lock().unwrap() {
            if cached.gen == gen {
                return Ok(cached.clone());
            }
        }
        #[cfg(any(test, feature = "test-util"))]
        self.queue_builds
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let snap = std::sync::Arc::new(QueueSnapshot::build(gen, read_pending_replays(&r, self)?));
        *self.queue_cache.lock().unwrap() = Some(snap.clone());
        Ok(snap)
    }

    /// Whether the replay queue holds an entry, not refused and not already
    /// completed in the log, that touches a key of `op`: an own op (a FUSE
    /// write, the fast path) must not run ahead of it. The fast path asks
    /// before it executes (`root_fast_path`); a refused answer sends the op
    /// through the core, which parks it behind the entries ahead of it. What
    /// cannot be read overlaps: the core decides.
    pub fn queue_overlaps_op(&self, op: &MutateOp) -> bool {
        let Ok(snap) = self.held_read(|| FaultRow::ReplayQueue, self.queue_snapshot()) else {
            return true;
        };
        if snap.is_empty() {
            return false;
        }
        let unreadable = std::cell::Cell::new(false);
        let lookup = |p: u64, n: &str| match read_faults::check("queue key")
            .and_then(|()| self.child_ino(p, n))
        {
            Ok(ino) => ino,
            Err(_) => {
                unreadable.set(true);
                None
            }
        };
        let mut keys = TouchSet::from_op_in(op, &lookup);
        keys.inos.extend(created_ino_of(op));
        (0..snap.entries.len()).any(|i| {
            let e = &snap.entries[i];
            e.refused.is_none()
                && snap.keys_of(i, &lookup).overlaps(&keys)
                && !matches!(self.completed_outcome(e.rid), Ok(Some(_)))
        }) || unreadable.get()
    }

    /// Every queued replay, oldest (original acceptance order) first. The
    /// replay drain asks every 250 ms; an empty queue is one counter read.
    pub fn pending_replays(&self) -> Result<Vec<StrandedOp>, MetaError> {
        read_faults::check("replay queue")?;
        let r = self.db.read_tx();
        read_pending_replays(&r, self)
    }

    /// Queue `op` for replay by `rid` directly, after everything already
    /// queued. For callers that learn of a stranded op outside any
    /// stranding pass.
    pub fn queue_replay(&self, rid: Rid, op: &MutateOp, tag: &LockTag) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let key = next_spec_seq_tx(&mut tx, &self.local)?;
        let key = enqueue_replay_tx(&mut tx, self, key, rid, op.clone(), tag.clone(), &[])?;
        // (Asked of this node now.)
        let made_in = Some(own_tenures(&tx, self)?.last);
        note_replay_origin_tx(&mut tx, self, key, (made_in, 0), &[])?;
        tx.commit()?;
        Ok(())
    }

    /// Queue `op` as a replay already refused for `refusal`, after
    /// everything queued: the drain materializes its conflict copy and
    /// never executes it. Plan 30 §M14 phase 2: a close whose commit the
    /// sequencer refused for a lock grant that had ended keeps its data
    /// this way instead of dropping it.
    pub fn queue_refused_replay(
        &self,
        rid: Rid,
        op: &MutateOp,
        refusal: Refusal,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let key = next_spec_seq_tx(&mut tx, &self.local)?;
        refuse_queued_tx(&mut tx, self, key, rid, op.clone(), refusal, false)?;
        tx.commit()?;
        Ok(())
    }

    /// Record that `queue_seq`'s replay was refused, before materializing
    /// the conflict copy (see [`Refusal`]). `dropped`: with [`super::held::DROPPED_CODE`],
    /// so an operator dropped this write of ours (`repair drop-held`). A chunk of it
    /// that never reached S3 may be gone here as well: each is looked for before
    /// the copy is made ([`GivenUp`]).
    pub fn mark_replay_refused(
        &self,
        queue_seq: u64,
        refusal: Refusal,
        dropped: bool,
    ) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(v) = tx.get(&self.pending_replay, seq_key(queue_seq))? else {
            return Ok(());
        };
        let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
        if dropped && row.refused.is_none() {
            self.note_what_a_writer_may_lack_tx(&mut tx, queue_seq, &row)?;
        }
        row.refused = Some(refusal);
        put_queued_tx(&mut tx, self, queue_seq, &row)?;
        tx.commit()?;
        Ok(())
    }

    fn note_what_a_writer_may_lack_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        queue_seq: u64,
        row: &QueuedReplay,
    ) -> Result<(), MetaError> {
        let (MutateOp::SetManifest { ino, manifest, .. } | MutateOp::Publish { ino, manifest, .. }) =
            &row.op
        else {
            return Ok(());
        };
        let given_up = GivenUp {
            manifest: manifest.clone(),
            lost: super::misc::pending_for_ino_tx(&*tx, self, *ino)?,
        };
        put_given_up_tx(tx, self, queue_seq, &given_up)
    }

    /// Plan 30 §M9: mark `queue_seq` foreign-like — its op was executed
    /// here but never acknowledged (its reply waited for durability when
    /// the tenure ended), so a refusal of its replay is an outcome for
    /// its client, not an effect to preserve as a conflict copy.
    pub fn mark_replay_unacked(&self, queue_seq: u64) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(v) = tx.get(&self.pending_replay, seq_key(queue_seq))? else {
            return Ok(());
        };
        let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
        if row.foreign {
            return Ok(());
        }
        row.foreign = true;
        put_queued_tx(&mut tx, self, queue_seq, &row)?;
        tx.commit()?;
        Ok(())
    }

    /// Where `queue_seq`'s conflict copy goes (the directory holding its
    /// conflict directory, and the name it is copied under), once an attempt
    /// has chosen: a later one must not look elsewhere because the source was
    /// renamed or a view unmounted. Kept with the rid it was chosen for, and
    /// read only for a queued row of that rid.
    pub fn replay_destination(
        &self,
        queue_seq: u64,
    ) -> Result<Option<ReplayDestination>, MetaError> {
        let r = self.db.read_tx();
        let Some(row) = r.get(&self.pending_replay, seq_key(queue_seq))? else {
            return Ok(None);
        };
        let row: QueuedReplay = crate::record::from_bytes_exact(&row)?;
        let Some(v) = r.get(&self.local, replay_dest_key(queue_seq))? else {
            return Ok(None);
        };
        let (rid, destination): (Rid, ReplayDestination) = crate::record::from_bytes_exact(&v)?;
        Ok((rid == row.rid).then_some(destination))
    }

    /// `false`, and nothing kept: no row is queued at `queue_seq`.
    pub fn set_replay_destination(
        &self,
        queue_seq: u64,
        destination: &ReplayDestination,
    ) -> Result<bool, MetaError> {
        let mut tx = self.db.write_tx();
        let Some(row) = tx.get(&self.pending_replay, seq_key(queue_seq))? else {
            return Ok(false);
        };
        let row: QueuedReplay = crate::record::from_bytes_exact(&row)?;
        tx.insert(
            &self.local,
            replay_dest_key(queue_seq),
            postcard::to_allocvec(&(row.rid, destination))?,
        );
        tx.commit()?;
        Ok(true)
    }

    /// The dropped write of `queue_seq` whose copy's manifest is not settled yet.
    pub fn replay_given_up(&self, queue_seq: u64) -> Result<Option<GivenUp>, MetaError> {
        let r = self.db.read_tx();
        Ok(match given_up_row(&r, self, queue_seq)? {
            Some(GivenUpRow::Open(given_up)) => Some(given_up),
            _ => None,
        })
    }

    /// Whether the copy of `queue_seq` has zeros where content is gone.
    pub fn replay_is_incomplete(&self, queue_seq: u64) -> Result<bool, MetaError> {
        let row = given_up_row(&self.db.read_tx(), self, queue_seq)?;
        Ok(matches!(row, Some(GivenUpRow::Settled { zeros, .. }) if !zeros.is_empty()))
    }

    /// A copy that is deleted needs its missing chunks no more: what was kept of it goes
    /// at the next open, or when another such copy is made.
    fn forget_deleted_copies_tx(&self, tx: &mut SingleWriterWriteTx) -> Result<bool, MetaError> {
        let mut any = false;
        for copy in read_copies_with_zeros(&*tx, self)? {
            if crate::MetaStore::getattr(self, copy.ino)?.is_none() {
                tx.remove(&self.local, copy_zeros_key(copy.ino));
                any = true;
            }
        }
        Ok(any)
    }

    pub(crate) fn forget_deleted_copies(&self) -> Result<(), MetaError> {
        if read_copies_with_zeros(&self.db.read_tx(), self)?.is_empty() {
            return Ok(());
        }
        let mut tx = self.db.write_tx();
        if self.forget_deleted_copies_tx(&mut tx)? {
            tx.commit()?;
        }
        Ok(())
    }

    /// The copy of the queued replay `queue_seq` is made, as inode `ino`: if
    /// some of it reads as zeros, keep that for as long as the copy exists.
    pub fn note_copy_made(&self, queue_seq: u64, ino: Ino) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(GivenUpRow::Settled { zeros, written }) = given_up_row(&tx, self, queue_seq)?
        else {
            return Ok(());
        };
        if zeros.is_empty() {
            return Ok(());
        }
        self.forget_deleted_copies_tx(&mut tx)?;
        let row = postcard::to_allocvec(&(zeros, written))?;
        tx.insert(&self.local, copy_zeros_key(ino), row);
        Ok(tx.commit()?)
    }

    /// The conflict copies this node made that have zeros where content is gone,
    /// those that still exist.
    pub fn copies_with_zeros(&self) -> Result<Vec<CopyWithZeros>, MetaError> {
        read_faults::check("copies with zeros")?;
        let r = self.db.read_tx();
        let mut there = Vec::new();
        for copy in read_copies_with_zeros(&r, self)? {
            // (Not a deleted one that a program still has open.)
            if ns::get_inode_record(&r, &self.ns, copy.ino)?.is_some() {
                there.push(copy);
            }
        }
        Ok(there)
    }

    /// `manifest` is what the copy of `queue_seq` holds, on this attempt and every
    /// later one: an attempt knows an earlier one's copy by it. Returns the op.
    pub fn settle_given_up(
        &self,
        queue_seq: u64,
        settled: Vec<u8>,
        zeros: Vec<(u64, u64)>,
    ) -> Result<Option<MutateOp>, MetaError> {
        let mut tx = self.db.write_tx();
        let Some(mut row) = queued_at(&tx, self, queue_seq)? else {
            return Ok(None);
        };
        let written = match given_up_row(&tx, self, queue_seq)? {
            Some(GivenUpRow::Open(written) | GivenUpRow::Settled { written, .. }) => written,
            None => {
                return Err(MetaError::Invalid(format!(
                    "the write at {queue_seq} was not dropped"
                )))
            }
        };
        let (MutateOp::SetManifest { manifest, .. } | MutateOp::Publish { manifest, .. }) =
            &mut row.op
        else {
            return Err(MetaError::Invalid(format!(
                "the dropped write at {queue_seq} has no content"
            )));
        };
        *manifest = settled;
        put_queued_tx(&mut tx, self, queue_seq, &row)?;
        let settled = postcard::to_allocvec(&GivenUpRow::Settled { zeros, written })?;
        tx.insert(&self.local, given_up_key(queue_seq), settled);
        tx.commit()?;
        Ok(Some(row.op))
    }

    /// ADR-88: take `queue_seq` out of the replay queue and keep it aside: its
    /// op may have run before, and nothing here can tell. It holds nothing
    /// back and is never run; `status` lists it.
    pub fn set_replay_aside(&self, queue_seq: u64, refusal: Refusal) -> Result<(), MetaError> {
        let mut tx = self.db.write_tx();
        let Some(v) = tx.get(&self.pending_replay, seq_key(queue_seq))? else {
            return Ok(());
        };
        let mut row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
        row.refused = Some(refusal);
        // (One line for a person.)
        super::aside::remove_request_tx(&mut tx, self, row.rid, &row.op)?;
        let key = format!("{SET_ASIDE_PREFIX}{queue_seq:016x}");
        tx.insert(&self.local, key, postcard::to_allocvec(&row)?);
        remove_queued_tx(&mut tx, self, queue_seq)?;
        tx.commit()?;
        self.session.notify();
        Ok(())
    }

    /// Whether [`Self::set_replay_aside`] lists the change `kept` of the request `rid`.
    pub(super) fn is_set_aside_tx(
        &self,
        r: &impl Readable,
        rid: Rid,
        kept: &super::member::MemberTx,
    ) -> Result<bool, MetaError> {
        for guard in r.prefix(&self.local, SET_ASIDE_PREFIX.as_bytes()) {
            let (_, v) = guard.into_inner()?;
            // (One that can't be read says nothing of this change.)
            let Ok(row) = crate::record::from_bytes_exact::<QueuedReplay>(&v) else {
                continue;
            };
            if row.rid == rid && super::aside::is_change_of(kept, rid, &row.op) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// One operation set aside and nothing else, for the tests of what a store
    /// that holds one refuses.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_an_operation_aside_for_tests(&self) -> Result<(), MetaError> {
        let rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let op = MutateOp::Rmdir {
            parent: constellation_fs_core::types::ROOT_INO,
            name: "d".into(),
        };
        self.queue_replay(rid, &op, &Default::default())?;
        for queued in self.pending_replays()? {
            let reason = "it may have run before".into();
            let ts_unix = 1;
            self.set_replay_aside(queued.queue_seq, Refusal { reason, ts_unix })?;
        }
        Ok(())
    }

    /// What a person has to know to carry out `queued` by hand, which another node's
    /// newer changes keep from running (`Meta::set_replay_aside`).
    pub fn late_replay_text(&self, queued: &StrandedOp) -> Result<String, MetaError> {
        let why = "another node took over after this change was made (or may have), and it could hit something newer";
        self.not_carried_out_text(queued, why)
    }

    /// The same of one that was refused when it ran again, with the reason `why`.
    pub fn not_carried_out_text(
        &self,
        queued: &StrandedOp,
        why: &str,
    ) -> Result<String, MetaError> {
        let at = |parent: &u64, name: &str| {
            let dir = self
                .path_of(*parent)
                .unwrap_or_else(|_| format!("inode {parent}"));
            format!("{}/{name}", dir.trim_end_matches('/'))
        };
        let by_hand = match &queued.op {
            MutateOp::Unlink { parent, name } => format!(
                "a program deleted {0}. By hand: look at {0}, and delete it if it is still the file that was meant",
                at(parent, name)
            ),
            MutateOp::Rmdir { parent, name } => format!(
                "a program removed the directory {0}. By hand: remove {0} if it is still the one that was meant",
                at(parent, name)
            ),
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                let r = self.db.read_tx();
                let moved = replay_origin(&r, self, queued.queue_seq, queued.rid)?
                    .and_then(|origin| origin.moved);
                let now = ns::get_dentry_record(&r, &self.ns, *parent, name)?.map(|d| d.ino);
                let (from, to) = (at(parent, name), at(new_parent, new_name));
                if moved.is_some() && moved == now {
                    format!("a program renamed {from} to {to}. {from} is still there with its content. By hand: compare the two, and rename {from} to {to} if {to} is the older one")
                } else {
                    format!("a program renamed {from} to {to}. What {from} is now may not be what was meant: a file that could not keep its name is in a directory {}. By hand: find it there or as {from}, compare it with {to}, and put it there if {to} is the older one", crate::reintegrate::CONFLICT_DIR)
                }
            }
            MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => format!(
                "a program swapped {0} and {1}. By hand: compare the two, and swap them if they still are what was meant",
                at(parent, name),
                at(new_parent, new_name)
            ),
            MutateOp::Setattr {
                size: Some(size), ..
            } => format!(
                "a program set {} to {size} bytes. By hand: set it if the content is still what was meant",
                self.paths_of_op(&queued.op).join(", ")
            ),
            MutateOp::Records { records } if records.iter().any(snapshot_record) => {
                let mut said = Vec::new();
                for rec in records {
                    said.extend(self.snapshot_change_text(rec)?);
                }
                format!(
                    "{}. By hand: do it again if the snapshot is still the one that was meant",
                    said.join(", ")
                )
            }
            // (The rows of a change whose request is not known any more.)
            op @ MutateOp::Records { records } if records.iter().any(makes_a_name) => format!(
                "a program made {}. By hand: make it again if the name is free. If it had content, look for it in a directory {}",
                self.paths_of_op(op).join(", "),
                crate::reintegrate::CONFLICT_DIR
            ),
            op => format!(
                "a program changed {}. By hand: compare, and make the change again if it is missing",
                self.paths_of_op(op).join(", ")
            ),
        };
        Ok(format!("not carried out: {why}; {by_hand}"))
    }

    /// What a queued record did to a snapshot, in words; `None` for any other record.
    fn snapshot_change_text(&self, rec: &LogRecord) -> Result<Option<String>, MetaError> {
        Ok(match rec {
            LogRecord::SnapDelete { path, name, .. } => {
                Some(format!("the snapshot {path}@{name} was deleted"))
            }
            LogRecord::SnapCreate { path, name, .. }
            | LogRecord::SnapCreate2 { path, name, .. } => {
                Some(format!("the snapshot {path}@{name} was made"))
            }
            LogRecord::SnapHold { id, held, .. } => {
                let which = (self.snapshot_by_id(id)?)
                    .map_or_else(|| id.clone(), |row| format!("{}@{}", row.path, row.name));
                let what = if *held {
                    "held"
                } else {
                    "released from its hold"
                };
                Some(format!("the snapshot {which} was {what}"))
            }
            _ => None,
        })
    }

    /// The operations [`Self::set_replay_aside`] keeps, oldest first.
    pub fn replays_set_aside(&self) -> Result<Vec<(Rid, MutateOp, Refusal)>, MetaError> {
        read_faults::check("operations set aside")?;
        let r = self.db.read_tx();
        let mut out = Vec::new();
        for guard in r.prefix(&self.local, SET_ASIDE_PREFIX.as_bytes()) {
            let (_, v) = guard.into_inner()?;
            let row: QueuedReplay = crate::record::from_bytes_exact(&v)?;
            if let Some(refusal) = row.refused {
                out.push((row.rid, row.op, refusal));
            }
        }
        Ok(out)
    }

    /// The first `limit` of them for a person. One that cannot be decoded has a line too.
    pub(super) fn set_aside_named(&self, limit: usize) -> Result<Vec<String>, MetaError> {
        let r = self.db.read_tx();
        let rows = r.prefix(&self.local, SET_ASIDE_PREFIX.as_bytes());
        rows.take(limit)
            .map(|guard| {
                let (_, v) = guard.into_inner()?;
                Ok(match crate::record::from_bytes_exact::<QueuedReplay>(&v) {
                    Ok(row) => self.op_named(row.rid, &row.op),
                    Err(e) => format!("an operation that can't be read: {e}"),
                })
            })
            .collect()
    }

    /// `op` with the paths of the files and directories it touches, cut to one line.
    pub(super) fn op_named(&self, rid: Rid, op: &MutateOp) -> String {
        let paths: Vec<String> = crate::readdeleg::recall_inos_of_op(op)
            .into_iter()
            .map(|ino| self.path_of(ino).unwrap_or_else(|_| format!("inode {ino}")))
            .collect();
        let (node, start, seq) = (rid.node, rid.incarnation, rid.seq);
        let (op, paths) = (format!("{op:?}"), paths.join(", "));
        format!("{node}.{start}.{seq}: {op:.200} (at {paths:.400})")
    }

    /// How many operations [`Self::set_replay_aside`] keeps. A row that cannot be
    /// decoded counts as well: it is still the only trace of its operation.
    pub fn set_aside_count(&self) -> Result<u64, MetaError> {
        self.set_aside_count_at(&self.db.read_tx())
    }

    pub(super) fn set_aside_count_at(&self, r: &impl Readable) -> Result<u64, MetaError> {
        let mut n = 0u64;
        for guard in r.prefix(&self.local, SET_ASIDE_PREFIX.as_bytes()) {
            guard.key()?;
            n = n.saturating_add(1);
        }
        Ok(n)
    }

    /// Drop `queue_seq` from the replay queue once it is resolved:
    /// accepted, found already completed, or refused and materialized.
    pub fn forget_replay(&self, queue_seq: u64) -> Result<(), MetaError> {
        self.forget_entry(queue_seq, false).map(|_| ())
    }

    /// [`Self::forget_replay`] for an entry whose change was accepted. It stays, and
    /// this returns `false`, if nothing here has the change: its row was taken back
    /// after the answer was given, and the entry is all there is of it.
    pub fn forget_accepted_replay(&self, queue_seq: u64) -> Result<bool, MetaError> {
        self.forget_entry(queue_seq, true)
    }

    fn forget_entry(&self, queue_seq: u64, accepted: bool) -> Result<bool, MetaError> {
        let mut tx = self.db.write_tx();
        if let Some(entry) = queued_at(&tx, self, queue_seq)? {
            let is_here = hand_on_place_tx(&mut tx, self, entry.rid, queue_seq)?;
            if accepted && !is_here && entry.has_a_place() {
                return Ok(false);
            }
            if !accepted {
                self.keep_foreign_change_tx(&mut tx, &entry)?;
            }
        }
        remove_queued_tx(&mut tx, self, queue_seq)?;
        tx.commit()?;
        // Plan 30 §M6: a read waiting on this replay's keys may go.
        self.session.notify();
        Ok(true)
    }

    /// An entry that leaves the queue and is another node's committed change:
    /// this node never runs it, and it may be the only copy of an answered
    /// change, so it is kept aside in the same transaction. Nothing to do
    /// where the change was carried out here.
    fn keep_foreign_change_tx(
        &self,
        tx: &mut SingleWriterWriteTx,
        entry: &QueuedReplay,
    ) -> Result<(), MetaError> {
        if entry.source.is_none() || !entry.class.gated() {
            return Ok(());
        }
        if matches!(
            self.completed_outcome(entry.rid)?,
            Some(crate::CompletedOutcome::Executed { .. })
        ) {
            return Ok(());
        }
        let MutateOp::Records { records } = &entry.op else {
            return Ok(());
        };
        // (The queue has neither the epoch nor the number the change had.)
        keep_foreign_records_tx(tx, self, None, records)
    }
}

/// Keep another node's committed change aside (`super::aside`), as `status` and
/// `kept-aside` list it. `place`: the epoch and the journal seqs it had at that
/// node, where known (0 in the list where not).
fn keep_foreign_records_tx(
    tx: &mut SingleWriterWriteTx,
    meta: &Meta,
    place: Option<(u64, u64, u64)>,
    records: &[LogRecord],
) -> Result<(), MetaError> {
    let (epoch, first, last) = place.unwrap_or_default();
    let row = super::member::MemberTx::from_backup(crate::BackupTx {
        first,
        last,
        records: records.to_vec(),
        origin: (0, 0),
    });
    if place.is_none() && super::dropped::unplaced_row_goes_tx(tx, meta, &row)? {
        return Ok(());
    }
    // Nothing is kept of bookkeeping rows, or of a change the log has.
    let before = meta.aside_moved.load(std::sync::atomic::Ordering::Relaxed);
    super::aside::judge_tx(tx, meta, epoch, &row, super::aside::Why::Forgotten)?;
    if meta.aside_moved.load(std::sync::atomic::Ordering::Relaxed) > before {
        tracing::error!(
            epoch,
            first,
            "another node's change that was answered is not in the shared log and is not run \
             here (it may still come from its delegate): see `constellation kept-aside`"
        );
    }
    Ok(())
}

#[cfg(test)]
#[path = "own_marker_tests.rs"]
mod own_marker_tests;

#[cfg(test)]
mod reship_order_tests {
    use super::*;
    use crate::BackupTx;

    /// A tail's transaction with the first seq `first`, one of `(epoch, jseq)`.
    fn copy(first: u64, (epoch, jseq): (u64, u64)) -> BackupTx {
        let last = jseq;
        let of = LogRecord::TailOf { epoch, jseq, last };
        BackupTx {
            records: vec![of],
            ..own(first)
        }
    }

    fn own(first: u64) -> BackupTx {
        BackupTx {
            first,
            last: first,
            records: vec![LogRecord::StreamReleased {
                node: 1,
                gen: 1,
                through: first,
            }],
            origin: (0, 0),
        }
    }

    /// The identities in the order in which the gate journals them: a transaction's
    /// first copy counts, and nothing past `through`.
    fn journaled(tails: Vec<(u64, Vec<BackupTx>)>) -> Vec<(u64, u64)> {
        let tails: Vec<(TailArgs, Vec<BackupTx>)> = (tails.into_iter().zip(1..))
            .map(|((through, txs), epoch)| {
                let args = TailArgs {
                    epoch,
                    through,
                    config_version: 0,
                    class: None,
                };
                (args, txs)
            })
            .collect();
        let mut out = Vec::new();
        for (ti, i) in reship_order(&tails) {
            let (t, tx) = (&tails[ti].0, &tails[ti].1[i]);
            let ident = crate::store::member::tail_identity(&tx.records);
            let ident = ident.unwrap_or((t.epoch, tx.first));
            if tx.last <= t.through && !out.contains(&ident) {
                out.push(ident);
            }
        }
        out
    }

    #[test]
    fn of_three_tails_the_last_that_has_a_row_places_it() {
        let order = journaled(vec![
            (7, vec![own(5), own(7)]),
            (
                11,
                vec![copy(1, (1, 1)), copy(2, (1, 5)), copy(3, (1, 7)), own(11)],
            ),
            (
                21,
                vec![
                    copy(1, (1, 1)),
                    copy(2, (1, 3)),
                    copy(3, (1, 5)),
                    copy(4, (2, 11)),
                    own(21),
                ],
            ),
        ]);
        let expected = [(1, 1), (1, 3), (1, 5), (1, 7), (2, 11), (3, 21)];
        assert_eq!(order, expected);
    }

    /// The later tail's copy past its `through` is not journaled and places nothing.
    #[test]
    fn a_copy_past_through_does_not_place_the_row() {
        let later = vec![copy(1, (1, 7)), copy(2, (1, 3)), copy(4, (1, 5))];
        let order = journaled(vec![(5, vec![own(3), own(5)]), (1, later)]);
        assert_eq!(order, [(1, 3), (1, 5), (1, 7)]);
    }

    /// A delegate's row that the next holder appended anew under its own seq.
    #[test]
    fn a_stream_row_with_two_identities_goes_where_it_ran() {
        let row = |first| BackupTx {
            origin: (7, 1),
            ..own(first)
        };
        let later = vec![copy(1, (1, 2)), copy(2, (1, 6)), row(3)];
        let order = journaled(vec![(6, vec![row(4), own(6)]), (3, later)]);
        assert_eq!(order, [(1, 2), (1, 4), (1, 6), (2, 3)]);
    }

    /// The same, with its second identity among the rows that a third tail lacks.
    #[test]
    fn a_stream_row_with_two_identities_goes_before_what_followed_its_first() {
        let row = |first| BackupTx {
            origin: (7, 1),
            ..own(first)
        };
        let first = (6, vec![row(4), own(5), own(6)]);
        let third = (1, vec![copy(1, (1, 6))]);
        let order = journaled(vec![first, (3, vec![row(3)]), third]);
        assert_eq!(order, [(2, 3), (1, 4), (1, 5), (1, 6)]);
    }
}

#[cfg(test)]
mod replay_destination_tests {
    use super::*;

    /// An entry an operator's drop turned into the placeholder of another node's
    /// row waits for its requester, maybe for good: it is no undecided change of
    /// this node's own any more, and what holds a stream's ops is gone with it.
    #[test]
    fn a_placeholder_is_no_undecided_change() {
        let meta = Meta::open_in_memory().unwrap();
        let rid = Rid {
            node: 7,
            incarnation: 1,
            seq: 1,
        };
        let op = MutateOp::Mkdir {
            parent: 1,
            name: "d".into(),
            ino: 9,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        meta.queue_replay(rid, &op, &LockTag::NONE).unwrap();
        assert!(!meta.stream_causes_shipped());
        let key = meta.pending_replays().unwrap()[0].queue_seq;
        let mut tx = meta.db.write_tx();
        mark_queued_class_tx(&mut tx, &meta, key, RowCommit::ARCHIVE).unwrap();
        let keys = TouchSet::from_op(&op);
        let marked = mark_await_retry_tx(&mut tx, &meta, key, keys, 0, &|_| true).unwrap();
        tx.commit().unwrap();
        assert_eq!(marked, Some(rid), "premise");
        assert!(meta.pending_replays().unwrap()[0].is_await_retry());
        assert_eq!(meta.undecided_replays().unwrap(), 0);
        assert!(meta.stream_causes_shipped());
    }

    /// A destination belongs to the row and the rid it was chosen for.
    #[test]
    fn a_replay_destination_is_its_rows_own() {
        let meta = Meta::open_in_memory().unwrap();
        let rid = |seq| Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        let op = MutateOp::Unlink {
            parent: 1,
            name: "f".into(),
        };
        let refusal = Refusal {
            reason: "refused".into(),
            ts_unix: 7,
        };
        meta.queue_refused_replay(rid(1), &op, refusal.clone())
            .unwrap();
        let seq = meta.pending_replays().unwrap()[0].queue_seq;
        let to = |name: &str| ReplayDestination {
            parent: 5,
            name: name.into(),
            owner: Some((1, 2, 0o600)),
        };
        assert!(!meta.set_replay_destination(seq + 1, &to("gone")).unwrap());
        let kept = || meta.replay_destination(seq).unwrap();
        assert!(meta.set_replay_destination(seq, &to("a/b")).unwrap());
        assert_eq!(kept(), Some(to("a/b")));
        // The row now holds another refused op.
        let replace = |rid| {
            let mut tx = meta.db.write_tx();
            refuse_queued_tx(&mut tx, &meta, seq, rid, op.clone(), refusal.clone(), true).unwrap();
            tx.commit().unwrap();
        };
        replace(rid(1));
        assert_eq!(kept(), None);
        // One left behind by a row of another rid is not read.
        meta.set_replay_destination(seq, &to("a")).unwrap();
        let mut tx = meta.db.write_tx();
        tx.insert(
            &meta.local,
            replay_dest_key(seq),
            postcard::to_allocvec(&(rid(9), to("a"))).unwrap(),
        );
        tx.commit().unwrap();
        assert_eq!(kept(), None);
        meta.set_replay_destination(seq, &to("a")).unwrap();
        meta.forget_replay(seq).unwrap();
        let r = meta.db.read_tx();
        assert!(r.get(&meta.local, replay_dest_key(seq)).unwrap().is_none());
    }
}

#[cfg(test)]
mod rid_of_every_kind_tests {
    use super::*;
    use crate::store::journal;
    use crate::MetaStore;

    /// One record of every kind there is. (Ones decode as names and lists of one
    /// byte: a kind that is added is here by itself.)
    fn every_kind() -> Vec<LogRecord> {
        let ones = |kind: u8| {
            let mut bytes = vec![1; 200];
            bytes[0] = kind;
            postcard::take_from_bytes::<LogRecord>(&bytes).map(|(rec, _)| rec)
        };
        let kinds: Vec<LogRecord> = (0..=127).map_while(|kind| ones(kind).ok()).collect();
        let more = (0..=127).filter(|kind| ones(*kind).is_ok()).count();
        assert_eq!(kinds.len(), more, "a kind that ones are no record of");
        assert!(kinds.len() >= 37, "{}", kinds.len());
        kinds
    }

    fn journaled(rec: &LogRecord) -> Meta {
        journaled_as(1, None, rec)
    }

    /// `rec` journaled in the tenure `epoch` (0: without a lease), or as the
    /// delegate of a generation.
    fn journaled_as(epoch: u64, gen: Option<u64>, rec: &LogRecord) -> Meta {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(3).unwrap();
        meta.set_holder_epoch(epoch);
        let _class = journal::PendingClass::set(RowCommit::LONE);
        if let Some(gen) = gen {
            let op = MutateOp::Records {
                records: vec![rec.clone()],
            };
            let now = constellation_types::clock::Now::same(0);
            let (deps, tag) = Default::default();
            meta.delegate_execute(&op, None, gen, deps, &tag, now)
                .unwrap();
            return meta;
        }
        journal_alone(&meta, rec);
        meta
    }

    /// `rec` journaled as a transaction of its own.
    fn journal_alone(meta: &Meta, rec: &LogRecord) {
        let mut tx = meta.db.write_tx();
        let local = meta.begin_local(&tx).unwrap();
        journal::append_tx(&mut tx, &meta.journal_ks, &meta.local, &meta.completed, rec).unwrap();
        meta.finish_local(&mut tx, local).unwrap();
        tx.commit().unwrap();
    }

    /// The only transaction that `meta` has journaled.
    fn only_row(meta: &Meta) -> Vec<LogRecord> {
        let mut txs = meta.journal_txs_from(1, usize::MAX).unwrap();
        assert_eq!(txs.len(), 1, "{txs:?}");
        txs.remove(0).records
    }

    /// A row has its rid from whoever ran it: a holder, a node without a lease, a
    /// delegate. The root that appends the delegate's row keeps that one.
    #[test]
    fn a_row_has_the_rid_of_whoever_ran_it() {
        let quota = LogRecord::SetQuota {
            max_logical_bytes: Some(10),
        };
        let gen = (1 << 32) | 1;
        for (epoch, gen) in [(1, None), (0, None), (0, Some(gen))] {
            let row = only_row(&journaled_as(epoch, gen, &quota));
            let own = completed_rid(&row).expect("a rid");
            assert_eq!(row, [quota.clone(), LogRecord::Completed { rid: own }]);
            let Some(gen) = gen else { continue };
            let root = Meta::open_in_memory().unwrap();
            root.set_node_prefix(4).unwrap();
            root.set_holder_epoch(1);
            assert!(root
                .apply_delegate_tx(&row, None, gen, 1, Default::default())
                .unwrap());
            assert_eq!(only_row(&root), row);
        }
    }

    /// A row that could run again and has no rid (a damaged one) is named, and
    /// nothing is changed.
    #[test]
    fn a_row_without_a_rid_is_named_and_kept() {
        let quota = LogRecord::SetQuota {
            max_logical_bytes: Some(10),
        };
        let meta = journaled(&quota);
        let mut tx = meta.db.write_tx();
        tx.remove(&meta.journal_ks, journal::seq_key(2));
        tx.commit().unwrap();
        meta.set_holder_epoch(0);
        let error = meta.strand_deposed(9).unwrap_err().to_string();
        assert!(error.contains("journal row 1 "), "{error}");
        assert_eq!(only_row(&meta), [quota]);
        assert!(meta.pending_replays().unwrap().is_empty());
    }

    /// The rids that `meta` queues what it has journaled under.
    fn queued(meta: &Meta) -> Vec<Rid> {
        meta.set_holder_epoch(0);
        meta.strand_deposed(9).unwrap();
        let queued = meta.pending_replays().unwrap();
        queued.into_iter().map(|q| q.rid).collect()
    }

    /// The two lists agree for every type, so nothing that changes something can leave
    /// the journal unqueued and unnamed.
    #[test]
    fn whatever_changes_something_runs_again() {
        for rec in every_kind() {
            assert_eq!(changes_something(&rec), runs_again(&rec), "{rec:?}");
        }
    }

    /// The takeover gate drops an own row that waited for the upload. Only one that some
    /// program asked for counts as given up, not the root's own bookkeeping.
    #[test]
    fn only_a_dropped_change_counts_as_given_up() {
        for rec in every_kind() {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_node_prefix(3).unwrap();
            meta.set_holder_epoch(1);
            {
                let class = RowCommit::group(3, GroupOn::Archive);
                let _class = journal::PendingClass::set(class);
                journal_alone(&meta, &rec);
            }
            meta.set_holder_epoch(0);
            let stranded = meta.strand_for_takeover(2, &[], None).unwrap();
            let counts = (stranded.archive_dropped, stranded.locals);
            let expected = if runs_again(&rec) { (1, 0) } else { (0, 1) };
            assert_eq!(counts, expected, "{rec:?}");
            assert_eq!(stranded.answered_lost, 0, "{rec:?}");
            assert_eq!(meta.journal_len().unwrap(), 0, "{rec:?}");
        }
    }

    /// Whatever can run again has a rid in its row, and runs again by that one; also
    /// at another node that took the row over.
    #[test]
    fn what_can_run_again_says_by_which_rid() {
        for rec in every_kind() {
            let meta = journaled(&rec);
            let txs = meta.journal_txs_from(1, usize::MAX).unwrap();
            let [tx] = &txs[..] else {
                panic!("{rec:?}: {txs:?}");
            };
            let own = match (&rec, completed_rid(&tx.records)) {
                (LogRecord::Completed { .. }, _) => None,
                (_, rid) => rid,
            };
            assert_eq!(own.is_some(), runs_again(&rec), "{rec:?}");
            let next = tx.clone();
            assert_eq!(queued(&meta), Vec::from_iter(own), "{rec:?}");
            if !matches!(rec, LogRecord::SetQuota { .. }) {
                continue;
            }
            let successor = Meta::open_in_memory().unwrap();
            successor.set_node_prefix(4).unwrap();
            successor.set_holder_epoch(2);
            successor.backup_append(1, &[next]).unwrap();
            let tail = TailArgs {
                epoch: 1,
                through: tx.last,
                config_version: 1,
                class: Some(RowCommit::LONE),
            };
            let report = successor.reship_at_takeover(None, Some(tail)).unwrap();
            assert_eq!(report.tail_applied, 1);
            assert_eq!(queued(&successor), Vec::from_iter(own));
        }
    }
}

#[cfg(test)]
mod queued_once_tests {
    use super::*;

    /// A change that is queued again has the content of its last run, and keeps from
    /// the entry what that run does not say: that its client was told, the streams it
    /// was ordered after, that its answer waited for others, and what a truncation cut.
    #[test]
    fn an_entry_keeps_what_the_last_run_does_not_say() {
        let meta = Meta::open_in_memory().unwrap();
        let rid = Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        };
        let op = |run: u8| MutateOp::SetXattr {
            ino: 5,
            name: "user.run".into(),
            value: vec![run],
            mode: 0,
        };
        let streams = |ends: &[(u64, u64)]| {
            let mut streams = Streams::NONE;
            for (gen, idx) in ends {
                assert!(streams.raise(*gen, *idx));
            }
            streams
        };
        let queue = |tx: &mut SingleWriterWriteTx, key, run, deps, acked| {
            let tag = LockTag::NONE;
            enqueue_replay_as_tx(tx, &meta, key, rid, op(run), tag, None, 0, deps, &[], acked)
                .unwrap()
        };
        let mut tx = meta.db.write_tx();
        assert_eq!(queue(&mut tx, 3, 1, streams(&[(7, 4), (8, 1)]), true), 3);
        let mut first = queued_at(&tx, &meta, 3).unwrap().unwrap();
        first.class = RowCommit::ROOT_GROUP;
        first.truncate_base = Some(b"uncut".to_vec());
        put_queued_tx(&mut tx, &meta, 3, &first).unwrap();
        assert_eq!(queue(&mut tx, 9, 2, streams(&[(7, 2), (9, 6)]), false), 3);
        mark_queued_class_tx(&mut tx, &meta, 3, RowCommit::ARCHIVE).unwrap();
        let entry = queued_at(&tx, &meta, 3).unwrap().unwrap();
        assert_eq!(entry.op, op(2));
        assert!(entry.acked);
        assert_eq!(entry.deps, streams(&[(7, 4), (8, 1), (9, 6)]));
        assert_eq!(entry.class, first.class);
        assert_eq!(entry.truncate_base, first.truncate_base);
        tx.commit().unwrap();
        assert_eq!(meta.pending_replays().unwrap().len(), 1);
    }

    /// What is kept of an incomplete copy (the manifest as it was written, and the
    /// missing chunks) outlives a restart, and goes once the copy is deleted.
    /// Fails before: it stayed until another incomplete copy was made.
    #[test]
    fn a_deleted_copy_lets_go_of_its_missing_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let root = constellation_fs_core::types::ROOT_INO;
        let kept = |meta: &Meta| read_copies_with_zeros(&meta.db.read_tx(), meta).unwrap();
        let written = GivenUp {
            manifest: b"written".to_vec(),
            lost: vec![ChunkHash::of(b"gone")],
        };
        {
            let meta = Meta::open(dir.path()).unwrap();
            let copy = crate::MetaStore::create(&meta, root, "copy", 0o644, 0, 0).unwrap();
            let row = postcard::to_allocvec(&(vec![(0u64, 4u64)], &written)).unwrap();
            let mut tx = meta.db.write_tx();
            tx.insert(&meta.local, copy_zeros_key(copy.ino), row);
            tx.commit().unwrap();
        }
        {
            let meta = Meta::open(dir.path()).unwrap();
            assert_eq!(kept(&meta)[0].written, written);
            crate::MetaStore::unlink(&meta, root, "copy").unwrap();
            assert!(meta.copies_with_zeros().unwrap().is_empty());
            for orphan in crate::MetaStore::orphans(&meta).unwrap() {
                crate::MetaStore::reap_orphan(&meta, orphan).unwrap();
            }
        }
        let meta = Meta::open(dir.path()).unwrap();
        assert!(kept(&meta).is_empty());
    }
}
