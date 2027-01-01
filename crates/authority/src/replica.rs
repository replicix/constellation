//! The core's port to the local metadata replica.
//!
//! Every method is a synchronous local call (a fjall read or write
//! transaction, sub-millisecond) and none of them can wait on anything the
//! core, a peer or S3 holds — that is the property that lets the core call
//! them from inside `handle` with no await between a decision and the
//! write it guards (the atomicity `dispatch_forward` needed between its
//! view check and its journal write). Production implements it for
//! [`constellation_meta::Meta`] (below); the model-checking stretch goal
//! (plan 30 M5) can implement it over an in-memory directory bitmap.
//!
//! The method set is exactly what the decision logic touches, and nothing
//! else in `Meta` is reachable from the core.

use crate::core::HoldRecord;
use crate::ids::{Epoch, NodeId, Now, Seq, WaitMs};
use constellation_fs_core::Ino;
use constellation_meta::delegation::{DelegationTable, Ownership};
use constellation_meta::locks::LockTag;
use constellation_meta::{
    execute_tagged, BackupRole, BackupTx, CompletedOutcome, DelegateTx, FaultRow, FloorPins,
    FwdKind, HintInstall, InboxAck, JournalBatch, JournalPos, KeySet, LogRecord, Meta, MetaError,
    MetaStore, MutateOp, Position, ReadDelegations, Rid, ShadowInstall, Stranded, StrandedOp,
    TouchSet,
};
use constellation_types::{Code, LeaseBody};

/// The `local` key of the epoch hold record (FX-5). A new name: the keys
/// the earlier format used (`epoch_hold`, `epoch_hold_ended`) are never
/// read again, so no value of theirs can make the record unreadable.
const EPOCH_HOLD_RECORD_KEY: &str = "epoch_hold_rec";

/// Test switches for the hold record's two methods (per thread).
#[cfg(test)]
pub(crate) mod hold_faults {
    use std::cell::Cell;
    thread_local! {
        /// `epoch_hold_record` fails.
        pub(crate) static READ: Cell<bool> = const { Cell::new(false) };
        /// `persist_epoch_hold_record` fails.
        pub(crate) static WRITE: Cell<bool> = const { Cell::new(false) };
        /// `persist_epoch_hold_record` sets the value and then fails (the
        /// sync after the set failed): the store has what the caller was
        /// told did not happen. One shot: it turns `WRITE` on.
        pub(crate) static WRITE_LANDS: Cell<bool> = const { Cell::new(false) };
        /// Runs in the next `persist_epoch_hold_record`: what the FUSE fast path's
        /// thread writes meanwhile.
        pub(crate) static MEANWHILE: Cell<Option<fn(&constellation_meta::Meta)>> =
            const { Cell::new(None) };
        /// The same in the next `journal_is_empty`, after it looked.
        pub(crate) static AFTER_A_LOOK: Cell<Option<fn(&constellation_meta::Meta)>> =
            const { Cell::new(None) };
        /// The same in the next `journal_is_empty_for_good`, after it looked.
        pub(crate) static AFTER_THE_LAST_LOOK: Cell<Option<fn(&constellation_meta::Meta)>> =
            const { Cell::new(None) };
        /// The same in the next `set_durable`, after it published.
        pub(crate) static AFTER_DURABLE: Cell<Option<fn(&constellation_meta::Meta)>> =
            const { Cell::new(None) };
        /// The same in the next `set_holder_epoch` of a tenure, after it.
        pub(crate) static AFTER_A_TENURE: Cell<Option<fn(&constellation_meta::Meta)>> =
            const { Cell::new(None) };
        /// `takeover_gate_pending` fails (unreadable).
        pub(crate) static GATE_READ: Cell<bool> = const { Cell::new(false) };
        /// `persist_takeover_gate_pending` fails.
        pub(crate) static GATE_WRITE: Cell<bool> = const { Cell::new(false) };
    }
}

/// Brehold: the durable fact "this node's takeover gate has not completed"
/// ([`Replica::takeover_gate_pending`]): the lease epoch of the claim, and
/// the epoch of the predecessor's backup tail its gate was to re-ship (what a
/// re-claim after a fenced hold must name again, `Core::acquire_won`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GateFact {
    pub epoch: Epoch,
    pub tail: Option<Epoch>,
}

/// What applying a foreign segment did (`Meta::apply_segment`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Applied {
    pub stranded: Stranded,
    pub skipped: usize,
    pub retired: usize,
    pub inserted_before_local: bool,
    /// Plan 43 C1-4: what the segment did to this node's member copies.
    pub member: constellation_meta::MemberOutcome,
}

/// The value of `local["lease_released"]` for `released` (empty: cleared).
/// The one format, for the replica's own write and the driver's off-core
/// one (`Action::PersistReleaseRecord`).
pub fn release_record_value(released: Option<(Epoch, i64)>) -> String {
    released
        .map(|(e, x)| format!("{e}:{x}"))
        .unwrap_or_default()
}

/// The value of `local["takeover_gate_pending"]` (empty: none).
fn gate_fact_value(fact: Option<GateFact>) -> String {
    match fact {
        None => String::new(),
        Some(GateFact { epoch, tail: None }) => epoch.to_string(),
        Some(GateFact {
            epoch,
            tail: Some(t),
        }) => format!("{epoch}:{t}"),
    }
}

/// The fact that `local[key]` holds, as [`gate_fact_value`] wrote it.
fn read_gate_fact(meta: &Meta, key: &str) -> Result<Option<GateFact>, MetaError> {
    let Some(v) = Meta::kv_get(meta, key)?.filter(|v| !v.is_empty()) else {
        return Ok(None);
    };
    let bad = || MetaError::Invalid(format!("{key} is not a fact: {v:?}"));
    let (epoch, tail) = match v.split_once(':') {
        Some((e, t)) => (e, Some(t)),
        None => (v.as_str(), None),
    };
    let tail = tail.map(|t| t.parse().map_err(|_| bad())).transpose()?;
    Ok(Some(GateFact {
        epoch: epoch.parse().map_err(|_| bad())?,
        tail,
    }))
}

pub trait Replica {
    // ---- executing ops (holder side, local fast path, lease path) ----

    /// Validate and journal `op` under `rid` (`execute_mutate`). Plan 30
    /// §M14 phase 2: refused with `MetaError::LockLapsed`, executing
    /// nothing, when a grant the fencing token `tag` names is no longer
    /// live at `now` (`execute_tagged`).
    fn execute(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        tag: &LockTag,
        now: Now,
    ) -> Result<Vec<LogRecord>, MetaError>;
    /// The records a same-tenure execution of `rid` produced, if still
    /// held (`Meta::recent_outcome`).
    fn recent_outcome(&self, rid: Rid) -> Option<Vec<LogRecord>>;
    /// [`Self::effects_installed`] of one op, and an error if that cannot
    /// be read.
    fn effect_here(&self, rid: Rid) -> Result<bool, MetaError>;
    fn remember_outcome(&self, rid: Rid, records: &[LogRecord]);
    /// ADR-88 (DF0): the floor and pins a forward of `(node, incarnation)`
    /// carried (`Meta::note_requester_floor`): kept as the seen floor, and
    /// the outcomes in `recent` of rids it kills are dropped.
    fn note_requester_floor(&self, node: u64, incarnation: u32, fp: FloorPins);
    /// ADR-88 (DF0): journals `RequesterFloor` for `(node, incarnation)`
    /// (`Meta::journal_requester_floor`).
    fn journal_requester_floor(
        &self,
        node: u64,
        incarnation: u32,
        fp: &FloorPins,
    ) -> Result<(), MetaError>;
    /// ADR-88 (DF0): whether `rid` is at or below its requester's floor
    /// and not pinned (`Meta::rid_is_dead`): nothing of it can run. A read
    /// error is no answer (the caller holds the copy).
    fn rid_is_dead(&self, rid: Rid) -> Result<bool, MetaError>;
    /// ADR-88: journals that `rid` was refused because its outcome may have
    /// been trimmed (`Meta::journal_unvouched`), which is no outcome of it.
    fn journal_unvouched(&self, rid: Rid) -> Result<(), MetaError>;
    /// [`Self::journal_unvouched`] as the next transaction of stream `gen`.
    fn delegate_unvouched(&self, rid: Rid, gen: u64) -> Result<(), MetaError>;
    /// Whether a row says so of `rid`, in the log or in this journal.
    fn unvouched(&self, rid: Rid) -> Result<bool, MetaError>;
    /// Whether the log says so of `rid` up to where this replica has it
    /// (`Meta::unvouched_in_log`).
    fn unvouched_in_log(&self, rid: Rid) -> Result<bool, MetaError>;
    /// The log position `rid` completed at, if this replica has applied
    /// (or journaled) its completion.
    fn completed_position(&self, rid: Rid) -> Result<Option<Seq>, MetaError>;
    /// M13: what the log says about `rid` — executed, or refused with an
    /// code (an inbox refusal is an outcome too).
    fn completed_outcome(&self, rid: Rid) -> Result<Option<CompletedOutcome>, MetaError>;
    /// ADR-87: [`Self::completed_outcome`] with the row's position, in one
    /// read (`Meta::completed_entry`): 0 is the log's, anything else a
    /// journal seq of this node's own.
    fn completed_entry(&self, rid: Rid) -> Result<Option<(CompletedOutcome, u64)>, MetaError>;
    /// ADR-87: the writes other sequencers answered this node for whose
    /// outcome the log does not carry yet (`Meta::forwarded_awaiting_log`).
    fn forwarded_awaiting_log(&self) -> Result<Vec<(Rid, FwdKind)>, MetaError>;
    /// ADR-88: brings `known`, the seqs of `(node, incarnation)` this replica
    /// may still replay by rid, up to now (`Meta::refresh_replayable`).
    fn refresh_replayable(
        &self,
        node: NodeId,
        incarnation: u32,
        known: &mut constellation_meta::Replayable,
    ) -> Result<(), MetaError>;
    /// ADR-87: a replay of an acknowledged write settled refused or as a
    /// conflict copy (`Meta::note_fwd_diverged`).
    fn note_fwd_diverged(&self, rid: Rid, inos: &[Ino]) -> Result<(), MetaError>;
    /// The files `inos` lost an acknowledged change: whoever has one open hears of
    /// it at its next `fsync` or close, once, in every `--fsync-mode`.
    fn note_error_on_open_files(&self, inos: &[Ino]);
    /// ADR-87: take the first unreported divergence naming `ino` or one of
    /// `rids` (`Meta::take_fwd_diverged`).
    fn take_fwd_diverged(&self, ino: Option<Ino>, rids: &[Rid]) -> Result<Option<Rid>, MetaError>;
    /// Whether `rid`'s outcome row came from an applied segment, not this
    /// node's journal (`Meta::outcome_from_log`).
    fn outcome_from_log(&self, rid: Rid) -> bool;
    /// [`Self::outcome_from_log`] for a caller that can answer in doubt.
    fn try_outcome_from_log(&self, rid: Rid) -> Result<bool, MetaError>;
    /// Plan 43 C2 (D6): the unshipped journal transaction behind `rid`'s
    /// outcome row (`Meta::outcome_row`).
    fn outcome_row(&self, rid: Rid) -> Option<constellation_meta::OutcomeRow>;
    /// [`Self::outcome_row`] for a caller that can hold or refuse on an error.
    fn try_outcome_row(
        &self,
        rid: Rid,
    ) -> Result<Option<constellation_meta::OutcomeRow>, MetaError>;
    /// The entry behind an `EEXIST` refusal (`MutateOutcome::Exists`).
    fn entry_as_record(&self, parent: Ino, name: &str) -> Option<LogRecord>;
    fn manifest(&self, ino: Ino) -> Option<Vec<u8>>;
    /// The inode `parent/name` names here, for the requester-side
    /// ordering gate's conflict keys (`forward::conflict_keys`).
    fn lookup_ino(&self, parent: Ino, name: &str) -> Option<Ino>;
    /// The non-directory inodes with more than one name here that `op`
    /// takes a name of away (an unlink, a rename's or an exchange's
    /// names): what the op changes beyond the names it carries
    /// (`Core::reply_base`).
    fn linked_victims(&self, op: &MutateOp) -> Vec<Ino>;
    /// The end of a core step, before its actions leave ([`Meta::end_step`]).
    fn end_step(&self, step: constellation_meta::StepWaits);
    /// The bound of a wait for a failed ownership read outside a core step
    /// ([`Meta::set_ownership_wait`]).
    fn set_ownership_wait(&self, limit: std::time::Duration);
    /// The first `limit` names of `ino`, in key order, while the delegation
    /// table is not empty (`Meta::names_of_ino`), with whether they are all
    /// of them ([`constellation_meta::NamePrefix`]): the keys of an op that
    /// removes an inode's primary name include the next name's
    /// (`TouchSet::from_op_in_names`, which reads only as many names as its
    /// outcome needs).
    fn names_of_ino(&self, ino: Ino, limit: usize) -> constellation_meta::NamePrefix;
    /// Whether the unshipped journal (this tenure) touched any of `keys`
    /// (the stale-base rule on forward replies, `Meta::unshipped_overlaps`).
    fn unshipped_overlaps(&self, keys: &TouchSet) -> bool;
    /// Whether outstanding speculation that is not this node's own
    /// journal (a streamed transaction, a shadow, a hint) touches any of
    /// `keys`: state this replica holds ahead of its applied log, which a
    /// forward reply's `base` cannot name (`Meta::speculation_touches`).
    fn speculation_touches(&self, keys: &TouchSet) -> bool;

    // ---- M13: the inbox on the holder ----

    /// The position watermark: an earlier tenure already answered this
    /// op of this requester's batch.
    fn inbox_ack_covers(&self, ack: InboxAck) -> Result<bool, MetaError>;
    /// Record the position of an op answered by dedup, without a row of
    /// its own.
    /// (`Meta::journal_inbox_ack`: `op` is the op at the position.)
    fn journal_inbox_ack(&self, ack: InboxAck, op: Option<&MutateOp>) -> Result<(), MetaError>;
    /// Execute an inbox op with its position acked in the same
    /// transaction (`Meta::pending_inbox_ack` + `execute_mutate`).
    fn execute_inbox(
        &self,
        ack: InboxAck,
        op: &MutateOp,
        rid: Rid,
        tag: &LockTag,
        now: Now,
    ) -> Result<Vec<LogRecord>, MetaError>;
    /// Journal a refusal (`Refused { rid, code }`) with its position.
    fn journal_inbox_refusal(
        &self,
        rid: Rid,
        code: Code,
        ack: InboxAck,
        op: Option<&MutateOp>,
    ) -> Result<(), MetaError>;
    /// Plan 30 §M9: journal a forwarded op's definitive refusal by rid
    /// (`Meta::journal_refusal`), so every later execution of the rid
    /// dedups to the same code.
    /// `op`: the refused op, whose observed keys keep the refusal behind
    /// a deferred transaction they depend on (`JournalTx::observed`).
    fn journal_refusal(&self, rid: Rid, code: Code, op: Option<&MutateOp>)
        -> Result<(), MetaError>;
    /// ADR-58 C3: whether the ship plan holds `rid`'s transaction for a
    /// chunk that exists nowhere, or defers it behind another node's pending
    /// upload (`Meta::rid_behind_lost_chunk`; a wait for this node's own
    /// upload does not count).
    fn rid_behind_lost_chunk(&self, rid: Rid) -> bool;
    /// For such a row that is only deferred: the nodes still to upload what
    /// it waits for (`Meta::rid_pending_uploaders`).
    fn rid_pending_uploaders(&self, rid: Rid) -> Option<std::collections::BTreeSet<u64>>;
    /// ADR-58 C5 / FX-3: whether the apply of a drop decided and not yet
    /// applied ends the hold `rid_behind_lost_chunk` reports
    /// (`Meta::rid_released_by_decided_drop`).
    fn rid_released_by_decided_drop(&self, rid: Rid) -> bool;
    /// The journal seq the next row lands at, and the highest shipped.
    fn journal_next_seq(&self) -> Result<u64, MetaError>;
    fn journal_acked_seq(&self) -> Result<u64, MetaError>;
    /// Whether a row at or below journal seq `upto` is still in the
    /// journal (unshipped or held back): `Control::Barrier`'s test.
    fn journal_unshipped_through(&self, upto: u64) -> Result<bool, MetaError>;
    /// ADR-55: an upper bound of the journal seq of the latest row that is
    /// not a delegate-stream row (the root's own).
    fn journal_root_bound(&self) -> u64;
    /// ADR-55 (R-H): the rows that are not delegate-stream rows, still in
    /// the journal, starting at or below `upto` (the root's own rows a
    /// deposition would roll back): each one's first journal seq and the
    /// keys its records touch or it observed (a refusal's op's keys).
    fn journal_root_rows_through(
        &self,
        upto: u64,
    ) -> Result<Vec<(u64, constellation_meta::TouchSet)>, MetaError>;
    /// The keys of the transactions, of any stream, that start at `firsts`
    /// (`Meta::journal_rows_at`).
    fn journal_rows_at(
        &self,
        firsts: &std::collections::BTreeSet<u64>,
    ) -> Result<Vec<(u64, constellation_meta::TouchSet)>, MetaError>;
    /// The first journal seq of each unshipped transaction the ship plan
    /// holds or defers now (`Meta::journal_held_back`): what a later row may
    /// ship ahead of.
    fn journal_held_back(&self) -> Result<std::collections::BTreeSet<u64>, MetaError>;
    /// Whether a grant would wait for the end of a delegation in the ship plan
    /// (`Meta::delegation_end_held_back`).
    fn delegation_end_held_back(&self) -> Result<bool, MetaError>;

    // ---- speculation (requester side) ----

    /// Install an accepted forward's records ahead of the log. `false`
    /// when not installed: the rid is already completed here, or this
    /// node now holds a higher epoch and queued the op for replay.
    ///
    /// Plan 43 C1-4: `committed` is the reply's own word that the holder's
    /// group (or the archive) held the row when it answered: such a shadow
    /// survives a takeover of its epoch and retires by the successor's
    /// re-ship.
    ///
    /// Plan 46 M0.2 (R7): `non_stealable`: the answer was a non-stealable
    /// sequencer's (a designee or a sticky holder), uncommitted by
    /// design: the shadow is not stranded by an epoch, and retires by the
    /// rid's outcome from the log.
    #[allow(clippy::too_many_arguments)]
    fn install_shadow(
        &self,
        rid: Rid,
        epoch: Epoch,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
        answer: (bool, Option<i64>),
    ) -> Result<ShadowInstall, MetaError>;
    /// The pre-S3 stream installed `rid`'s transaction here already:
    /// adopt it as this node's own op (`Meta::adopt_streamed`).
    fn adopt_streamed(&self, rid: Rid, op: &MutateOp, tag: &LockTag) -> Result<bool, MetaError>;
    /// Install the entry behind `rid`'s `Exists` refusal ahead of the
    /// log; it retires once the applied log reaches `at`, the reply's
    /// position. [`HintInstall::Redundant`]: this replica already has the
    /// refusal (applied, or streamed ahead of the log with whatever the
    /// holder streamed after it); [`HintInstall::Unapplied`]: the entry's
    /// records skip here.
    fn install_hint(
        &self,
        rid: Rid,
        records: &[LogRecord],
        at: Position,
        epoch: Epoch,
        gen: u64,
        committed: bool,
    ) -> Result<HintInstall, MetaError>;
    fn has_outstanding_speculation(&self) -> bool;
    /// Roll back every speculative entry accepted below `epoch` and
    /// queue its op for replay.
    fn strand_below_epoch(&self, epoch: Epoch) -> Result<Stranded, MetaError>;
    /// A deposition's strand (plan 46 M1.2 step 7, `Meta::strand_deposed`):
    /// [`Self::strand_below_epoch`], and the delegates' rows this node
    /// appended as the root are kept as a member copy of their generation
    /// instead of being rebuilt and replayed.
    fn strand_deposed(&self, floor: Epoch, own_stream: bool) -> Result<Stranded, MetaError>;
    /// A node without the lease that learns a newer tenure began
    /// (`Meta::strand_appended_below`): the delegates' rows it appended as an
    /// older tenure's root and never shipped are kept as member copies and
    /// leave the log index.
    fn strand_appended_below(&self, floor: Epoch) -> Result<Stranded, MetaError>;
    /// Unshipped journal rows without before-images (`Meta::uncaptured_tx_count`):
    /// the only rows a strand cannot roll back.
    fn uncaptured_tx_count(&self) -> Result<u64, MetaError>;
    /// The takeover gate's re-ship, in one store transaction (plan 46 M1.2
    /// step 5, `Meta::reship_at_takeover`): the strand
    /// ([`Self::strand_below_epoch`] plus this node's own transactions as the
    /// delegate of `own_gens`, `Meta::strand_for_takeover`; `abandoned`: the
    /// epoch of a group the operator gave up, whose committed entries strand
    /// and replay too, plan 43 C1-4; `carried`: the rids of the delegate rows
    /// the tail carries; `proof`: what this claim's marker proves the log
    /// will never grant, ADR-43's orphan rule, which the claimant runs here
    /// because it never applies its own marker as a segment) and the
    /// predecessor's sealed tail, verbatim, then its move into a member copy
    /// and its clear. `MetaError::TailDiverged`: a tail record does not
    /// apply; nothing changed.
    fn reship_at_takeover(
        &self,
        strand: Option<constellation_meta::StrandArgs<'_>>,
        tail: Option<constellation_meta::TailArgs>,
    ) -> Result<constellation_meta::ReshipReport, MetaError>;
    /// [`Self::reship_at_takeover`] for the tails of several epochs,
    /// ascending (ADR-51), in the one store transaction.
    fn reship_epochs_at_takeover(
        &self,
        strand: Option<constellation_meta::StrandArgs<'_>>,
        tails: &[constellation_meta::TailArgs],
    ) -> Result<constellation_meta::ReshipReport, MetaError>;
    /// The pre-S3 stream installed the holder's journal through `pos`
    /// (`SessionState::note_streamed`).
    fn note_streamed(&self, pos: JournalPos);
    /// Streamed speculation may have been rolled back
    /// (`SessionState::clear_streamed`).
    fn clear_streamed(&self);
    /// The root ended `gen` itself: strand its own shadows and hints of
    /// it (`Meta::strand_recalled_speculation`).
    fn strand_recalled_speculation(&self, gen: u64) -> Result<Stranded, MetaError>;
    /// Whether `deps` names a transaction of a generation that ended below
    /// it (`SessionState::deps_lost`).
    fn deps_lost(&self, deps: &Position) -> bool;
    /// The log's cut of voided generation `gen` (`SessionState::note_void_cut`).
    fn note_void_cut(&self, gen: u64, cut: u64);
    /// The cut of `gen` as this replica knows it, `None` while it is not
    /// voided here (`SessionState::void_cut`).
    fn void_cut(&self, gen: u64) -> Option<u64>;
    fn pending_replays(&self) -> Result<Vec<StrandedOp>, MetaError>;
    /// Plan 46 M0.2 review (R7): strand the shadows of non-stealable
    /// answers installed before `before_ms` (wall): the owner's row has not
    /// reached the log in the bound, so it may never (its journal lost, the
    /// node retired). Rolled back and queued for replay like any strand.
    fn strand_stale_shadows(&self, before_ms: i64) -> Result<Stranded, MetaError>;
    /// `constellation repair drop-held` (`Meta::drop_held_knowing`);
    /// `unanswered(rid)`: the core knows the answer of `rid` has not left;
    /// `live_ops(hash)`: the ops in flight here whose manifest of `ino`
    /// names `hash`; `sessions`: what the engine's write sessions name;
    /// `seen`: what was looked at before.
    #[allow(clippy::too_many_arguments)]
    fn drop_held(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: &constellation_meta::DropPreview,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        sequencer: bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError>;
    /// ADR-59 part B (D1, a stream holder's drop): `drop_held` decided by
    /// the holder of the stream the held rows are rows of (`holds(gen)`);
    /// `remote` is `--remote`'s.
    #[allow(clippy::too_many_arguments)]
    fn drop_held_in_stream(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: &constellation_meta::DropPreview,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        holds: &dyn Fn(u64) -> bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError>;
    /// Whether a drop of `ino` is decided and not applied (`Some`), and if it
    /// is a stream holder's, its record's stream position.
    fn drop_plan_of(&self, ino: Ino) -> Result<Option<Option<(u64, u64)>>, MetaError>;
    /// Whether this node decided a drop as the holder of stream `gen` that is
    /// not applied yet.
    fn stream_drop_pending(&self, gen: u64) -> bool;
    /// ADR-59 part B (D4): the effect of the drop `drop_held` decided for
    /// `ino`, run when the log carries its record.
    fn drop_held_apply(
        &self,
        ino: Ino,
        now_unix: i64,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        sequencer: bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError>;
    /// ADR-59 part B (D2): a segment of this node's own that carries a
    /// `DropHeld` and matches no journal row is the record in the log all the
    /// same (a deposition stranded its row after the PUT): what the ack of
    /// the row would have done is done from the record. Whether `records` was
    /// such a segment.
    fn own_drop_segment(
        &self,
        epoch: Epoch,
        records: &[LogRecord],
        rows: &[u64],
    ) -> Result<bool, MetaError>;
    /// The decided drop of `ino` never happened (its record is fenced).
    fn drop_held_cancel(&self, ino: Ino) -> Result<(), MetaError>;
    /// Drops decided and not applied: `(inode, journal seq of the record,
    /// epoch it was journaled under)`.
    fn drop_plans(&self) -> Result<Vec<(Ino, u64, u64, bool)>, MetaError>;
    /// [`Self::drop_plans`] for the start, which has nobody to refuse.
    fn drop_plans_known(&self) -> Vec<(Ino, u64, u64, bool)>;
    /// Whether the decided drop of `ino` has its record shipped from this
    /// node (persisted by the acknowledgement of its row).
    fn drop_plan_shipped(&self, ino: Ino) -> Result<bool, MetaError>;
    /// ADR-59 part B (D3): whether a drop decided here and not yet applied
    /// names `rid` (its row is rolled back, or its queued replay refused, at
    /// the apply): an answer resting on the row waits for the apply or the
    /// fence.
    fn drop_plan_names_rid(&self, rid: Rid) -> bool;
    /// The replay queue decoded once per generation of the queue, with
    /// each entry's keys (`Meta::queue_snapshot`): what the park rules ask.
    fn queue_snapshot(
        &self,
    ) -> Result<std::sync::Arc<constellation_meta::QueueSnapshot>, MetaError>;
    fn forget_replay(&self, queue_seq: u64) -> Result<(), MetaError>;
    /// The entry was accepted: `false` if it stays ([`Meta::forget_accepted_replay`]).
    fn forget_accepted_replay(&self, queue_seq: u64) -> Result<bool, MetaError>;
    /// `dropped`: an operator dropped the write (`Meta::mark_replay_refused`).
    fn mark_replay_refused(
        &self,
        queue_seq: u64,
        reason: String,
        dropped: bool,
    ) -> Result<(), MetaError>;
    /// ADR-88: keep a queued replay aside (`Meta::set_replay_aside`).
    fn set_replay_aside(&self, queue_seq: u64, reason: String) -> Result<(), MetaError>;
    /// What a person has to know of a late change that is not run
    /// (`Meta::late_replay_text`).
    fn late_replay_text(
        &self,
        queued: &constellation_meta::StrandedOp,
    ) -> Result<String, MetaError>;
    /// The same of one refused when it ran again (`Meta::not_carried_out_text`).
    fn not_carried_out_text(
        &self,
        queued: &constellation_meta::StrandedOp,
        why: &str,
    ) -> Result<String, MetaError>;
    /// `Meta::replay_stream`.
    fn replay_stream(&self, queued: &constellation_meta::StrandedOp) -> Result<u64, MetaError>;
    /// `Meta::replay_may_run_here`.
    fn replay_may_run_here(
        &self,
        queued: &constellation_meta::StrandedOp,
        at: Option<Epoch>,
    ) -> Result<bool, MetaError>;
    /// `Meta::last_own_epoch`.
    fn last_own_epoch(&self) -> Result<Epoch, MetaError>;
    /// `Meta::note_own_claim`.
    fn note_own_claim(
        &self,
        epoch: Epoch,
        replaced: Option<(Epoch, bool)>,
    ) -> Result<(), MetaError>;
    /// `Meta::note_hold_moves`.
    fn note_hold_moves(&self, at: Epoch) -> Result<(), MetaError>;
    /// Plan 30 §M9: a queued replay of an op this node executed but never
    /// acknowledged: refused, it is forgotten, not copied.
    fn mark_replay_unacked(&self, queue_seq: u64) -> Result<(), MetaError>;

    // ---- the journal and the applied position (ship / tail) ----

    fn applied_seq(&self) -> Result<Seq, MetaError>;
    /// [`Self::applied_seq`] where nothing can be refused: a cursor or a
    /// grant's floor set from 0 would apply the log again, or serve below it.
    fn applied_seq_known(&self) -> Seq;
    /// The highest epoch of a segment this replica applied or shipped (the
    /// epoch of its recorded applied journal position, `KV_APPLIED_POS`;
    /// a fenced segment does not move it), 0 when none is recorded. The
    /// fencing floor a core starts from (plan 43 §11 Q20 (h)): "applied,
    /// unfenced" means the same after a restart or a rebuild as for a
    /// replica that tailed every segment.
    fn applied_epoch(&self) -> Epoch;
    /// Plan 43 C1-4: row `jseq` of `epoch`'s tenure is in the log this
    /// replica applied (`SessionState::row_in_log`).
    fn row_in_log(&self, epoch: Epoch, jseq: u64) -> bool;
    /// ADR-59 part B (D2): the change of `row`, of `epoch`'s journal, was taken
    /// out by a `DropHeld` this replica applied from the log: it never lands.
    fn row_dropped(&self, epoch: Epoch, row: &BackupTx) -> Result<bool, MetaError>;
    /// The numbers of the transaction with number `seq` of `epoch`'s journal that a
    /// `DropHeld` of the log took out: the log lacks nothing there.
    fn dropped_span(&self, epoch: Epoch, seq: u64) -> Result<Option<(u64, u64)>, MetaError>;
    /// W6: `seq` of `epoch`'s journal lies in the extent of a transaction an
    /// applied segment of the log re-shipped (`TailOf { jseq..=last }`).
    fn log_names_seq(&self, epoch: Epoch, seq: u64) -> Result<bool, MetaError>;
    /// The log is proved to carry `epoch`'s journal through `through`
    /// (`Meta::log_carries_through`).
    fn log_carries_through(&self, epoch: Epoch, through: u64) -> Result<bool, MetaError>;
    /// The stored backup tail of `epoch` has a row that the log does not
    /// carry (`Meta::tail_owed`).
    fn tail_owed(&self, epoch: Epoch) -> Result<bool, MetaError>;
    /// The journal seq of epoch `epoch`'s tenure this replica has applied
    /// the log through (0: none, or the log's last applied segment is of
    /// another epoch).
    fn applied_jseq_of(&self, epoch: Epoch) -> Result<u64, MetaError>;
    /// What this replica has is on the disk when it returns (`Meta::sync`).
    fn sync(&self) -> Result<(), MetaError>;
    fn journal_len(&self) -> Result<u64, MetaError>;
    /// One seek, where `journal_len` walks the backlog (`MetaStore::journal_is_empty`).
    fn journal_is_empty(&self) -> Result<bool, MetaError>;
    /// The same for good: only after `set_holder_epoch(0)` (`Meta::journal_is_empty_for_good`).
    fn journal_is_empty_for_good(&self) -> Result<bool, MetaError>;
    /// What the last ship plan held back or deferred (`Meta::held_summary`).
    fn held_summary(&self) -> constellation_meta::HeldSummary;
    /// The next unshipped journal rows, whole transactions only, at most
    /// `max` rows (plan 30 §M3b: an op's records and its `Completed`
    /// never split; M4: transactions held back behind an unrecoverable
    /// chunk are skipped).
    fn take_journal(&self, max: usize) -> Result<JournalBatch, MetaError>;
    /// The longest prefix of `batch` of at most `want` rows that ends on
    /// a transaction boundary (or the whole first transaction when even
    /// that is over `want`).
    fn whole_tx_prefix(&self, batch: &JournalBatch, want: usize) -> Result<usize, MetaError>;
    /// Own-segment recovery: if the journal head (or, with held-back
    /// transactions, a subsequence of whole transactions) equals
    /// `records` (atime rows aside), the journal seqs it covers; `None`
    /// otherwise.
    fn journal_head_matching(&self, records: &[LogRecord]) -> Result<Option<Vec<u64>>, MetaError>;
    /// The rows `seqs` shipped in segment `at`: delete them, advance the
    /// applied position (plan 30 §M6: to the journal position of `segment`, its
    /// `(epoch, through)`, given with its records), retire their speculation.
    /// `origins` are those of `seqs` (`journal_origins`), already read by
    /// the caller: once `applied_seq` covers segment `at`, the log carries
    /// them (ADR-69, `SessionState::shipped`).
    fn ack_journal(
        &self,
        seqs: &[u64],
        origins: &[(u64, u64)],
        at: Seq,
        segment: Option<(JournalPos, &[LogRecord])>,
    ) -> Result<(), MetaError>;
    /// The marker of this node's claim, `records`, is segment `at`, which
    /// brings the log to `pos` (`Meta::ack_own_marker`).
    fn ack_own_marker(
        &self,
        at: Seq,
        pos: JournalPos,
        records: &[LogRecord],
    ) -> Result<(), MetaError>;
    /// Apply a foreign segment: strand what its epoch supersedes, apply,
    /// retire (plan 30 §M9: the streamed transactions `rows` confirm
    /// too), advance the applied position (to `(epoch, through)` too).
    fn apply_segment(
        &self,
        seq: Seq,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
    ) -> Result<Applied, MetaError> {
        self.apply_shipped(false, seq, epoch, through, rows, origins, records)
    }
    /// [`Self::apply_segment`]. `own`: this node shipped the segment, and a deposition took rows
    /// of it back out of the journal (`Meta::apply_shipped_rows`).
    #[allow(clippy::too_many_arguments)]
    fn apply_shipped(
        &self,
        own: bool,
        seq: Seq,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
    ) -> Result<Applied, MetaError>;
    /// A fenced segment (older epoch): advance the position past it
    /// without applying.
    fn skip_segment(&self, seq: Seq) -> Result<(), MetaError>;

    // ---- plan 30 §M11: delegated sub-sequencers ----

    /// The live delegation table as this replica knows it.
    fn delegation_table(&self) -> DelegationTable;
    /// Plan 43 C2: generation `gen`'s configuration as this replica's table
    /// records it (`None`: no `DelegateNodeGroup` record applied: the group is the
    /// delegate and the root). `Err`: the table could not be read, which
    /// is not "no record": the caller keeps what it knew.
    fn deleg_group(
        &self,
        gen: u64,
    ) -> Result<Option<constellation_meta::delegation::NodeGroupRow>, MetaError>;
    /// WP6.3 (ADR-61): every node's latest `NodeLeaving` row on this replica.
    /// `Err`: the rows could not be read; a caller that gates a grant on them
    /// refuses it.
    fn deleg_leaves(
        &self,
    ) -> Result<std::collections::BTreeMap<u64, constellation_meta::delegation::LeaveRow>, MetaError>;
    /// Who executes an op touching `keys` (an ancestor walk on this
    /// replica's table; `Root` at once when the table is empty).
    fn resolve_ownership(&self, keys: &TouchSet) -> Ownership;
    /// Execute `op` here as the delegate of `gen` (journaled with the
    /// generation's next stream index and `deps`).
    fn delegate_execute(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        gen: u64,
        deps: Position,
        tag: &LockTag,
        now: Now,
    ) -> Result<(Vec<LogRecord>, u64), MetaError>;
    /// Plan 46 M1.2 step 10: the delegate journals its release of subtrees
    /// (`SubtreeReleased` rows, or one `StreamReleased`) as the next
    /// transaction of its stream; returns its index.
    fn delegate_release(
        &self,
        records: &[LogRecord],
        gen: u64,
        deps: Position,
    ) -> Result<u64, MetaError>;
    /// Plan 46 M1.3 step 15b (ADR-64): the delegate of `gen` journals its
    /// `ReleaseCut` for `dirs` (after stream index `at`) as the next
    /// transaction of its stream and, in the same transaction, drops them
    /// from its own view of the table. `node` is the holder's id. Returns
    /// the stream index. `NotAdmitted` on a generation the takeover gate
    /// ended.
    fn delegate_cut(
        &self,
        node: u64,
        gen: u64,
        dirs: &[Ino],
        at: u64,
        deps: Position,
    ) -> Result<u64, MetaError>;
    /// ADR-64: whether a settle on `keys` is answered at a cut, on this
    /// replica's view of the table.
    fn settle_at_cut(&self, keys: &TouchSet) -> bool;
    /// ADR-64: the subtrees this node's own stream `gen` cut and has not
    /// released (node-local; empty for none).
    fn own_cut_dirs(&self, gen: u64) -> std::collections::BTreeSet<Ino>;
    /// WP6.2b: this node released its own stream `gen` whole and the log
    /// has not ended it (node-local, durable). `Err`: unreadable.
    fn deleg_released_whole(&self, gen: u64) -> Result<bool, MetaError>;
    /// WP6.2b: mark own stream `gen` released whole without a release row
    /// (a recall answered rowless for a stream never installed here).
    /// ADR-64: the raw fold of the table, this node's own cut subtrees
    /// still listed as its stream's (the holder's re-drive reads it).
    fn delegation_table_folded(&self) -> DelegationTable;
    /// ADR-64's store fence: executions refused since the last call because
    /// they touch a subtree this node's stream cut (must stay 0).
    fn take_deleg_exec_in_cut(&self) -> u64;
    /// The root appends a delegate's transaction with its origin
    /// (`Ok(false)`: the rid was completed already).
    fn apply_delegate_tx(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        gen: u64,
        idx: u64,
        deps: Position,
    ) -> Result<bool, MetaError>;
    /// Records the verbatim appends of delegate transactions could not apply
    /// since the last call (a tolerant apply; counted, and the sim fails a
    /// seed that has one).
    fn take_deleg_append_skipped(&self) -> u64;
    /// Appended delegate rows with a rid and no completion for it (must stay 0).
    fn take_deleg_append_uncompleted(&self) -> u64;
    /// `Meta::set_append_over_refusal_stop`.
    fn set_append_over_refusal_stop(&self, stop: bool);
    /// `Meta::take_deleg_append_over_refusal`.
    fn take_deleg_append_over_refusal(&self) -> u64;
    /// ADR-88 (DF0): outcomes kept past the per-requester cap in `recent`
    /// for want of a dead one to evict, since the last call.
    fn take_recent_over_cap(&self) -> u64;
    /// This node's unretired transactions of stream `gen` from `from_idx`.
    fn delegate_txs_from(&self, gen: u64, from_idx: u64, max_rows: usize) -> Vec<DelegateTx>;
    /// Plan 30 §M11: journal a delegate's refusal as the next transaction
    /// of stream `gen`.
    fn delegate_refusal(
        &self,
        rid: Rid,
        code: Code,
        gen: u64,
        deps: Position,
    ) -> Result<(), MetaError>;
    /// The delegation origin of each journal row (for the segment).
    fn journal_origins(&self, seqs: &[u64]) -> Vec<(u64, u64)>;
    /// [`Self::journal_origins`] for a segment or its acknowledgement: a
    /// delegate's row named as the root's own would reach every replica so.
    fn try_journal_origins(&self, seqs: &[u64]) -> Result<Vec<(u64, u64)>, MetaError>;
    /// Whether the unshipped journal has rows that are not delegate
    /// stream rows.
    fn journal_has_undelegated(&self) -> bool;
    /// The next delegation generation number of the tenure holding lease
    /// epoch `epoch`, in its block `epoch << 32 | n` and at least
    /// `at_least` (ADR-43); refused for a number outside the block.
    fn next_delegation_gen(&self, epoch: u64, at_least: u64) -> Result<u64, MetaError>;
    /// The replica's applied position, streams included.
    fn applied_position(&self) -> Position;
    /// A replica-level "has everything `deps` names" with the void rule.
    fn reaches(&self, deps: &Position) -> bool;
    /// The streams part of [`Self::reaches`] (the root's check).
    fn reaches_streams(&self, deps: &Position) -> bool;
    /// This replica holds stream `gen` through `idx` (executed here or
    /// appended here).
    fn note_stream(&self, gen: u64, idx: u64);
    /// The stream index this replica holds of `gen`.
    fn stream_applied(&self, gen: u64) -> u64;
    /// Phase 2b: the stream index of `gen` this replica holds *from the
    /// log* (appended by a root here, applied from a segment), never a
    /// shadow's: a successor's cursor, a delegate's re-stream start.
    fn log_stream_idx(&self, gen: u64) -> u64;
    /// [`Self::log_stream_idx`] that reports a failed read instead of
    /// answering 0: a cut that ends a stream for good (the root's end of
    /// another node's released stream) must never be taken from an error.
    fn try_log_stream_idx(&self, gen: u64) -> Result<u64, MetaError>;
    /// [`Self::log_stream_idx`] where nothing can be refused and 0 would
    /// under-report: a read position.
    fn log_stream_idx_known(&self, gen: u64) -> u64;
    /// ADR-59 part B (drop contiguity): `idx` raised over the consecutive
    /// positions of `gen` right above it that a `DropHeld` of the log fills.
    /// (Read again on a failure, as [`Self::log_stream_idx_known`]: unread, a
    /// filled position would be a gap, and a delegation would end before it.)
    fn stream_fills_past(&self, gen: u64, idx: u64) -> u64;
    /// The highest stream index this node assigned as the delegate of
    /// `gen`.
    fn delegate_idx(&self, gen: u64) -> u64;
    /// The generations of this node's unshipped journal rows that it
    /// assigned the stream indices of, as their delegate
    /// (`Meta::journal_own_gens`).
    fn journal_own_gens(&self) -> Result<Vec<u64>, MetaError>;
    /// Whether a release row of this node's own waits for the log
    /// (`Meta::release_unlogged`).
    fn release_unlogged(&self) -> Result<bool, MetaError>;
    /// [`Self::journal_own_gens`] where nothing can be refused.
    fn journal_own_gens_known(&self) -> Vec<u64>;
    /// This node assigned stream indices under `gen`: it is, or was, one of
    /// its generations as their delegate (`Meta::delegate_idx` above 0).
    /// `None`: unreadable.
    fn delegate_assigned(&self, gen: u64) -> Option<bool>;
    /// F1: wait until every tagged write that passed its fencing-token
    /// check at the write here, under a grant no longer live in this
    /// node's table, has committed (`Meta::settle_tagged_writes`) — before
    /// a position read next is reported as covering what this node
    /// executed. `true` if it waited (one writer-lock turn); nothing
    /// while no such write is in its transaction.
    fn settle_tagged_writes(&self) -> bool;
    /// [`Self::settle_tagged_writes`] for a delegate's release cut
    /// (`Meta::settle_tagged_writes_at_release`): the simulation's
    /// settle-off controls do not switch it off, its own knob does.
    fn settle_tagged_writes_at_release(&self) -> bool;
    /// `Meta::end_stream_at_release`: the end of this node's stream `gen`
    /// for a release without a row, the stream fenced and marked there.
    fn end_stream_at_release(&self, gen: u64) -> Result<u64, MetaError>;
    /// This node's takeover gate ended its own generation `gen`
    /// (`Meta::deleg_ended_at_gate`): the generation is never executed in
    /// here again.
    fn deleg_ended_at_gate(&self, gen: u64) -> bool;
    /// [`Self::deleg_ended_at_gate`], failing closed: an unreadable mark is
    /// not set. For the uses that act on the mark (the holder's release of a
    /// stream its gate stopped), where the fail-open cost model of the gate
    /// (a generation ended early) does not hold.
    fn deleg_ended_at_gate_known(&self, gen: u64) -> bool;
    /// ADR-132: the mark that a backup was in play over this node's own
    /// stream `gen` (`Meta::deleg_backed`). An unreadable one counts as set.
    fn deleg_backed(&self, gen: u64) -> bool;
    /// Set that mark, synced; `false`: it is not on the disk yet.
    fn mark_deleg_backed(&self, gen: u64) -> bool;
    /// The takeover gate left own rows of `gen` to the replay by rid
    /// (`Meta::deleg_claim_replayed`, durable): the claim journals no release
    /// row for it.
    fn deleg_claim_replayed(&self, gen: u64) -> bool;
    /// Plan 46 M1.2 step 8b: the generations whose `DelegateNode` record this
    /// replica holds only as a streamed entry the root's configuration did
    /// not commit (`Meta::uncommitted_streamed_grants`). Such a grant is
    /// not honoured until the log carries it.
    fn deleg_grants_uncommitted(&self) -> Result<std::collections::BTreeSet<u64>, String>;
    /// Plan 43 C2e follow-up: record (synced) that this node holds a grant of
    /// `gen` on boot `boot` (`Meta::deleg_note_held`); `false`: it could not
    /// be, and the grant must not be used.
    fn deleg_note_held(&self, gen: u64, boot: u64) -> bool;
    /// This node held a grant of `gen` on a boot other than `boot`: it
    /// rebooted since, and its journal may have lost the unsynced end of the
    /// generation (`Meta::deleg_held_boot`). An unreadable record counts as
    /// another boot, and so does an unknown one (id 0) on either side.
    fn deleg_held_on_another_boot(&self, gen: u64, boot: u64) -> bool;
    /// Path B: the generations `live` does not list whose rows this
    /// journal still holds, their end not yet applied from the log
    /// (`Meta::deleg_gens_awaiting_end`). `None`: unreadable.
    fn deleg_gens_awaiting_end(&self, live: &std::collections::BTreeSet<u64>) -> Option<Vec<u64>>;
    /// The `deps` of this delegate's journaled transactions of `gen` from
    /// index `from` on (`Meta::delegate_deps_from`); `None`: unreadable.
    fn delegate_deps_from(&self, gen: u64, from: u64) -> Option<Vec<(u64, Position)>>;
    /// Generation `gen` ended at `cut` (the void rule).
    fn void_stream(&self, gen: u64, cut: u64);
    /// Whether transaction `(gen, idx)` of this delegate's streams is
    /// still in its journal (no applied segment carries it), in one seek;
    /// `None` when it cannot be read (it counts as pending).
    fn delegate_tx_pending(&self, gen: u64, idx: u64) -> Option<bool>;
    /// The file whose content row `idx` of this node's stream `gen` waits for, and the node that
    /// uploads it (`Meta::stream_row_waits_for`). `None` also if it can't be read.
    fn stream_row_waits_for(&self, gen: u64, idx: u64) -> Option<(Ino, Option<NodeId>)>;
    /// Plan 43 C3: the last journal seq of this node's unshipped holder
    /// append of delegation row `(gen, idx)` (`Meta::holder_append_of`);
    /// `Err` when it cannot be read.
    fn holder_append_of(&self, gen: u64, idx: u64) -> Result<Option<u64>, MetaError>;
    /// Plan 43 C3: an upper bound of the journal seqs of this node's holder
    /// appends of delegation rows, 0 for none (`Meta::holder_append_tip`).
    fn holder_append_tip(&self) -> u64;
    /// ADR-55: whether an op of stream `gen` may run now
    /// (`Meta::stream_premise`).
    fn stream_premise(
        &self,
        gen: u64,
        deps: &Position,
        op: Option<&MutateOp>,
        group_through: u64,
    ) -> Result<constellation_meta::StreamPremise, MetaError>;
    /// The oldest row such ops wait for, for a warning (`Meta::oldest_cause`).
    fn oldest_cause(&self) -> Option<constellation_meta::CauseRow>;
    /// ADR-101: whether the root's own changes a strand took back, of those
    /// an op submitted at `rests_on` reaches, are there again
    /// (`Meta::stranded_causes`). `replay`: the op is that queued one.
    fn stranded_causes(
        &self,
        gen: u64,
        rests_on: Option<constellation_meta::JournalPos>,
        replay: Option<Rid>,
    ) -> Result<constellation_meta::StreamPremise, MetaError>;
    /// ADR-101: whether a change of this node's own that a strand took back,
    /// ahead of the op `rid`, has not returned (`Meta::taken_back_ahead`).
    fn taken_back_ahead(&self, rid: Rid) -> Result<bool, MetaError>;
    /// ADR-101: what an op submitted outside a tenure rests on in this node's
    /// journal (`Meta::past_tenure_position`).
    fn past_tenure_position(&self) -> Result<Option<JournalPos>, MetaError>;
    /// ADR-55: the unshipped appends an op submitted now depends on
    /// (`Meta::unshipped_append_tips`).
    fn unshipped_append_tips(
        &self,
        held: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<(u64, u64)>, MetaError>;
    /// The highest journal seq of this node's unshipped journal, 0 for
    /// none (`Meta::max_journal_seq`); `None` when it cannot be read.
    fn max_journal_seq(&self) -> Option<u64>;
    /// [`Self::max_journal_seq`] where a bound below the tip would read as
    /// committed and nothing can be refused.
    fn max_journal_seq_known(&self) -> u64;
    /// Plan 43 C3: this node's unshipped holder appends of generation `gen`,
    /// `(idx, last journal seq)` in index order (`Meta::holder_appends`).
    fn holder_appends(&self, gen: u64) -> Result<Vec<(u64, u64)>, MetaError>;
    /// [`Self::holder_appends`] from stream index `from` on
    /// (`Meta::holder_appends_from`).
    fn holder_appends_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError>;
    /// ADR-87: [`Self::holder_appends_from`] for every unshipped row of
    /// the generation, appended or not (the root's own stream's rows).
    fn stream_rows_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError>;
    /// Phase 2b: a delegate's backup persists its transactions; returns
    /// the highest index through which every transaction is in the log
    /// as this replica holds it or held here, contiguously above that
    /// (`Meta::deleg_backup_acked`). `None`: not persisted, or the
    /// acknowledgement could not be read back; nothing is answered.
    fn deleg_backup_append(&self, gen: u64, txs: &[DelegateTx], in_log_cap: u64) -> Option<u64>;
    /// `None`: the store could not be read — the caller must not answer
    /// as if it held nothing (plan 43 C2e).
    fn deleg_backup_tail(&self, gen: u64) -> Option<Vec<DelegateTx>>;
    /// Persist (durably) that `gen` is sealed here; `false`: it could
    /// not be, and the seal must not be acknowledged.
    fn deleg_backup_seal(&self, gen: u64) -> bool;
    /// Whether this node holds anything of `gen` as its backup; `None`: the
    /// store could not be read (not "nothing", plan 43 C2e).
    fn deleg_backup_holds_any(&self, gen: u64) -> Option<bool>;
    /// Whether `gen` is sealed here (persisted, so a restart keeps it);
    /// `None`: the flag could not be read (not "not sealed": the caller
    /// takes no append, plan 43 C2e).
    fn deleg_backup_sealed(&self, gen: u64) -> Option<bool>;
    /// Whether this node may be retired in the registry
    /// (`Meta::may_be_retired`; a store that can't be read: yes). Nothing it
    /// says about another node's rows may then be counted, so it says nothing:
    /// no later takeover asks a retired node for them.
    fn may_be_retired(&self) -> bool;
    /// The rows held here for other nodes that the log does not carry yet
    /// (`Meta::held_for_others`).
    fn held_for_others(&self) -> Result<constellation_meta::HeldForOthers, MetaError>;
    /// What this node holds of the streams it acknowledged
    /// (`Meta::streamed_extent`), and the copies of it that the log does not
    /// carry yet, by lease epoch (`Meta::streamed_left`).
    fn streamed_extent(&self) -> Result<constellation_meta::StreamedExtent, MetaError>;
    fn streamed_left(
        &self,
        extent: &constellation_meta::StreamedExtent,
    ) -> Result<std::collections::BTreeMap<Epoch, u64>, MetaError>;
    fn deleg_backup_clear(&self, gen: u64);
    /// Plan 46 M1.2 step 7 (c3-spec D6): the previous roots the next root of
    /// `gen` still has to seal (persisted); `None`: unreadable.
    fn deleg_prev_roots(&self, gen: u64) -> Option<Vec<u64>>;
    /// [`Self::deleg_prev_roots`] for a caller that writes the set again.
    fn deleg_prev_roots_known(&self, gen: u64) -> Vec<u64>;
    /// Persist that set (empty removes it); `false`: it could not be.
    fn set_deleg_prev_roots(&self, gen: u64, nodes: &[u64]) -> bool;
    /// The session watermark (what this node's client has observed).
    fn observed(&self) -> Position;
    /// Plan 30 §M11: the `deps` of a write submitted here (`observed`
    /// plus every delegation stream position this node holds or was
    /// answered with); `None` when they overflow `Streams`.
    fn deps(&self) -> Option<Position>;
    /// ADR-69: the whole of what [`Self::deps`] depends on, with no cap
    /// (`SessionState::deps_wide`): the snapshot an op whose `deps` overflow
    /// is held on.
    fn deps_wide(&self) -> constellation_meta::WideDeps;
    /// ADR-69: one look at that snapshot (`Meta::compact_wide_deps`).
    fn compact_wide(&self, wide: &mut constellation_meta::WideDeps)
        -> constellation_meta::WideStep;
    /// ADR-69: the stream index of `gen` the applied log carries
    /// (`SessionState::shipped_idx`).
    fn shipped_idx(&self, gen: u64) -> u64;
    /// What a cluster lock's release carries: `deps`, never overflowing
    /// (`SessionState::frontier`).
    fn frontier(&self) -> Position;
    /// `records` changed this replica without passing through this
    /// node's kernel: another node's op executed here (as the holder, a
    /// delegate or from the inbox), a delegate's transaction appended
    /// here as the root, or the holder's transaction streamed here ahead
    /// of the log. The kernel's caches of what they touch are dropped, as
    /// for an applied segment (plan 30 §M7). Without it a holder served
    /// another node's replaced file (git's `refs/heads/master` after a
    /// `rename` over it) from its kernel caches for up to the FUSE TTL
    /// (EC2 campaign 4 B-1).
    fn note_foreign_executed(&self, records: &[LogRecord]);
    /// Plan 30 §M11: a sequencer answered this node's client at `pos`.
    fn note_frontier(&self, pos: &Position);
    /// `decide` on one snapshot, once; the failure when any of its reads
    /// failed (`Meta::ownership_read`): for a decision that can refuse, and
    /// any made under a lock.
    fn ownership_read(
        &self,
        decide: &mut dyn FnMut(&constellation_meta::delegation::OwnershipView<'_>),
    ) -> Result<(), constellation_meta::ReadFault>;
    /// The namespace, for ownership walks.
    fn namespace(&self) -> &dyn constellation_meta::delegation::Namespace;
    /// `ino`'s path from the root.
    fn path_of(&self, ino: Ino) -> Result<String, MetaError>;
    /// Whether the metadata tree has dirty keys to publish.
    fn has_dirty(&self) -> bool;

    // ---- plan 30 §M6: positions and the session watermark ----

    /// The acked watermark shipping `seqs` will leave (a segment's
    /// `through`).
    fn journal_through_after(&self, seqs: &[u64]) -> Result<u64, MetaError>;
    /// The unshipped journal this holder evaluates against right now
    /// (`None`: everything shipped).
    fn journal_position(&self, epoch: Epoch) -> Option<JournalPos>;
    /// A client-visible reply whose effects are not installed here
    /// observed `pos`: local reads wait for it.
    fn raise_observed(&self, pos: Position);
    /// [`Self::raise_observed`], except for the journal rows `excused`
    /// (chunk metered-own-rows: this node's own transactions whose effects
    /// it carries; `SessionState::raise_observed_excusing`).
    fn raise_observed_excusing(&self, pos: Position, excused: &[(u64, u64)]) {
        let _ = excused;
        self.raise_observed(pos)
    }
    /// Whether local reads wait for nothing `observed` names.
    fn reaches_observed(&self) -> bool {
        false
    }
    /// Chunk metered-own-rows: which of this node's ops `rids` this
    /// replica carries the effect of (`Meta::effects_installed`).
    fn effects_installed(&self, rids: &[Rid]) -> std::collections::BTreeSet<Rid> {
        let _ = rids;
        std::collections::BTreeSet::new()
    }
    /// Speculation for `keys` was installed from a reply at `pos`: reads of
    /// those keys need not wait for positions up to it.
    fn note_covering(&self, keys: KeySet, pos: Position);

    // ---- read-time atime (plan 20): ride-along and standalone ships ----

    /// Pending atime rows (read, not removed), oldest first.
    fn take_atime(&self, max: usize) -> Result<Vec<(Ino, i64, i64)>, MetaError>;
    fn clear_atime(&self, inos: &[Ino]) -> Result<(), MetaError>;
    fn drop_atime(&self) -> Result<(), MetaError>;
    fn atime_oldest_pending_ns(&self) -> Result<Option<i64>, MetaError>;

    // ---- plan 30 §M8: read delegations (`cto=strict`) ----

    /// Both sides' delegation tables, shared with the FUSE threads (see
    /// `constellation_meta::readdeleg` for why they live in `Meta`).
    fn read_delegations(&self) -> &ReadDelegations;
    /// Plan 30 §M14: the lock tables (grants made, grants held, local
    /// locks), shared with the FUSE threads.
    fn locks(&self) -> &constellation_meta::locks::LockTables;
    /// Whether any delegation is live in this replica's table (one atomic
    /// read: `Meta::delegations_any`; a `DelegateNode` record flips it inside the
    /// store write that applies it). The lock lane re-checks it live.
    fn delegations_any(&self) -> bool;
    /// Plan 30 §M14: whether `ino` is `dir` or below it (its primary
    /// link's ancestors), for a subtree grace.
    fn is_under(&self, ino: Ino, dir: Ino) -> bool;
    /// Persist, before answering a grant, that grants may be live until
    /// `until` (the restart quarantine's horizon, on this node's wait
    /// clock; stored as a boot stamp: plan 43 C7a). `false`: it could not
    /// be persisted, and the grant must not be made.
    fn note_grant_horizon(&self, until: WaitMs, now: Now) -> bool;
    /// [`Replica::note_grant_horizon`] for the lock grants' restart horizon,
    /// written here, on the core, and durable when it returns: for a grace
    /// that no grant of this node asks for (`Core::acquire_cas`: the grace
    /// of a released takeover). `false`: not persisted.
    fn note_lock_grant_horizon(&self, until: WaitMs, now: Now) -> bool;
    /// The read-grant horizon of `kind` known durable
    /// (`Meta::grant_horizon_known`): a grant may be made only up to it.
    fn grant_horizon_known(&self, kind: constellation_meta::readdeleg::GrantHorizon) -> WaitMs;
    /// At start: what the previous process's delegates may still have
    /// granted (`Meta::load_deleg_grant_quarantine`); `Unknown` for an
    /// absent or unreadable key, which the caller treats as a full span.
    fn load_deleg_grant_quarantine(
        &self,
        now: Now,
        default_span_ms: i64,
    ) -> constellation_meta::readdeleg::DelegHorizon;
    /// Every earlier delegate grant has passed: record it
    /// (`Meta::settle_deleg_grant_horizon`). A failure is logged and costs
    /// only a full span at a later restart.
    fn settle_deleg_grant_horizon(&self, now: Now);
    /// M16: the inodes whose read delegations an op not yet executed must
    /// recall (`Meta::recall_inos_of_op_now`: an unlink's or rename's
    /// victims included).
    fn recall_inos_of_op(&self, op: &MutateOp) -> Vec<Ino>;
    /// At start: the previous incarnation's grants may be live until the
    /// returned time (this node's wait clock, read from the persisted boot
    /// stamp: the raw clock on the same boot, the recorded span otherwise,
    /// `default_span_ms` for a value without one); the table is quarantined
    /// until then.
    fn load_grant_quarantine(&self, now: Now, default_span_ms: i64) -> Option<WaitMs>;
    /// At start: the previous incarnation's lock grants may be live until
    /// the returned time (this node's wait clock, as above); no new lock
    /// grant until then.
    fn load_lock_quarantine(&self, now: Now, default_span_ms: i64) -> Option<WaitMs>;
    /// ADR-91 (M6): the first incarnation of this node whose own ops carry
    /// file tokens, recorded as `incarnation` at its first start
    /// (`Meta::file_tokens_since`). `None`: it could not be read or recorded
    /// (every own tagged replay is then treated as one without them).
    fn file_tokens_since(&self, incarnation: u32) -> Option<u32>;
    /// Plan 43 C7a (commit 4): persist where this tenure's takeover floor
    /// ends (this node's wait clock; a boot stamp), so that a restart inside
    /// it is still inside it. `false`: it could not be persisted (the caller
    /// keeps the pending mark, below).
    fn note_takeover_floor(&self, until: WaitMs, now: Now) -> bool;
    /// At start: where the previous incarnation's takeover floor ends on this
    /// node's wait clock (`None`: none, or none left).
    fn load_takeover_floor(&self, now: Now, default_span_ms: i64) -> Option<WaitMs>;
    /// The tenure that armed the floor is over: the floor goes with it.
    fn clear_takeover_floor(&self);
    /// Durably record, before a fast claim CAS for `epoch` goes out, that it
    /// may arm a takeover floor when its marker lands. `false`: not
    /// recorded, and the CAS must not go out.
    fn set_takeover_floor_pending(&self, epoch: u64) -> bool;
    /// At start: the epoch of the claim CAS that recorded it (see above), or
    /// that the mark cannot be read (the floor may be owed).
    fn takeover_floor_pending(&self) -> constellation_meta::readdeleg::FloorMark;
    /// The floor's horizons are durable, or the CAS armed none.
    fn clear_takeover_floor_pending(&self);
    /// At start: the previous incarnation's last promise, on this node's
    /// wait clock (`Meta::load_promise_issued`), for the join gate.
    fn load_promise_issued(&self, now: Now, default_span_ms: i64) -> Option<WaitMs>;
    /// Whether the unshipped journal touched what a ReadIndex for `ino`
    /// (a directory's entries with `dir`; the entry `name` → `child`)
    /// reads.
    fn unshipped_touches_read(
        &self,
        ino: Ino,
        dir: bool,
        child: Option<(&str, Option<Ino>)>,
    ) -> bool;
    /// Whether the unshipped journal touched the record of any of `inos`
    /// (the children a read-ahead answer granted).
    fn unshipped_touches_inos(&self, inos: &[Ino]) -> bool;
    /// Up to `limit` children of `parent` in name order, `(ino, is a
    /// directory)`: from the entry `from` itself (when it exists), or from
    /// the first when `from` is `None`. The read-ahead of a ReadIndex
    /// answer.
    fn children_ahead(&self, parent: Ino, from: Option<&str>, limit: usize) -> Vec<(Ino, bool)>;

    // ---- plan 30 §M9: backups, streaming, the durability gate ----

    /// The holder's journal transactions from journal seq `from` on
    /// (whole transactions, at most `max_rows` rows), for a backup append
    /// or a pre-S3 stream batch.
    fn journal_txs_from(&self, from: u64, max_rows: usize) -> Vec<BackupTx>;
    /// [`Self::journal_txs_from`] for a sender that skips a round on an error.
    fn try_journal_txs_from(&self, from: u64, max_rows: usize) -> Result<Vec<BackupTx>, MetaError>;
    /// How many of `txs` may be streamed to `subscriber` (`None`: to
    /// every subscriber) ahead of S3: the prefix before the first
    /// transaction whose manifest names a chunk still pending here that
    /// `subscriber` does not have (`Meta::releasable_prefix`).
    fn releasable_prefix(&self, txs: &[BackupTx], subscriber: Option<NodeId>) -> usize {
        let _ = subscriber;
        txs.len()
    }
    /// The inodes whose chunks `node` forwarded as pending, and has not
    /// reported up, that `rid`'s transaction (executed here as stream
    /// `gen`'s, 0: the root's, with `records`) waits for — its own
    /// manifests' and those of what it depends on — and its last journal
    /// seq while unshipped (`Meta::remote_blockers`): `Core::own_chunks_for`.
    /// With `upto`, through that journal seq (the reply's position), and
    /// `node`'s own transactions through it.
    fn remote_blockers(
        &self,
        rid: Rid,
        gen: u64,
        records: &[LogRecord],
        node: NodeId,
        upto: Option<u64>,
    ) -> constellation_meta::RemoteBlockers {
        let _ = (rid, gen, records, node, upto);
        Default::default()
    }
    /// The highest journal seq allocated (0: none).
    fn journal_tip(&self) -> u64;
    /// Backup side: persist the holder's transactions (`true` when
    /// committed — the acknowledgement's meaning).
    /// Stores rows of the holder's stream above all that its bring-up has sent
    /// (`Meta::backup_append_above`). `without_gap`: committed only when the epoch's
    /// contiguous hold then reaches the tip of `txs`. `None`: nothing was written.
    fn backup_append_above(
        &self,
        epoch: Epoch,
        txs: &[BackupTx],
        without_gap: bool,
    ) -> Option<constellation_meta::TailStored>;
    /// A tail that a claim adopts, without a gap: of a row and a hole the row counts,
    /// whichever is stored.
    fn backup_adopt(
        &self,
        epoch: Epoch,
        txs: &[BackupTx],
    ) -> Option<constellation_meta::TailAppend>;
    /// The highest journal seq held contiguously for `epoch`; `None`: the
    /// store could not be read (not "nothing held": no answer is built on
    /// it).
    fn backup_acked(&self, epoch: Epoch) -> Option<u64>;
    /// The tail held for `epoch`; `None`: the store could not be read.
    fn backup_tail(&self, epoch: Epoch) -> Option<Vec<BackupTx>>;
    /// A segment of `epoch` shipped through `through` with journal
    /// `rows`: trim what it confirms (and every older epoch). `Some`: the log has another
    /// change under a stored number, and what was stored from there on is gone.
    fn backup_trim(
        &self,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
    ) -> Result<Option<constellation_meta::NumbersGiven>, MetaError>;
    /// `backup_trim` that leaves the rows of older epochs.
    fn backup_trim_epoch(
        &self,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
    ) -> Result<Option<constellation_meta::NumbersGiven>, MetaError>;
    /// `Meta::backup_tail_may_be_older`.
    fn backup_tail_may_be_older(&self, epoch: Epoch) -> bool;
    fn backup_clear(&self);
    /// The role ends and its stored rows stay.
    fn backup_role_clear(&self);
    /// The role this node holds; `Err`: the store could not be read (not
    /// "no role": a claim built on that would re-ship no tail, ADR-43).
    fn backup_role(&self) -> Result<Option<BackupRole>, MetaError>;
    /// `Err`: the role is not durable; nothing may be acknowledged or
    /// claimed on it.
    fn set_backup_role(&self, role: BackupRole) -> Result<(), MetaError>;
    /// Persist the seal (`true` when durable — only then is a takeover
    /// attempted).
    fn backup_seal(&self, epoch: Epoch) -> bool;
    /// The highest epoch sealed here; `None`: the flag could not be read
    /// (not "none": the backup acknowledges nothing until it reads).
    fn backup_sealed_epoch(&self) -> Option<Epoch>;
    /// b677: the epoch a deposition sealed after keeping the tenure's committed
    /// rows as the member copy (0: none; `None`: unreadable, read as none:
    /// the claim then waits its TTL).
    fn deposed_seal_mark(&self) -> Option<Epoch>;
    /// b677: forget that mark when it is at or below `upto`; whether it did.
    fn clear_deposed_seal_mark(&self, upto: Epoch) -> bool;
    /// Plan 43 C1-3: this node's member copy of `epoch` (`Meta::member_copy*`):
    /// the rows a sealed holder handed a claimant, kept for the next claimant
    /// of the same lease. `put` is persisted and synced before it returns
    /// `true`.
    fn member_copy_put(&self, epoch: Epoch, config_version: u64, txs: &[BackupTx]) -> bool;
    /// Plan 43 C1-4: this node's unshipped journal rows from journal seq
    /// `from`, with the class each was journaled under, put as the member
    /// copy of `epoch` (a sealed holder's snapshot).
    fn member_copy_put_journal(
        &self,
        epoch: Epoch,
        config_version: u64,
        from: u64,
    ) -> Option<Vec<BackupTx>>;
    fn member_copy(&self, epoch: Epoch) -> Option<(u64, Vec<BackupTx>)>;
    /// Plan 46 M0.3 (G): whether a member copy of `epoch` is held; `None`:
    /// the store could not be read (not "none held").
    fn member_copy_held(&self, epoch: Epoch) -> Option<bool>;
    /// Plan 43 C1-4: whether a member copy carries a transaction of `rid`.
    fn member_copy_carries(&self, rid: Rid) -> bool;
    /// How many rows the member copies hold.
    fn member_copy_rows(&self) -> usize;
    fn member_copy_epochs(&self) -> Vec<Epoch>;
    fn member_copy_drop(&self, epoch: Epoch);
    /// Plan 43 C1-3: whether the journal holds an unshipped transaction
    /// that was executed under `epoch` (a restarted holder's rows, which it
    /// still owes a claimant that seals them).
    /// `None`: the journal could not be read.
    fn journal_has_epoch_rows(&self, epoch: Epoch) -> Option<bool>;
    /// A takeover re-applies one of the predecessor's transactions into
    /// this node's own journal (plan 30 §M3b's replay-from-records path),
    /// completing `rid` once. Every chunk an applied manifest names is
    /// enrolled as a pending upload (plan 30 §M9 × §M4: the predecessor
    /// may never have uploaded it; see `Meta::apply_adopted_records`).
    fn apply_records_journaled(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
    ) -> Result<(), MetaError>;
    /// [`Self::apply_records_journaled`] for a grant's records, decided
    /// once more under the delegation gate (`Meta::apply_adopted_records_unless`):
    /// `refuse` runs while no root fast-path op can journal, and
    /// `Ok(false)` means it refused and nothing was journaled.
    fn apply_grant_journaled(
        &self,
        records: &[LogRecord],
        refuse: &mut dyn FnMut() -> bool,
    ) -> Result<bool, MetaError>;
    /// [`Self::apply_records_journaled`] for a predecessor's backed-up
    /// transaction, under its delegation origin `(gen, idx)` (plan 30
    /// §M9 × §M11; `(0, 0)`: the predecessor's own row).
    fn apply_backup_tx_journaled(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        origin: (u64, u64),
    ) -> Result<(), MetaError>;
    /// Install a streamed transaction ahead of the log
    /// (`SpecKind::Streamed`), streamed by node `source`. `origin` is the
    /// transaction's delegation origin `(gen, idx)` (`(0, 0)` for none).
    #[allow(clippy::too_many_arguments)]
    fn install_streamed(
        &self,
        epoch: Epoch,
        source: NodeId,
        first: u64,
        last: u64,
        records: &[LogRecord],
        committed: bool,
        origin: (u64, u64),
    ) -> Result<(), MetaError>;
    /// The highest journal seq of `epoch` this replica holds as streamed
    /// speculation (`Meta::streamed_tip`): a stream-ahead below it is
    /// already here.
    fn streamed_tip(&self, epoch: Epoch) -> Result<Option<u64>, MetaError>;
    /// An epoch member's acknowledgement of `source`'s committed hold batch
    /// covers its earlier speculative streamed copies of `epoch` through
    /// `through`: they become committed (`Meta::promote_streamed`).
    fn promote_streamed(
        &self,
        epoch: Epoch,
        source: NodeId,
        through: u64,
    ) -> Result<usize, MetaError>;
    /// ADR-51: the committed streamed transactions of `epoch` that `source`
    /// streamed and this replica holds ahead of the log, in journal order
    /// (`Meta::kept_streamed`).
    fn kept_streamed(&self, epoch: Epoch, source: NodeId) -> Result<Vec<BackupTx>, MetaError>;
    /// ADR-51: the holder of each tenure that this node sealed for a claimant's kept
    /// fetch, and the last body of the lease it did that for (`Meta::sealed_bodies`).
    /// `None`: the store could not be read.
    fn sealed_bodies(&self) -> Option<Vec<(NodeId, LeaseBody)>>;
    /// ADR-51: seal the tenure of `holder` that `body` is of, persisted and synced
    /// before it returns. `Some(false)`: this node is in an epoch that may carry it, or
    /// joins one (`Meta::seal_tenure`). `None`: the store failed.
    fn seal_tenure(&self, holder: NodeId, body: LeaseBody, hold_over: bool) -> Option<bool>;
    /// ADR-57: a pending acknowledged row this node rolled back touches
    /// `ino` (an attribute read of it or a listing of it): no read grant is
    /// made over it, the reader is answered the position and reads through.
    fn read_hold_touches_ino(&self, ino: Ino) -> bool;

    /// The holder's durability watermark for its own reads
    /// (`Meta::durability_pending`). `lone_ok` (plan 43 C2, §5.4): with the
    /// gate off, the node may answer its own clients on its disk alone.
    fn set_durable(
        &self,
        gate: bool,
        jseq: u64,
        lost: bool,
        class: constellation_meta::RowCommit,
        lone_ok: bool,
    );
    /// Plan 43 C2d: what the core knows of the delegation `gen` this node
    /// holds, for the delegate's FUSE fast path (`None`: not held).
    fn set_deleg_durable(&self, gen: u64, d: Option<constellation_meta::DelegDurable>);
    /// Plan 43 C1-2: how many journal rows were tagged with the session's
    /// published class instead of one the core set.
    fn class_from_session(&self) -> u64;
    /// Plan 43 C1-2: the class of the unshipped journal transaction that
    /// carries `rid` (the latest of them), if any.
    fn journal_class_of_rid(&self, rid: Rid) -> Option<(u64, constellation_meta::RowCommit)>;
    /// [`Self::journal_class_of_rid`] for a caller that can hold or refuse.
    fn try_journal_class_of_rid(
        &self,
        rid: Rid,
    ) -> Result<Option<(u64, constellation_meta::RowCommit)>, MetaError>;
    /// Plan 43 C1-4: the class of the journal transaction starting at
    /// journal seq `first`, if it is still in the journal.
    fn journal_tx_class(&self, first: u64) -> Option<constellation_meta::RowCommit>;
    /// Plan 43 C1-2 (D4): re-tag the journal row holding `seq`
    /// (`Meta::reclass_journal_tx`).
    fn reclass_journal_tx(
        &self,
        seq: u64,
        class: constellation_meta::RowCommit,
    ) -> Result<bool, MetaError>;

    // ---- holder state ----

    /// `Meta::holder_epoch`: written the instant a CAS makes this node the
    /// holder, cleared when it stops holding.
    fn set_holder_epoch(&self, epoch: Epoch);
    /// `Meta::note_core_started`.
    fn note_core_started(&self);
    /// The persisted deposition flag (`local["lease_lost"]`).
    fn lost_persisted(&self) -> bool;
    fn persist_lost(&self, lost: bool) -> Result<(), MetaError>;

    /// ADR-51: the member sets of the persisted epoch rows that may have
    /// carried the lease tenure `(holder, lease_epoch)`
    /// (`Meta::epochs_possibly_carrying`).
    fn epochs_possibly_carrying(
        &self,
        holder: NodeId,
        lease_epoch: Epoch,
    ) -> Result<Vec<Vec<NodeId>>, MetaError>;

    /// ADR-99: this node's disk says that it is in the epoch `epoch_id` and
    /// heard its activation. An error counts as no.
    fn in_active_epoch(&self, epoch_id: &str) -> bool;

    // ---- plan 30 §M10: heartbeat promises ----

    /// Persist a promise before its PUT (`Meta::promise_issue`): the node
    /// joins no continuation epoch for `span_ms` from `now` on its wait
    /// clock (plan 43 C7b: a duration, never a wall instant). `false` while
    /// a continuation-epoch join holds the gate (nothing written).
    fn issue_promise(&self, span_ms: u64, now: Now) -> Result<bool, MetaError>;
    /// FX-5: the node's one record of an epoch hold
    /// (`local["epoch_hold_rec"]`, [`HoldRecord`]). A kv read error or a
    /// value that does not parse is `Err`, never `Ok(None)`: the core
    /// then blocks every hold transition (fail closed).
    fn epoch_hold_record(&self) -> Result<Option<HoldRecord>, MetaError>;
    /// Write (durably) the record, or clear it with `None`.
    fn persist_epoch_hold_record(&self, rec: Option<&HoldRecord>) -> Result<(), MetaError>;
    /// The carried lease (`epoch`, `expires_unix_ms`), this node's own,
    /// whose epoch it owes the close of without holding it
    /// (`local["epoch_owes_move"]`, `PromiseState::owes_move`).
    fn epoch_owes_move(&self) -> Option<(Epoch, i64)>;
    fn persist_epoch_owes_move(&self, owed: Option<(Epoch, i64)>) -> Result<(), MetaError>;
    /// The lease (`epoch`, `expires_unix_ms`) this node last issued the
    /// release CAS for (`local["lease_released"]`, written before the CAS
    /// goes out; `PromiseState::released` after a restart).
    fn lease_released(&self) -> Option<(Epoch, i64)>;
    fn persist_lease_released(&self, released: Option<(Epoch, i64)>) -> Result<(), MetaError>;
    /// ADR-43 (orphan grants): the proof of the takeover claim this node
    /// made (`local["gate_orphan_proof"]`), written before its marker is
    /// shipped and read by the strand of a re-adoption of the same epoch.
    /// Only the epoch it names counts.
    fn gate_orphan_proof_persisted(&self) -> Option<(Epoch, constellation_meta::OrphanProof)>;
    fn persist_gate_orphan_proof(
        &self,
        proof: Option<(Epoch, constellation_meta::OrphanProof)>,
    ) -> Result<(), MetaError>;
    /// Review round 2 (SHOULD-2): the records of the takeover claim's marker
    /// (`local["gate_marker"]`), written with the orphan proof before the
    /// marker ships; the claimant's strand judges its own member copies by
    /// the marker that landed, also after a restart. Only the epoch it names
    /// counts.
    fn gate_marker_persisted(&self) -> Option<(Epoch, Vec<constellation_meta::LogRecord>)>;
    fn persist_gate_marker(
        &self,
        marker: Option<(Epoch, &[constellation_meta::LogRecord])>,
    ) -> Result<(), MetaError>;
    /// Brehold: the lease epoch of this node's own claim whose takeover gate
    /// has not completed (`local["takeover_gate_pending"]`): written (and
    /// synced) before the claim's lease is adopted and cleared when the gate
    /// completes. A node that holds an epoch (a re-hold after a close, a
    /// restart, a late adoption) of a lease at that epoch holds it fenced:
    /// the gate's journal work did not finish, and nothing may settle or
    /// execute before it does. `Err`: unreadable; callers fail closed.
    fn takeover_gate_pending(&self) -> Result<Option<GateFact>, MetaError>;
    fn persist_takeover_gate_pending(&self, fact: Option<GateFact>) -> Result<(), MetaError>;
    /// The last claim of this node that carried a stored tail: the epoch of the lease it
    /// was about to write, and the epoch of the tail that the lease names. Synced before
    /// the lease is written, and never cleared: it says nothing once a segment of that
    /// epoch or a later one is there (`Core::claim_carries`).
    fn claim_tail(&self) -> Result<Option<GateFact>, MetaError>;
    fn persist_claim_tail(&self, claim: GateFact) -> Result<(), MetaError>;
    /// The fact, and `local["lease_released"]` cleared, in one durable write.
    fn persist_takeover_gate_claimed(&self, fact: GateFact) -> Result<(), MetaError>;
}

/// `epoch:unix ms`, as [`Replica::persist_epoch_owes_move`] and
/// [`Replica::persist_lease_released`] write it.
fn epoch_and_ms(v: &str) -> Option<(Epoch, i64)> {
    let (epoch, ms) = v.split_once(':')?;
    Some((epoch.parse().ok()?, ms.parse().ok()?))
}

impl Replica for Meta {
    fn sync(&self) -> Result<(), MetaError> {
        Meta::sync(self)
    }

    fn execute(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        tag: &LockTag,
        now: Now,
    ) -> Result<Vec<LogRecord>, MetaError> {
        execute_tagged(self, op, rid, tag, now)
    }

    fn effect_here(&self, rid: Rid) -> Result<bool, MetaError> {
        Ok(Meta::effects_installed(self, &[rid])?.contains(&rid))
    }

    fn recent_outcome(&self, rid: Rid) -> Option<Vec<LogRecord>> {
        Meta::recent_outcome(self, rid)
    }

    fn remember_outcome(&self, rid: Rid, records: &[LogRecord]) {
        Meta::remember_outcome(self, rid, records)
    }

    fn note_requester_floor(&self, node: u64, incarnation: u32, fp: FloorPins) {
        Meta::note_requester_floor(self, node, incarnation, fp)
    }

    fn journal_requester_floor(
        &self,
        node: u64,
        incarnation: u32,
        fp: &FloorPins,
    ) -> Result<(), MetaError> {
        Meta::journal_requester_floor(self, node, incarnation, fp)
    }

    fn rid_is_dead(&self, rid: Rid) -> Result<bool, MetaError> {
        Meta::rid_is_dead(self, rid)
    }

    fn journal_unvouched(&self, rid: Rid) -> Result<(), MetaError> {
        Meta::journal_unvouched(self, rid)
    }

    fn delegate_unvouched(&self, rid: Rid, gen: u64) -> Result<(), MetaError> {
        let idx = Meta::delegate_unvouched(self, rid, gen)?;
        self.session().note_stream(gen, idx);
        Ok(())
    }

    fn unvouched(&self, rid: Rid) -> Result<bool, MetaError> {
        Meta::unvouched(self, rid)
    }

    fn unvouched_in_log(&self, rid: Rid) -> Result<bool, MetaError> {
        Meta::unvouched_in_log(self, rid)
    }

    fn completed_position(&self, rid: Rid) -> Result<Option<Seq>, MetaError> {
        Meta::completed_position(self, rid)
    }

    fn completed_outcome(&self, rid: Rid) -> Result<Option<CompletedOutcome>, MetaError> {
        self.held_read(
            || FaultRow::Outcome { rid },
            Meta::completed_outcome(self, rid),
        )
    }

    fn completed_entry(&self, rid: Rid) -> Result<Option<(CompletedOutcome, u64)>, MetaError> {
        self.held_read(
            || FaultRow::Outcome { rid },
            Meta::completed_entry(self, rid),
        )
    }

    fn forwarded_awaiting_log(&self) -> Result<Vec<(Rid, FwdKind)>, MetaError> {
        Meta::forwarded_awaiting_log(self)
    }

    fn refresh_replayable(
        &self,
        node: NodeId,
        incarnation: u32,
        known: &mut constellation_meta::Replayable,
    ) -> Result<(), MetaError> {
        Meta::refresh_replayable(self, node, incarnation, known)
    }

    fn note_fwd_diverged(&self, rid: Rid, inos: &[Ino]) -> Result<(), MetaError> {
        Meta::note_fwd_diverged(self, rid, inos)
    }

    fn note_error_on_open_files(&self, inos: &[Ino]) {
        for ino in inos {
            self.locks().note_discard(*ino);
        }
    }

    fn take_fwd_diverged(&self, ino: Option<Ino>, rids: &[Rid]) -> Result<Option<Rid>, MetaError> {
        Meta::take_fwd_diverged(self, ino, rids)
    }

    fn outcome_from_log(&self, rid: Rid) -> bool {
        self.try_outcome_from_log(rid).unwrap_or(false)
    }

    fn try_outcome_from_log(&self, rid: Rid) -> Result<bool, MetaError> {
        self.held_read(
            || FaultRow::Outcome { rid },
            Meta::outcome_from_log(self, rid),
        )
    }

    fn outcome_row(&self, rid: Rid) -> Option<constellation_meta::OutcomeRow> {
        self.must_read_as(&FaultRow::Outcome { rid }, || Meta::outcome_row(self, rid))
    }

    fn try_outcome_row(
        &self,
        rid: Rid,
    ) -> Result<Option<constellation_meta::OutcomeRow>, MetaError> {
        self.held_read(|| FaultRow::Outcome { rid }, Meta::outcome_row(self, rid))
    }

    fn entry_as_record(&self, parent: Ino, name: &str) -> Option<LogRecord> {
        Meta::entry_as_record(self, parent, name).ok().flatten()
    }

    fn manifest(&self, ino: Ino) -> Option<Vec<u8>> {
        Meta::must_manifest(self, ino)
    }

    fn lookup_ino(&self, parent: Ino, name: &str) -> Option<Ino> {
        Meta::owned_child_ino(self, parent, name)
    }

    fn names_of_ino(&self, ino: Ino, limit: usize) -> constellation_meta::NamePrefix {
        Meta::names_of_ino(self, ino, limit)
    }

    fn end_step(&self, step: constellation_meta::StepWaits) {
        Meta::end_step(self, step);
    }

    fn set_ownership_wait(&self, limit: std::time::Duration) {
        Meta::set_ownership_wait(self, limit);
    }

    fn linked_victims(&self, op: &MutateOp) -> Vec<Ino> {
        let names: Vec<(Ino, &str)> = match op {
            MutateOp::Unlink { parent, name } => vec![(*parent, name)],
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            } => vec![(*parent, name), (*new_parent, new_name)],
            _ => return Vec::new(),
        };
        let mut out: Vec<Ino> = names
            .into_iter()
            .filter_map(|(parent, name)| Meta::must_entry(self, parent, name))
            // (An inode with no row here is taken as one with other names.)
            .filter(|(_, attr)| {
                attr.as_ref().is_none_or(|a| {
                    a.kind != constellation_fs_core::types::InodeKind::Dir && a.nlink > 1
                })
            })
            .map(|(ino, _)| ino)
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }

    fn unshipped_overlaps(&self, keys: &TouchSet) -> bool {
        Meta::unshipped_overlaps(self, keys)
    }

    fn speculation_touches(&self, keys: &TouchSet) -> bool {
        // An error reads as "touched": the reply then waits for the log.
        Meta::speculation_touches(self, keys).unwrap_or(true)
    }

    fn inbox_ack_covers(&self, ack: InboxAck) -> Result<bool, MetaError> {
        let row = || FaultRow::InboxAck {
            epoch: ack.epoch,
            node: ack.node,
        };
        let drained = self.held_read(row, Meta::inbox_ack(self, ack.epoch, ack.node))?;
        Ok(drained.is_some_and(|w| w.covers(ack.n, ack.i)))
    }

    fn journal_inbox_ack(&self, ack: InboxAck, op: Option<&MutateOp>) -> Result<(), MetaError> {
        Meta::journal_inbox_ack(self, ack, op)
    }

    fn execute_inbox(
        &self,
        ack: InboxAck,
        op: &MutateOp,
        rid: Rid,
        tag: &LockTag,
        now: Now,
    ) -> Result<Vec<LogRecord>, MetaError> {
        let armed = Meta::pending_inbox_ack(self, ack);
        let r = execute_tagged(self, op, Some(rid), tag, now);
        drop(armed);
        if r.is_ok() {
            self.note_ack_journaled(ack);
        }
        r
    }

    fn journal_inbox_refusal(
        &self,
        rid: Rid,
        code: Code,
        ack: InboxAck,
        op: Option<&MutateOp>,
    ) -> Result<(), MetaError> {
        Meta::journal_inbox_refusal(self, rid, code, ack, op)
    }

    fn journal_refusal(
        &self,
        rid: Rid,
        code: Code,
        op: Option<&MutateOp>,
    ) -> Result<(), MetaError> {
        Meta::journal_refusal(self, rid, code, op)
    }

    fn rid_behind_lost_chunk(&self, rid: Rid) -> bool {
        Meta::rid_behind_lost_chunk(self, rid)
    }

    fn rid_pending_uploaders(&self, rid: Rid) -> Option<std::collections::BTreeSet<u64>> {
        Meta::rid_pending_uploaders(self, rid)
    }

    fn rid_released_by_decided_drop(&self, rid: Rid) -> bool {
        Meta::rid_released_by_decided_drop(self, rid)
    }

    fn journal_next_seq(&self) -> Result<u64, MetaError> {
        Meta::journal_next_seq(self)
    }

    fn journal_acked_seq(&self) -> Result<u64, MetaError> {
        Meta::journal_acked_seq(self)
    }

    fn journal_unshipped_through(&self, upto: u64) -> Result<bool, MetaError> {
        Meta::journal_unshipped_through(self, upto)
    }
    fn journal_root_bound(&self) -> u64 {
        Meta::journal_root_bound(self)
    }
    fn journal_root_rows_through(
        &self,
        upto: u64,
    ) -> Result<Vec<(u64, constellation_meta::TouchSet)>, MetaError> {
        Meta::journal_root_rows_through(self, upto)
    }
    fn journal_rows_at(
        &self,
        firsts: &std::collections::BTreeSet<u64>,
    ) -> Result<Vec<(u64, constellation_meta::TouchSet)>, MetaError> {
        Meta::journal_rows_at(self, firsts)
    }
    fn journal_held_back(&self) -> Result<std::collections::BTreeSet<u64>, MetaError> {
        Meta::journal_held_back(self)
    }
    fn delegation_end_held_back(&self) -> Result<bool, MetaError> {
        Meta::delegation_end_held_back(self)
    }

    fn adopt_streamed(&self, rid: Rid, op: &MutateOp, tag: &LockTag) -> Result<bool, MetaError> {
        Meta::adopt_streamed(self, rid, op, tag)
    }

    fn install_shadow(
        &self,
        rid: Rid,
        epoch: Epoch,
        gen: u64,
        op: &MutateOp,
        tag: &LockTag,
        records: &[LogRecord],
        answer: (bool, Option<i64>),
    ) -> Result<ShadowInstall, MetaError> {
        Meta::install_shadow_answered(self, rid, epoch, gen, op, tag, records, answer)
    }

    fn install_hint(
        &self,
        rid: Rid,
        records: &[LogRecord],
        at: Position,
        epoch: Epoch,
        gen: u64,
        committed: bool,
    ) -> Result<HintInstall, MetaError> {
        Meta::install_hint_committed(self, Some(rid), records, at, epoch, gen, committed)
    }

    fn has_outstanding_speculation(&self) -> bool {
        Meta::has_outstanding_speculation(self)
    }

    fn strand_deposed(&self, floor: Epoch, own_stream: bool) -> Result<Stranded, MetaError> {
        Meta::strand_deposed_with(self, floor, own_stream)
    }

    fn strand_appended_below(&self, floor: Epoch) -> Result<Stranded, MetaError> {
        Meta::strand_appended_below(self, floor)
    }

    fn uncaptured_tx_count(&self) -> Result<u64, MetaError> {
        Meta::uncaptured_tx_count(self)
    }

    fn strand_below_epoch(&self, epoch: Epoch) -> Result<Stranded, MetaError> {
        Meta::strand_below_epoch(self, epoch)
    }

    fn reship_at_takeover(
        &self,
        strand: Option<constellation_meta::StrandArgs<'_>>,
        tail: Option<constellation_meta::TailArgs>,
    ) -> Result<constellation_meta::ReshipReport, MetaError> {
        Meta::reship_at_takeover(self, strand, tail)
    }

    fn reship_epochs_at_takeover(
        &self,
        strand: Option<constellation_meta::StrandArgs<'_>>,
        tails: &[constellation_meta::TailArgs],
    ) -> Result<constellation_meta::ReshipReport, MetaError> {
        Meta::reship_epochs_at_takeover(self, strand, tails)
    }

    fn strand_recalled_speculation(&self, gen: u64) -> Result<Stranded, MetaError> {
        Meta::strand_recalled_speculation(self, gen)
    }

    fn deps_lost(&self, deps: &Position) -> bool {
        self.deps_lost_deps(deps)
    }

    fn note_void_cut(&self, gen: u64, cut: u64) {
        self.session().note_void_cut(gen, cut)
    }

    fn void_cut(&self, gen: u64) -> Option<u64> {
        self.session().void_cut(gen)
    }

    fn note_streamed(&self, pos: JournalPos) {
        self.session().note_streamed(pos)
    }

    fn clear_streamed(&self) {
        self.session().clear_streamed()
    }

    fn queue_snapshot(
        &self,
    ) -> Result<std::sync::Arc<constellation_meta::QueueSnapshot>, MetaError> {
        self.held_read(|| FaultRow::ReplayQueue, Meta::queue_snapshot(self))
    }

    fn strand_stale_shadows(&self, before_ms: i64) -> Result<Stranded, MetaError> {
        Meta::strand_stale_shadows(self, before_ms)
    }

    fn drop_held(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: &constellation_meta::DropPreview,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        sequencer: bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError> {
        Meta::drop_held_knowing(
            self,
            ino,
            now_unix,
            remote,
            Some(seen),
            unanswered,
            live_ops,
            sessions,
            sequencer,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn drop_held_in_stream(
        &self,
        ino: Ino,
        now_unix: i64,
        remote: bool,
        seen: &constellation_meta::DropPreview,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        holds: &dyn Fn(u64) -> bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError> {
        Meta::drop_held_in_stream(
            self,
            ino,
            now_unix,
            remote,
            Some(seen),
            unanswered,
            live_ops,
            sessions,
            holds,
        )
    }

    fn drop_plan_of(&self, ino: Ino) -> Result<Option<Option<(u64, u64)>>, MetaError> {
        self.held_read(|| FaultRow::DropPlans, Meta::drop_plan_of(self, ino))
    }

    fn stream_drop_pending(&self, gen: u64) -> bool {
        Meta::stream_drop_pending(self, gen)
    }

    fn drop_held_apply(
        &self,
        ino: Ino,
        now_unix: i64,
        unanswered: &dyn Fn(Rid) -> bool,
        live_ops: &dyn Fn(&replicix_chunkfmt::ChunkHash) -> Vec<Rid>,
        sessions: &constellation_meta::LiveSessions,
        sequencer: bool,
    ) -> Result<constellation_meta::DroppedHeld, MetaError> {
        Meta::drop_held_apply(
            self, ino, now_unix, unanswered, live_ops, sessions, sequencer,
        )
    }

    fn own_drop_segment(
        &self,
        epoch: Epoch,
        records: &[LogRecord],
        rows: &[u64],
    ) -> Result<bool, MetaError> {
        Meta::own_drop_segment(self, epoch, records, rows)
    }

    fn drop_held_cancel(&self, ino: Ino) -> Result<(), MetaError> {
        Meta::drop_held_cancel(self, ino)
    }

    fn drop_plans(&self) -> Result<Vec<(Ino, u64, u64, bool)>, MetaError> {
        Meta::drop_plans(self)
    }

    fn drop_plans_known(&self) -> Vec<(Ino, u64, u64, bool)> {
        self.must_read_as(&FaultRow::DropPlans, || Meta::drop_plans(self))
    }

    fn drop_plan_shipped(&self, ino: Ino) -> Result<bool, MetaError> {
        self.held_read(|| FaultRow::DropPlans, Meta::drop_plan_shipped(self, ino))
    }

    fn drop_plan_names_rid(&self, rid: Rid) -> bool {
        Meta::drop_plan_names_rid(self, rid)
    }

    fn pending_replays(&self) -> Result<Vec<StrandedOp>, MetaError> {
        self.held_read(|| FaultRow::ReplayQueue, Meta::pending_replays(self))
    }

    fn forget_replay(&self, queue_seq: u64) -> Result<(), MetaError> {
        Meta::forget_replay(self, queue_seq)
    }

    fn forget_accepted_replay(&self, queue_seq: u64) -> Result<bool, MetaError> {
        Meta::forget_accepted_replay(self, queue_seq)
    }

    fn mark_replay_unacked(&self, queue_seq: u64) -> Result<(), MetaError> {
        Meta::mark_replay_unacked(self, queue_seq)
    }

    fn mark_replay_refused(
        &self,
        queue_seq: u64,
        reason: String,
        dropped: bool,
    ) -> Result<(), MetaError> {
        Meta::mark_replay_refused(
            self,
            queue_seq,
            constellation_meta::Refusal {
                reason,
                ts_unix: constellation_fs_core::types::now_ns() / 1_000_000_000,
            },
            dropped,
        )
    }

    fn set_replay_aside(&self, queue_seq: u64, reason: String) -> Result<(), MetaError> {
        Meta::set_replay_aside(
            self,
            queue_seq,
            constellation_meta::Refusal {
                reason,
                ts_unix: constellation_fs_core::types::now_ns() / 1_000_000_000,
            },
        )
    }

    fn replay_stream(&self, queued: &constellation_meta::StrandedOp) -> Result<u64, MetaError> {
        Meta::replay_stream(self, queued)
    }

    fn late_replay_text(
        &self,
        queued: &constellation_meta::StrandedOp,
    ) -> Result<String, MetaError> {
        Meta::late_replay_text(self, queued)
    }

    fn not_carried_out_text(
        &self,
        queued: &constellation_meta::StrandedOp,
        why: &str,
    ) -> Result<String, MetaError> {
        Meta::not_carried_out_text(self, queued, why)
    }

    fn replay_may_run_here(
        &self,
        queued: &constellation_meta::StrandedOp,
        at: Option<Epoch>,
    ) -> Result<bool, MetaError> {
        Meta::replay_may_run_here(self, queued, at)
    }

    fn last_own_epoch(&self) -> Result<Epoch, MetaError> {
        Meta::last_own_epoch(self)
    }

    fn note_own_claim(
        &self,
        epoch: Epoch,
        replaced: Option<(Epoch, bool)>,
    ) -> Result<(), MetaError> {
        Meta::note_own_claim(self, epoch, replaced)
    }

    fn note_hold_moves(&self, at: Epoch) -> Result<(), MetaError> {
        Meta::note_hold_moves(self, at)
    }

    fn applied_seq(&self) -> Result<Seq, MetaError> {
        Meta::applied_seq(self)
    }

    fn applied_seq_known(&self) -> Seq {
        self.must_applied_seq()
    }

    fn applied_epoch(&self) -> Epoch {
        self.must_applied_pos().map_or(0, |pos| pos.epoch)
    }

    fn row_in_log(&self, epoch: Epoch, jseq: u64) -> bool {
        self.session().row_in_log(epoch, jseq)
    }

    fn row_dropped(&self, epoch: Epoch, row: &BackupTx) -> Result<bool, MetaError> {
        Meta::row_dropped(self, epoch, row)
    }
    fn dropped_span(&self, epoch: Epoch, seq: u64) -> Result<Option<(u64, u64)>, MetaError> {
        Meta::dropped_span(self, epoch, seq)
    }

    fn log_names_seq(&self, epoch: Epoch, seq: u64) -> Result<bool, MetaError> {
        Meta::log_names_seq(self, epoch, seq)
    }

    fn log_carries_through(&self, epoch: Epoch, through: u64) -> Result<bool, MetaError> {
        Meta::log_carries_through(self, epoch, through)
    }

    fn tail_owed(&self, epoch: Epoch) -> Result<bool, MetaError> {
        Meta::tail_owed(self, epoch)
    }

    fn applied_jseq_of(&self, epoch: Epoch) -> Result<u64, MetaError> {
        Ok(self
            .held_read(|| FaultRow::Applied, Meta::applied_pos(self))?
            .filter(|pos| pos.epoch == epoch)
            .map_or(0, |pos| pos.jseq))
    }

    fn held_summary(&self) -> constellation_meta::HeldSummary {
        Meta::held_summary(self)
    }

    fn journal_len(&self) -> Result<u64, MetaError> {
        MetaStore::journal_len(self)
    }

    fn journal_is_empty(&self) -> Result<bool, MetaError> {
        let empty = MetaStore::journal_is_empty(self);
        #[cfg(test)]
        if let Some(meanwhile) = hold_faults::AFTER_A_LOOK.with(std::cell::Cell::take) {
            meanwhile(self);
        }
        empty
    }

    fn journal_is_empty_for_good(&self) -> Result<bool, MetaError> {
        let empty = Meta::journal_is_empty_for_good(self);
        #[cfg(test)]
        if let Some(meanwhile) = hold_faults::AFTER_THE_LAST_LOOK.with(std::cell::Cell::take) {
            meanwhile(self);
        }
        empty
    }

    fn take_journal(&self, max: usize) -> Result<JournalBatch, MetaError> {
        Ok(Meta::take_journal_grouped(self, max)?
            .into_iter()
            .next()
            .map(|(_, batch)| batch)
            .unwrap_or_default())
    }

    fn whole_tx_prefix(&self, batch: &JournalBatch, want: usize) -> Result<usize, MetaError> {
        Meta::whole_tx_prefix(self, batch, want)
    }

    fn journal_head_matching(&self, records: &[LogRecord]) -> Result<Option<Vec<u64>>, MetaError> {
        let journaled: Vec<&LogRecord> = records
            .iter()
            .filter(|r| !matches!(r, LogRecord::Atime { .. }))
            .collect();
        Meta::match_own_segment(self, &journaled)
    }

    fn ack_journal(
        &self,
        seqs: &[u64],
        origins: &[(u64, u64)],
        at: Seq,
        segment: Option<(JournalPos, &[LogRecord])>,
    ) -> Result<(), MetaError> {
        // The position is kept across a restart (see `Meta::open`).
        Meta::ack_shipped(self, seqs, at, segment)?;
        let pos = segment.map(|(pos, _)| pos);
        // The rows this holder shipped are in the log as a subscriber's
        // segment names them: those above `pos` (shipped ahead of a held
        // one) read as carried after the epoch moves on, when this node
        // claims a later tenure and merges the kept rows of its own
        // (metered-shared+links seed 1781).
        self.session().advance_rows(at, pos, seqs);
        // ADR-69: the rows this node shipped are in the log from `at` on:
        // their origins raise `shipped`, now that `applied_seq` covers the
        // segment.
        self.session().note_shipped_batch(origins, &[]);
        Ok(())
    }

    fn ack_own_marker(
        &self,
        at: Seq,
        pos: JournalPos,
        records: &[LogRecord],
    ) -> Result<(), MetaError> {
        Meta::ack_own_marker(self, at, pos, records)?;
        self.session().advance_rows(at, Some(pos), &[]);
        Ok(())
    }

    fn apply_shipped(
        &self,
        own: bool,
        seq: Seq,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
        origins: &[(u64, u64)],
        records: &[LogRecord],
    ) -> Result<Applied, MetaError> {
        let pending = Meta::pending_touches_besides(self, if own { rows } else { &[] })?;
        let applied = Meta::apply_shipped_rows(
            self, own, seq, epoch, through, rows, origins, records, &pending,
        )
        .inspect_err(|_| {
            // The tail asks for the segment again: for ever, if it is
            // the applied position that does not read.
            let _ = self.held_read(|| FaultRow::Applied, Meta::applied_pos(self));
        })?;
        self.note_foreign_applied(records);
        // Plan 30 §M11: the per-generation applied index, and the void
        // rule for a recalled generation (its cut is what this replica
        // holds of it now: everything appended is before the record).
        for (gen, idx) in origins {
            self.session().note_stream(*gen, *idx);
            // A row of a voided generation the log carries after all is
            // not lost (see `note_void_cut`).
            if *gen != 0 && self.session().is_voided(*gen) {
                self.session().note_void_cut(*gen, *idx);
            }
        }
        // ADR-59 part B (drop contiguity): a `DropHeld`'s fills are the log's
        // rows of their streams, each at its place in the stream's order.
        for (gen, idx) in records.iter().flat_map(|rec| rec.stream_fills()) {
            self.session().note_stream_fill(*gen, *idx);
        }
        for rec in records {
            let gen = match rec {
                // Plan 43 C2: the record carries the cut: every replica
                // voids the generation at it, not at what it holds.
                LogRecord::DelegateNodeEnded { gen, through, .. } => {
                    self.session().void_stream(*gen, *through);
                    self.session().note_void_cut(*gen, *through);
                    // The cut kept for a restart and for an install that
                    // waits for this end (`Meta::deleg_gens_awaiting_end`)
                    // is written in the segment's own transaction
                    // (`apply_segment_rows`), also when the record was
                    // installed from the root's stream before and the
                    // segment did not apply it again.
                    *gen
                }
                _ => continue,
            };
            // Phase 2b: the read delegations its delegate granted,
            // and the tail its backup held, are over.
            self.read_delegations()
                .void_gen_epoch(crate::core::DELEG_READ_EPOCH_BASE + gen);
            let _ = Meta::deleg_backup_clear(self, gen);
        }
        // Plan 30 §M8: a newer epoch voids the delegations an older
        // holder granted (each was capped by that holder's lease, which is
        // the safety argument; this only stops honouring them sooner).
        self.read_delegations().void_below_epoch(epoch);
        // Plan 30 §M9 × §M6: a sealed backup's takeover marker; the
        // predecessor's acknowledged tail follows it.
        if records.iter().any(|r| {
            // (A `TailFollowsThrough` reaching nothing declares that no tail
            // follows: nothing is owed.)
            matches!(
                r,
                LogRecord::TailFollows { .. } | LogRecord::TailFollowsThrough { through: 1.., .. }
            )
        }) {
            self.session().owe(JournalPos {
                epoch,
                jseq: through,
            });
        }
        self.session().advance_rows(
            seq,
            Some(JournalPos {
                epoch,
                jseq: through,
            }),
            rows,
        );
        // ADR-69: the log this replica applied carries these streams now
        // (after `advance_rows`: `applied_seq` covers the segment).
        let fills: Vec<(u64, u64)> = records
            .iter()
            .flat_map(|rec| rec.stream_fills())
            .copied()
            .collect();
        self.session().note_shipped_batch(origins, &fills);
        Ok(Applied {
            stranded: applied.stranded,
            skipped: applied.skipped,
            retired: applied.retired,
            inserted_before_local: applied.inserted_before_local,
            member: applied.member,
        })
    }

    fn delegation_table(&self) -> DelegationTable {
        Meta::delegation_table(self)
    }

    fn deleg_group(
        &self,
        gen: u64,
    ) -> Result<Option<constellation_meta::delegation::NodeGroupRow>, MetaError> {
        Meta::deleg_group(self, gen).inspect_err(|error| {
            tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading a delegation's group failed");
        })
    }

    fn deleg_leaves(
        &self,
    ) -> Result<std::collections::BTreeMap<u64, constellation_meta::delegation::LeaveRow>, MetaError>
    {
        Meta::deleg_leaves(self).inspect_err(|error| {
            tracing::warn!(%error, "reading the delegation leave rows failed");
        })
    }

    fn resolve_ownership(&self, keys: &TouchSet) -> Ownership {
        Meta::resolve_ownership(self, keys)
    }

    fn delegate_execute(
        &self,
        op: &MutateOp,
        rid: Option<Rid>,
        gen: u64,
        deps: Position,
        tag: &LockTag,
        now: Now,
    ) -> Result<(Vec<LogRecord>, u64), MetaError> {
        let (records, idx) = Meta::delegate_execute(self, op, rid, gen, deps, tag, now)?;
        self.session().note_stream(gen, idx);
        Ok((records, idx))
    }

    fn delegate_release(
        &self,
        records: &[LogRecord],
        gen: u64,
        deps: Position,
    ) -> Result<u64, MetaError> {
        let idx = Meta::delegate_release(self, records, gen, deps)?;
        self.session().note_stream(gen, idx);
        Ok(idx)
    }

    fn apply_delegate_tx(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        gen: u64,
        idx: u64,
        deps: Position,
    ) -> Result<bool, MetaError> {
        let applied = Meta::apply_delegate_tx(self, records, rid, gen, idx, deps)?;
        self.session().note_stream(gen, idx);
        Ok(applied)
    }

    fn delegate_cut(
        &self,
        node: u64,
        gen: u64,
        dirs: &[Ino],
        at: u64,
        deps: Position,
    ) -> Result<u64, MetaError> {
        let idx = Meta::delegate_cut(self, node, gen, dirs, at, deps)?;
        self.session().note_stream(gen, idx);
        Ok(idx)
    }

    fn settle_at_cut(&self, keys: &TouchSet) -> bool {
        Meta::settle_at_cut(self, keys)
    }

    fn own_cut_dirs(&self, gen: u64) -> std::collections::BTreeSet<Ino> {
        Meta::own_cut_dirs(self, gen)
    }

    fn deleg_released_whole(&self, gen: u64) -> Result<bool, MetaError> {
        Meta::released_whole(self, gen)
    }

    fn delegation_table_folded(&self) -> DelegationTable {
        Meta::delegation_table_folded(self)
    }

    fn take_deleg_exec_in_cut(&self) -> u64 {
        Meta::take_deleg_exec_in_cut(self)
    }

    fn take_deleg_append_skipped(&self) -> u64 {
        Meta::take_deleg_append_skipped(self)
    }

    fn take_deleg_append_uncompleted(&self) -> u64 {
        Meta::take_deleg_append_uncompleted(self)
    }

    fn set_append_over_refusal_stop(&self, stop: bool) {
        Meta::set_append_over_refusal_stop(self, stop)
    }

    fn take_deleg_append_over_refusal(&self) -> u64 {
        Meta::take_deleg_append_over_refusal(self)
    }

    fn take_recent_over_cap(&self) -> u64 {
        Meta::take_recent_over_cap(self)
    }

    fn delegate_txs_from(&self, gen: u64, from_idx: u64, max_rows: usize) -> Vec<DelegateTx> {
        // (No row at or past `from_idx` says they left the journal, so they
        // shipped: not what a failed read may say.)
        self.must_read_as(&FaultRow::Journal, || {
            Meta::delegate_txs_from(self, gen, from_idx, max_rows)
        })
    }

    fn delegate_refusal(
        &self,
        rid: Rid,
        code: Code,
        gen: u64,
        deps: Position,
    ) -> Result<(), MetaError> {
        let idx = Meta::delegate_refusal(self, rid, code, gen, deps)?;
        self.session().note_stream(gen, idx);
        Ok(())
    }

    fn try_journal_origins(&self, seqs: &[u64]) -> Result<Vec<(u64, u64)>, MetaError> {
        Meta::journal_origins(self, seqs)
    }

    fn journal_origins(&self, seqs: &[u64]) -> Vec<(u64, u64)> {
        Meta::journal_origins(self, seqs).unwrap_or_else(|e| {
            // (Read as rows of no origin: an op is held a little longer
            // for `shipped` not rising, never sent short.)
            tracing::debug!(error = %e, "the journal's delegation origins could not be read");
            vec![(0, 0); seqs.len()]
        })
    }

    fn journal_has_undelegated(&self) -> bool {
        Meta::journal_has_undelegated(self).unwrap_or(true)
    }

    fn next_delegation_gen(&self, epoch: u64, at_least: u64) -> Result<u64, MetaError> {
        Meta::next_delegation_gen(self, epoch, at_least)
    }

    fn applied_position(&self) -> Position {
        self.session().applied()
    }

    fn reaches(&self, deps: &Position) -> bool {
        self.reaches_deps(deps)
    }

    fn reaches_streams(&self, deps: &Position) -> bool {
        self.reaches_streams_deps(deps)
    }

    fn note_stream(&self, gen: u64, idx: u64) {
        self.session().note_stream(gen, idx)
    }

    fn delegate_tx_pending(&self, gen: u64, idx: u64) -> Option<bool> {
        Meta::delegate_tx_pending(self, gen, idx).ok()
    }

    fn stream_row_waits_for(&self, gen: u64, idx: u64) -> Option<(Ino, Option<NodeId>)> {
        Meta::stream_row_waits_for(self, gen, idx).ok().flatten()
    }

    fn holder_append_of(&self, gen: u64, idx: u64) -> Result<Option<u64>, MetaError> {
        Meta::holder_append_of(self, gen, idx)
    }

    fn holder_append_tip(&self) -> u64 {
        Meta::holder_append_tip(self)
    }

    fn oldest_cause(&self) -> Option<constellation_meta::CauseRow> {
        Meta::oldest_cause(self).ok().flatten()
    }

    fn stranded_causes(
        &self,
        gen: u64,
        rests_on: Option<constellation_meta::JournalPos>,
        replay: Option<Rid>,
    ) -> Result<constellation_meta::StreamPremise, MetaError> {
        Meta::stranded_causes(self, gen, rests_on, replay)
    }

    fn taken_back_ahead(&self, rid: Rid) -> Result<bool, MetaError> {
        Meta::taken_back_ahead(self, Some(rid))
    }

    fn past_tenure_position(&self) -> Result<Option<JournalPos>, MetaError> {
        Meta::past_tenure_position(self)
    }

    fn stream_premise(
        &self,
        gen: u64,
        deps: &Position,
        op: Option<&MutateOp>,
        group_through: u64,
    ) -> Result<constellation_meta::StreamPremise, MetaError> {
        Meta::stream_premise(self, gen, deps, op, group_through)
    }

    fn unshipped_append_tips(
        &self,
        held: &dyn Fn(u64) -> bool,
    ) -> Result<Vec<(u64, u64)>, MetaError> {
        Meta::unshipped_append_tips(self, held)
    }

    fn max_journal_seq(&self) -> Option<u64> {
        Meta::max_journal_seq(self).ok()
    }

    fn max_journal_seq_known(&self) -> u64 {
        self.must_read_row("the journal's highest seq", || Meta::max_journal_seq(self))
    }

    fn holder_appends(&self, gen: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        Meta::holder_appends(self, gen)
    }
    fn holder_appends_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        Meta::holder_appends_from(self, gen, from)
    }
    fn stream_rows_from(&self, gen: u64, from: u64) -> Result<Vec<(u64, u64)>, MetaError> {
        Meta::stream_rows_from(self, gen, from)
    }

    fn deleg_backup_append(&self, gen: u64, txs: &[DelegateTx], in_log_cap: u64) -> Option<u64> {
        // (A log index that cannot be read counts from 0: the
        // acknowledgement then covers less, never more. `in_log_cap`:
        // below this node's own unshipped appends of the stream, when it
        // is the generation's root as well.)
        let in_log = Meta::log_stream_idx(self, gen).unwrap_or(0).min(in_log_cap);
        match Meta::deleg_backup_append(self, gen, in_log, txs) {
            Ok(acked) => Some(acked),
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "persisting a delegate backup's append failed; not answering");
                None
            }
        }
    }

    fn deleg_backup_tail(&self, gen: u64) -> Option<Vec<DelegateTx>> {
        match Meta::deleg_backup_tail(self, gen) {
            Ok(tail) => Some(tail),
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading a delegate backup's tail failed");
                None
            }
        }
    }

    fn deleg_backup_seal(&self, gen: u64) -> bool {
        match Meta::deleg_backup_seal(self, gen) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "persisting a delegate backup's seal failed");
                false
            }
        }
    }

    fn deleg_backup_holds_any(&self, gen: u64) -> Option<bool> {
        match Meta::deleg_backup_holds_any(self, gen) {
            Ok(held) => Some(held),
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading what a delegate backup holds failed");
                None
            }
        }
    }

    fn may_be_retired(&self) -> bool {
        Meta::may_be_retired(self).unwrap_or_else(|error| {
            tracing::warn!(%error, "reading whether this node was retired failed");
            true
        })
    }

    fn held_for_others(&self) -> Result<constellation_meta::HeldForOthers, MetaError> {
        Meta::held_for_others(self)
    }

    fn streamed_extent(&self) -> Result<constellation_meta::StreamedExtent, MetaError> {
        Meta::streamed_extent(self)
    }

    fn streamed_left(
        &self,
        extent: &constellation_meta::StreamedExtent,
    ) -> Result<std::collections::BTreeMap<Epoch, u64>, MetaError> {
        Meta::streamed_left(self, extent)
    }

    fn deleg_backup_sealed(&self, gen: u64) -> Option<bool> {
        match Meta::deleg_backup_sealed(self, gen) {
            Ok(sealed) => Some(sealed),
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading a delegate backup's seal failed");
                None
            }
        }
    }

    fn deleg_backup_clear(&self, gen: u64) {
        let _ = Meta::deleg_backup_clear(self, gen);
    }

    fn deleg_prev_roots(&self, gen: u64) -> Option<Vec<u64>> {
        Meta::deleg_prev_roots(self, gen).ok()
    }

    fn deleg_prev_roots_known(&self, gen: u64) -> Vec<u64> {
        self.must_read_row("the previous roots to seal", || {
            Meta::deleg_prev_roots(self, gen)
        })
    }

    fn set_deleg_prev_roots(&self, gen: u64, nodes: &[u64]) -> bool {
        match Meta::set_deleg_prev_roots(self, gen, nodes) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "persisting the previous roots to seal failed");
                false
            }
        }
    }

    fn stream_applied(&self, gen: u64) -> u64 {
        self.session().stream_applied(gen)
    }

    fn stream_fills_past(&self, gen: u64, idx: u64) -> u64 {
        self.must_read_row("the positions of a delegation that a drop fills", || {
            Meta::stream_fills_past(self, gen, idx)
        })
    }

    fn log_stream_idx(&self, gen: u64) -> u64 {
        Meta::log_stream_idx(self, gen).unwrap_or(0)
    }

    fn try_log_stream_idx(&self, gen: u64) -> Result<u64, MetaError> {
        Meta::log_stream_idx(self, gen)
    }

    fn log_stream_idx_known(&self, gen: u64) -> u64 {
        self.must_read_row("a delegation's log index", || {
            Meta::log_stream_idx(self, gen)
        })
    }

    fn delegate_idx(&self, gen: u64) -> u64 {
        self.must_read_as(&FaultRow::StreamIndex { gen }, || {
            Meta::delegate_idx(self, gen)
        })
    }

    fn delegate_assigned(&self, gen: u64) -> Option<bool> {
        Meta::delegate_idx(self, gen).ok().map(|i| i > 0)
    }

    fn journal_own_gens(&self) -> Result<Vec<u64>, MetaError> {
        Meta::journal_own_gens(self)
    }

    fn release_unlogged(&self) -> Result<bool, MetaError> {
        Meta::release_unlogged(self)
    }

    fn journal_own_gens_known(&self) -> Vec<u64> {
        self.must_read_row("the journal's own generations", || {
            Meta::journal_own_gens(self)
        })
    }

    fn settle_tagged_writes(&self) -> bool {
        Meta::settle_tagged_writes(self)
    }

    fn settle_tagged_writes_at_release(&self) -> bool {
        Meta::settle_tagged_writes_at_release(self)
    }

    fn end_stream_at_release(&self, gen: u64) -> Result<u64, MetaError> {
        Meta::end_stream_at_release(self, gen)
    }

    fn deleg_ended_at_gate_known(&self, gen: u64) -> bool {
        Meta::deleg_ended_at_gate(self, gen).unwrap_or_else(|e| {
            tracing::warn!(gen = %constellation_meta::delegation::GenLabel::of(gen), error = %e, "gate-ended mark unreadable; taking it as not set");
            false
        })
    }

    fn deleg_ended_at_gate(&self, gen: u64) -> bool {
        // An unreadable mark is taken as set: the cost is a generation
        // ended early, not a stream that never drains.
        Meta::deleg_ended_at_gate(self, gen).unwrap_or_else(|e| {
            tracing::warn!(gen = %constellation_meta::delegation::GenLabel::of(gen), error = %e, "gate-ended mark unreadable; taking it as set");
            true
        })
    }

    fn deleg_backed(&self, gen: u64) -> bool {
        Meta::deleg_backed(self, gen).unwrap_or_else(|e| {
            tracing::warn!(gen = %constellation_meta::delegation::GenLabel::of(gen), error = %e, "backed mark unreadable; taking it as set");
            true
        })
    }

    fn mark_deleg_backed(&self, gen: u64) -> bool {
        Meta::mark_deleg_backed(self, gen)
            .inspect_err(|e| {
                tracing::warn!(gen = %constellation_meta::delegation::GenLabel::of(gen), error = %e, "backed mark not written; no backup is listed before it is");
            })
            .is_ok()
    }

    fn deleg_claim_replayed(&self, gen: u64) -> bool {
        // An unreadable mark is taken as set: the cost is a release row not
        // journaled (counted, the end cuts as before), not one behind rows
        // the log lacks.
        Meta::deleg_claim_replayed(self, gen).unwrap_or_else(|e| {
            tracing::warn!(gen = %constellation_meta::delegation::GenLabel::of(gen), error = %e, "claim-replayed mark unreadable; taking it as set");
            true
        })
    }

    fn deleg_grants_uncommitted(&self) -> Result<std::collections::BTreeSet<u64>, String> {
        Meta::uncommitted_streamed_grants(self).map_err(|e| e.to_string())
    }

    fn deleg_note_held(&self, gen: u64, boot: u64) -> bool {
        match Meta::deleg_note_held(self, gen, boot) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "recording a delegation's grant failed");
                false
            }
        }
    }

    fn deleg_held_on_another_boot(&self, gen: u64, boot: u64) -> bool {
        match Meta::deleg_held_boot(self, gen) {
            // Boot id 0 is unknown (no `/proc` boot id, a platform without
            // one): never the same boot, as a boot stamp's
            // (`Now::wait_of_stamp`).
            Ok(held) => held.is_some_and(|b| b == 0 || boot == 0 || b != boot),
            Err(error) => {
                tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading a delegation's grant record failed; taking it as another boot's");
                true
            }
        }
    }

    fn delegate_deps_from(&self, gen: u64, from: u64) -> Option<Vec<(u64, Position)>> {
        Meta::delegate_deps_from(self, gen, from)
            .map_err(|error| tracing::warn!(%error, gen = %constellation_meta::delegation::GenLabel::of(gen), "reading a stream's dependencies failed"))
            .ok()
    }

    fn deleg_gens_awaiting_end(&self, live: &std::collections::BTreeSet<u64>) -> Option<Vec<u64>> {
        Meta::deleg_gens_awaiting_end(self, live)
            .map_err(
                |error| tracing::warn!(%error, "reading the journal's ended generations failed"),
            )
            .ok()
    }

    fn void_stream(&self, gen: u64, cut: u64) {
        self.session().void_stream(gen, cut)
    }

    fn observed(&self) -> Position {
        self.session().observed()
    }

    fn deps(&self) -> Option<Position> {
        self.session().deps()
    }

    fn deps_wide(&self) -> constellation_meta::WideDeps {
        self.session().deps_wide()
    }

    fn compact_wide(
        &self,
        wide: &mut constellation_meta::WideDeps,
    ) -> constellation_meta::WideStep {
        self.compact_wide_deps(wide)
    }

    fn shipped_idx(&self, gen: u64) -> u64 {
        self.session().shipped_idx(gen)
    }

    fn frontier(&self) -> Position {
        self.session().frontier()
    }

    fn note_foreign_executed(&self, records: &[LogRecord]) {
        self.note_foreign_applied(records);
    }

    fn note_frontier(&self, pos: &Position) {
        self.session().note_frontier(pos)
    }

    fn ownership_read(
        &self,
        decide: &mut dyn FnMut(&constellation_meta::delegation::OwnershipView<'_>),
    ) -> Result<(), constellation_meta::ReadFault> {
        Meta::ownership_read(self, |rows| decide(rows))
    }

    fn namespace(&self) -> &dyn constellation_meta::delegation::Namespace {
        self
    }

    fn path_of(&self, ino: Ino) -> Result<String, MetaError> {
        Meta::path_of(self, ino)
    }

    fn skip_segment(&self, seq: Seq) -> Result<(), MetaError> {
        Meta::set_applied_seq(self, seq)?;
        self.session().advance(seq, None);
        Ok(())
    }

    fn journal_through_after(&self, seqs: &[u64]) -> Result<u64, MetaError> {
        Meta::journal_through_after(self, seqs)
    }

    fn journal_position(&self, epoch: Epoch) -> Option<JournalPos> {
        Meta::journal_position(self, epoch)
    }

    fn raise_observed(&self, pos: Position) {
        self.session().raise_observed(pos)
    }

    fn raise_observed_excusing(&self, pos: Position, excused: &[(u64, u64)]) {
        self.session().raise_observed_excusing(pos, excused)
    }

    fn reaches_observed(&self) -> bool {
        self.session().reaches_observed()
    }

    fn effects_installed(&self, rids: &[Rid]) -> std::collections::BTreeSet<Rid> {
        // An error reads as "not here": the ops' rows are then waited for.
        Meta::effects_installed(self, rids).unwrap_or_default()
    }

    fn note_covering(&self, keys: KeySet, pos: Position) {
        self.session().note_covering(keys, pos)
    }

    fn has_dirty(&self) -> bool {
        Meta::has_dirty(self)
    }

    fn take_atime(&self, max: usize) -> Result<Vec<(Ino, i64, i64)>, MetaError> {
        MetaStore::take_atime_of(self, "p0", max)
    }

    fn clear_atime(&self, inos: &[Ino]) -> Result<(), MetaError> {
        MetaStore::clear_atime(self, "p0", inos)
    }

    fn drop_atime(&self) -> Result<(), MetaError> {
        MetaStore::drop_atime_of(self, "p0")
    }

    fn atime_oldest_pending_ns(&self) -> Result<Option<i64>, MetaError> {
        MetaStore::atime_oldest_pending_ns(self, "p0")
    }

    fn read_delegations(&self) -> &ReadDelegations {
        Meta::read_delegations(self)
    }

    fn locks(&self) -> &constellation_meta::locks::LockTables {
        Meta::locks(self)
    }

    fn delegations_any(&self) -> bool {
        Meta::delegations_any(self)
    }

    fn is_under(&self, ino: Ino, dir: Ino) -> bool {
        Meta::is_under(self, ino, dir)
    }

    fn note_grant_horizon(&self, until: WaitMs, now: Now) -> bool {
        match Meta::note_grant_horizon(self, until, now) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, "persisting the read-grant horizon failed; not granting");
                false
            }
        }
    }

    fn grant_horizon_known(&self, kind: constellation_meta::readdeleg::GrantHorizon) -> WaitMs {
        Meta::grant_horizon_known(self, kind)
    }

    fn load_deleg_grant_quarantine(
        &self,
        now: Now,
        default_span_ms: i64,
    ) -> constellation_meta::readdeleg::DelegHorizon {
        Meta::load_deleg_grant_quarantine(self, now, default_span_ms)
    }

    fn settle_deleg_grant_horizon(&self, now: Now) {
        if let Err(error) = Meta::settle_deleg_grant_horizon(self, now) {
            tracing::warn!(%error, "recording that the delegate read grants have passed failed");
        }
    }

    fn note_lock_grant_horizon(&self, until: WaitMs, now: Now) -> bool {
        match Meta::note_lock_grant_horizon(self, until, now) {
            Ok(_) => true,
            Err(error) => {
                tracing::warn!(%error, "persisting the lock-grant horizon failed");
                false
            }
        }
    }

    fn load_grant_quarantine(&self, now: Now, default_span_ms: i64) -> Option<WaitMs> {
        Meta::load_grant_quarantine(self, now, default_span_ms)
    }

    fn load_lock_quarantine(&self, now: Now, default_span_ms: i64) -> Option<WaitMs> {
        Meta::load_lock_quarantine(self, now, default_span_ms)
    }

    fn file_tokens_since(&self, incarnation: u32) -> Option<u32> {
        match Meta::file_tokens_since(self, incarnation) {
            Ok(since) => Some(since),
            Err(error) => {
                tracing::warn!(%error, "reading the file-token mark failed");
                None
            }
        }
    }

    fn load_promise_issued(&self, now: Now, default_span_ms: i64) -> Option<WaitMs> {
        Meta::load_promise_issued(self, now, default_span_ms)
    }

    fn note_takeover_floor(&self, until: WaitMs, now: Now) -> bool {
        match Meta::note_takeover_floor(self, until, now) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, "persisting the takeover floor failed");
                false
            }
        }
    }

    fn load_takeover_floor(&self, now: Now, default_span_ms: i64) -> Option<WaitMs> {
        Meta::load_takeover_floor(self, now, default_span_ms)
    }

    fn clear_takeover_floor(&self) {
        if let Err(error) = Meta::clear_takeover_floor(self) {
            tracing::warn!(%error, "removing the persisted takeover floor failed");
        }
    }

    fn set_takeover_floor_pending(&self, epoch: u64) -> bool {
        match Meta::set_takeover_floor_pending(self, epoch) {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(%error, "recording the takeover floor's claim failed; not claiming");
                false
            }
        }
    }

    fn takeover_floor_pending(&self) -> constellation_meta::readdeleg::FloorMark {
        Meta::takeover_floor_mark(self)
    }

    fn clear_takeover_floor_pending(&self) {
        if let Err(error) = Meta::clear_takeover_floor_pending(self) {
            tracing::warn!(%error, "removing the takeover floor's claim mark failed");
        }
    }

    fn recall_inos_of_op(&self, op: &MutateOp) -> Vec<Ino> {
        Meta::recall_inos_of_op_now(self, op)
    }

    fn unshipped_touches_read(
        &self,
        ino: Ino,
        dir: bool,
        child: Option<(&str, Option<Ino>)>,
    ) -> bool {
        Meta::unshipped_touches_read(self, ino, dir, child)
    }

    fn unshipped_touches_inos(&self, inos: &[Ino]) -> bool {
        Meta::unshipped_touches_inos(self, inos)
    }

    fn children_ahead(&self, parent: Ino, from: Option<&str>, limit: usize) -> Vec<(Ino, bool)> {
        use constellation_fs_core::types::InodeKind;
        let mut out = Vec::with_capacity(limit.min(512));
        if let Some(name) = from {
            if let Ok(Some(attr)) = MetaStore::lookup(self, parent, name) {
                out.push((attr.ino, attr.kind == InodeKind::Dir));
            }
        }
        let rest = limit.saturating_sub(out.len());
        if rest > 0 {
            if let Ok(entries) =
                MetaStore::readdir_after(self, parent, from.map(str::as_bytes), rest)
            {
                out.extend(
                    entries
                        .into_iter()
                        .map(|e| (e.ino, e.kind == InodeKind::Dir)),
                );
            }
        }
        out
    }

    fn journal_txs_from(&self, from: u64, max_rows: usize) -> Vec<BackupTx> {
        self.must_read_as(&FaultRow::Journal, || {
            Meta::journal_txs_from(self, from, max_rows)
        })
    }

    fn try_journal_txs_from(&self, from: u64, max_rows: usize) -> Result<Vec<BackupTx>, MetaError> {
        self.held_read(
            || FaultRow::Journal,
            Meta::journal_txs_from(self, from, max_rows),
        )
    }

    fn releasable_prefix(&self, txs: &[BackupTx], subscriber: Option<NodeId>) -> usize {
        // An error reads as "nothing is releasable": the S3 ship still
        // carries everything, gated by its own plan.
        Meta::releasable_prefix(self, txs, subscriber).unwrap_or(0)
    }

    fn remote_blockers(
        &self,
        rid: Rid,
        gen: u64,
        records: &[LogRecord],
        node: NodeId,
        upto: Option<u64>,
    ) -> constellation_meta::RemoteBlockers {
        // An error reads as "everything of `node`'s pending here": the
        // forwarder uploads what may be needed (a cost, never a stall).
        Meta::remote_blockers(self, rid, gen, records, node, upto).unwrap_or_else(|_| {
            let mut inos: Vec<_> = Meta::remote_chunks(self)
                .unwrap_or_default()
                .into_iter()
                .filter(|c| c.node == node)
                .map(|c| c.ino)
                .collect();
            inos.sort_unstable();
            inos.dedup();
            constellation_meta::RemoteBlockers {
                inos,
                through: None,
                own: None,
            }
        })
    }

    fn journal_tip(&self) -> u64 {
        // (0 would read as covered: nothing to wait for.)
        self.must_read_row("the journal's tip", || Meta::journal_tip(self))
    }

    fn backup_append_above(
        &self,
        epoch: Epoch,
        txs: &[BackupTx],
        without_gap: bool,
    ) -> Option<constellation_meta::TailStored> {
        Meta::backup_append_above(self, epoch, txs, without_gap)
            .inspect_err(|error| {
                tracing::warn!(%error, epoch, "persisting the holder's rows failed: not acknowledged");
            })
            .ok()
            .flatten()
    }

    fn backup_adopt(
        &self,
        epoch: Epoch,
        txs: &[BackupTx],
    ) -> Option<constellation_meta::TailAppend> {
        Meta::backup_adopt(self, epoch, txs)
            .inspect_err(|error| {
                tracing::warn!(%error, epoch, "persisting an adopted tail failed; the claim ends");
            })
            .ok()
    }

    fn backup_acked(&self, epoch: Epoch) -> Option<u64> {
        Meta::backup_acked(self, epoch)
            .inspect_err(
                |error| tracing::warn!(%error, epoch, "reading a backup's holdings failed"),
            )
            .ok()
    }

    fn backup_tail(&self, epoch: Epoch) -> Option<Vec<BackupTx>> {
        Meta::backup_tail(self, epoch)
            .inspect_err(|error| tracing::warn!(%error, epoch, "reading a backup's tail failed"))
            .ok()
    }

    fn backup_trim(
        &self,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
    ) -> Result<Option<constellation_meta::NumbersGiven>, MetaError> {
        Ok(Meta::backup_trim(self, epoch, through, rows)?.given_again)
    }

    fn backup_trim_epoch(
        &self,
        epoch: Epoch,
        through: u64,
        rows: &[u64],
    ) -> Result<Option<constellation_meta::NumbersGiven>, MetaError> {
        Ok(Meta::backup_trim_epoch(self, epoch, through, rows)?.given_again)
    }

    fn backup_tail_may_be_older(&self, epoch: Epoch) -> bool {
        Meta::backup_tail_may_be_older(self, epoch)
    }

    fn backup_clear(&self) {
        let _ = Meta::backup_clear(self);
    }

    fn backup_role_clear(&self) {
        let _ = Meta::backup_role_clear(self);
    }

    fn backup_role(&self) -> Result<Option<BackupRole>, MetaError> {
        Meta::backup_role(self)
    }

    fn set_backup_role(&self, role: BackupRole) -> Result<(), MetaError> {
        Meta::set_backup_role(self, role)
    }

    fn backup_seal(&self, epoch: Epoch) -> bool {
        Meta::backup_seal(self, epoch).is_ok()
    }

    fn member_copy_put(&self, epoch: Epoch, config_version: u64, txs: &[BackupTx]) -> bool {
        Meta::member_copy_put(self, epoch, config_version, txs).is_ok()
    }

    fn member_copy_put_journal(
        &self,
        epoch: Epoch,
        config_version: u64,
        from: u64,
    ) -> Option<Vec<BackupTx>> {
        let rows = Meta::journal_member_rows_from(self, from).ok()?;
        Meta::member_copy_put_rows(self, epoch, config_version, &rows).ok()?;
        Some(rows.into_iter().map(|m| m.tx).collect())
    }

    fn member_copy_carries(&self, rid: Rid) -> bool {
        Meta::member_copy_carries(self, rid).unwrap_or(false)
    }

    fn member_copy_rows(&self) -> usize {
        Meta::member_copy_rows_total(self).unwrap_or(0)
    }

    fn member_copy(&self, epoch: Epoch) -> Option<(u64, Vec<BackupTx>)> {
        Meta::member_copy(self, epoch)
            .ok()
            .flatten()
            .map(|(info, txs)| (info.config_version, txs))
    }

    fn member_copy_held(&self, epoch: Epoch) -> Option<bool> {
        Meta::member_copy(self, epoch).ok().map(|c| c.is_some())
    }

    fn member_copy_epochs(&self) -> Vec<Epoch> {
        self.must_read_as(&FaultRow::MemberCopies, || Meta::member_copy_epochs(self))
    }

    fn member_copy_drop(&self, epoch: Epoch) {
        let _ = Meta::member_copy_drop(self, epoch);
    }

    fn journal_has_epoch_rows(&self, epoch: Epoch) -> Option<bool> {
        Meta::journal_has_epoch_rows(self, epoch)
            .inspect_err(
                |error| tracing::warn!(%error, epoch, "reading the journal's epochs failed"),
            )
            .ok()
    }

    fn deposed_seal_mark(&self) -> Option<Epoch> {
        Meta::deposed_seal_mark(self)
            .inspect_err(|error| tracing::warn!(%error, "reading the deposition seal mark failed"))
            .ok()
    }

    fn clear_deposed_seal_mark(&self, upto: Epoch) -> bool {
        Meta::clear_deposed_seal_mark(self, upto)
            .inspect_err(|error| tracing::warn!(%error, "clearing the deposition seal mark failed"))
            .is_ok()
    }

    fn backup_sealed_epoch(&self) -> Option<Epoch> {
        // (The core warns, rate-limited: every append reads it again while
        // it fails.)
        Meta::backup_sealed_epoch(self)
            .inspect_err(|error| tracing::debug!(%error, "reading a backup's seal failed"))
            .ok()
    }

    fn apply_records_journaled(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
    ) -> Result<(), MetaError> {
        // Adopted: an adopted manifest's chunks are enrolled as pending
        // uploads (`Meta::apply_adopted_records`); the other callers
        // (`DelegateNode`/`DelegateNodeEnded` records) name no chunk.
        Meta::apply_adopted_records(self, records, rid)
    }

    fn apply_grant_journaled(
        &self,
        records: &[LogRecord],
        refuse: &mut dyn FnMut() -> bool,
    ) -> Result<bool, MetaError> {
        Meta::apply_adopted_records_unless(self, records, None, refuse)
    }

    fn apply_backup_tx_journaled(
        &self,
        records: &[LogRecord],
        rid: Option<Rid>,
        origin: (u64, u64),
    ) -> Result<(), MetaError> {
        Meta::apply_adopted_records_from(self, records, rid, origin)?;
        if origin.0 != 0 {
            self.session().note_stream(origin.0, origin.1);
        }
        Ok(())
    }

    fn install_streamed(
        &self,
        epoch: Epoch,
        source: NodeId,
        first: u64,
        last: u64,
        records: &[LogRecord],
        committed: bool,
        origin: (u64, u64),
    ) -> Result<(), MetaError> {
        Meta::install_streamed_committed(
            self, epoch, source, first, last, records, committed, origin,
        )
    }

    fn streamed_tip(&self, epoch: Epoch) -> Result<Option<u64>, MetaError> {
        self.held_read(|| FaultRow::Speculation, Meta::streamed_tip(self, epoch))
    }

    fn promote_streamed(
        &self,
        epoch: Epoch,
        source: NodeId,
        through: u64,
    ) -> Result<usize, MetaError> {
        Meta::promote_streamed(self, epoch, source, through)
    }

    fn kept_streamed(&self, epoch: Epoch, source: NodeId) -> Result<Vec<BackupTx>, MetaError> {
        Meta::kept_streamed(self, epoch, source)
    }

    fn sealed_bodies(&self) -> Option<Vec<(NodeId, LeaseBody)>> {
        Meta::sealed_bodies(self).ok()
    }

    fn seal_tenure(&self, holder: NodeId, body: LeaseBody, hold_over: bool) -> Option<bool> {
        Meta::seal_tenure(self, holder, body, hold_over).ok()
    }

    fn read_hold_touches_ino(&self, ino: Ino) -> bool {
        self.member_copy_touches(&[
            constellation_meta::ReadKey::Ino(ino),
            constellation_meta::ReadKey::Dir(ino),
        ])
    }

    fn set_durable(
        &self,
        gate: bool,
        jseq: u64,
        lost: bool,
        class: constellation_meta::RowCommit,
        lone_ok: bool,
    ) {
        self.session().set_durable(gate, jseq, lost, class, lone_ok);
        #[cfg(test)]
        if let Some(meanwhile) = hold_faults::AFTER_DURABLE.with(std::cell::Cell::take) {
            meanwhile(self);
        }
    }

    fn set_deleg_durable(&self, gen: u64, d: Option<constellation_meta::DelegDurable>) {
        self.session().set_deleg_durable(gen, d)
    }

    fn journal_tx_class(&self, first: u64) -> Option<constellation_meta::RowCommit> {
        // (An error reads as no class: the batch is sent as not committed.)
        Meta::journal_tx_class(self, first).ok().flatten()
    }

    fn journal_class_of_rid(&self, rid: Rid) -> Option<(u64, constellation_meta::RowCommit)> {
        self.must_read_as(&FaultRow::Journal, || {
            Ok(Meta::journal_rows_of_rid(self, rid)?.last().copied())
        })
    }

    fn try_journal_class_of_rid(
        &self,
        rid: Rid,
    ) -> Result<Option<(u64, constellation_meta::RowCommit)>, MetaError> {
        let rows = self.held_read(|| FaultRow::Journal, Meta::journal_rows_of_rid(self, rid))?;
        Ok(rows.last().copied())
    }

    fn class_from_session(&self) -> u64 {
        constellation_meta::rows_from_session_on_this_thread()
    }

    fn reclass_journal_tx(
        &self,
        seq: u64,
        class: constellation_meta::RowCommit,
    ) -> Result<bool, MetaError> {
        Meta::reclass_journal_tx(self, seq, class)
    }

    fn set_holder_epoch(&self, epoch: Epoch) {
        Meta::set_holder_epoch(self, epoch);
        #[cfg(test)]
        if epoch != 0 {
            if let Some(meanwhile) = hold_faults::AFTER_A_TENURE.with(std::cell::Cell::take) {
                meanwhile(self);
            }
        }
    }

    fn note_core_started(&self) {
        Meta::note_core_started(self)
    }

    fn lost_persisted(&self) -> bool {
        matches!(self.must_kv_get("lease_lost").as_deref(), Some("1"))
    }

    fn persist_lost(&self, lost: bool) -> Result<(), MetaError> {
        Meta::kv_set(self, "lease_lost", if lost { "1" } else { "0" })
    }

    fn issue_promise(&self, span_ms: u64, now: Now) -> Result<bool, MetaError> {
        Meta::promise_issue(self, span_ms, now)
    }

    fn epoch_hold_record(&self) -> Result<Option<HoldRecord>, MetaError> {
        #[cfg(test)]
        if hold_faults::READ.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid(
                "injected epoch hold record read fault".into(),
            ));
        }
        match Meta::kv_get(self, EPOCH_HOLD_RECORD_KEY)? {
            None => Ok(None),
            Some(v) if v.is_empty() => Ok(None),
            Some(v) => v
                .parse::<HoldRecord>()
                .map(Some)
                .map_err(|e| MetaError::Invalid(e.to_string())),
        }
    }

    fn persist_epoch_hold_record(&self, rec: Option<&HoldRecord>) -> Result<(), MetaError> {
        #[cfg(test)]
        if hold_faults::WRITE.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid(
                "injected epoch hold record write fault".into(),
            ));
        }
        let v = rec.map(HoldRecord::to_string).unwrap_or_default();
        #[cfg(test)]
        if let Some(meanwhile) = hold_faults::MEANWHILE.with(std::cell::Cell::take) {
            meanwhile(self);
        }
        #[cfg(test)]
        if hold_faults::WRITE_LANDS.with(|c| c.replace(false)) {
            // (And the store stays down: the next writes fail clean until
            // the test lifts `WRITE`.)
            hold_faults::WRITE.with(|c| c.set(true));
            Meta::kv_set_durable(self, EPOCH_HOLD_RECORD_KEY, &v)?;
            return Err(MetaError::Invalid(
                "injected epoch hold record sync fault after the set".into(),
            ));
        }
        Meta::kv_set_durable(self, EPOCH_HOLD_RECORD_KEY, &v)
    }

    fn epochs_possibly_carrying(
        &self,
        holder: NodeId,
        lease_epoch: Epoch,
    ) -> Result<Vec<Vec<NodeId>>, MetaError> {
        Meta::epochs_possibly_carrying(self, holder, lease_epoch)
    }

    fn in_active_epoch(&self, epoch_id: &str) -> bool {
        matches!(
            Meta::epoch_fate(self, epoch_id),
            Ok(constellation_meta::store::EpochFate::Active)
        )
    }

    fn epoch_owes_move(&self) -> Option<(Epoch, i64)> {
        self.must_kv_decode("epoch_owes_move", epoch_and_ms)
    }

    fn persist_epoch_owes_move(&self, owed: Option<(Epoch, i64)>) -> Result<(), MetaError> {
        let v = owed.map(|(e, x)| format!("{e}:{x}")).unwrap_or_default();
        Meta::kv_set_durable(self, "epoch_owes_move", &v)
    }

    fn lease_released(&self) -> Option<(Epoch, i64)> {
        self.must_kv_decode("lease_released", epoch_and_ms)
    }

    fn persist_lease_released(&self, released: Option<(Epoch, i64)>) -> Result<(), MetaError> {
        Meta::kv_set_durable(self, "lease_released", &release_record_value(released))
    }

    fn gate_orphan_proof_persisted(&self) -> Option<(Epoch, constellation_meta::OrphanProof)> {
        self.must_kv_decode("gate_orphan_proof", |v| {
            let mut parts = v.split(':');
            let epoch: Epoch = parts.next()?.parse().ok()?;
            let upto: u64 = parts.next()?.parse().ok()?;
            let no_tail: u64 = parts.next()?.parse().ok()?;
            let upto_through: u64 = parts.next()?.parse().ok()?;
            Some((
                epoch,
                constellation_meta::OrphanProof {
                    upto: (upto != 0).then_some(upto),
                    upto_through,
                    no_tail: (no_tail != 0).then_some(no_tail),
                },
            ))
        })
    }

    fn persist_gate_orphan_proof(
        &self,
        proof: Option<(Epoch, constellation_meta::OrphanProof)>,
    ) -> Result<(), MetaError> {
        let v = proof
            .map(|(e, p)| {
                format!(
                    "{e}:{}:{}:{}",
                    p.upto.unwrap_or(0),
                    p.no_tail.unwrap_or(0),
                    p.upto_through
                )
            })
            .unwrap_or_default();
        Meta::kv_set_durable(self, "gate_orphan_proof", &v)
    }

    fn gate_marker_persisted(&self) -> Option<(Epoch, Vec<constellation_meta::LogRecord>)> {
        self.must_kv_decode("gate_marker", |v| {
            let (epoch, hex) = v.split_once(':')?;
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(hex.get(i..i + 2)?, 16).ok())
                .collect::<Option<Vec<u8>>>()?;
            Some((epoch.parse().ok()?, postcard::from_bytes(&bytes).ok()?))
        })
    }

    fn persist_gate_marker(
        &self,
        marker: Option<(Epoch, &[constellation_meta::LogRecord])>,
    ) -> Result<(), MetaError> {
        let v = match marker {
            None => String::new(),
            Some((e, records)) => {
                let bytes = postcard::to_allocvec(records)?;
                let mut v = format!("{e}:");
                for b in bytes {
                    v.push_str(&format!("{b:02x}"));
                }
                v
            }
        };
        Meta::kv_set_durable(self, "gate_marker", &v)
    }

    fn takeover_gate_pending(&self) -> Result<Option<GateFact>, MetaError> {
        #[cfg(test)]
        if hold_faults::GATE_READ.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid(
                "injected takeover gate fact read fault".into(),
            ));
        }
        read_gate_fact(self, "takeover_gate_pending")
    }

    fn claim_tail(&self) -> Result<Option<GateFact>, MetaError> {
        #[cfg(test)]
        if hold_faults::GATE_READ.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid("injected claim tail read fault".into()));
        }
        read_gate_fact(self, "claim_tail")
    }

    fn persist_claim_tail(&self, claim: GateFact) -> Result<(), MetaError> {
        #[cfg(test)]
        if hold_faults::GATE_WRITE.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid("injected claim tail write fault".into()));
        }
        Meta::kv_set_durable(self, "claim_tail", &gate_fact_value(Some(claim)))
    }

    fn persist_takeover_gate_pending(&self, fact: Option<GateFact>) -> Result<(), MetaError> {
        #[cfg(test)]
        if hold_faults::GATE_WRITE.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid(
                "injected takeover gate fact write fault".into(),
            ));
        }
        Meta::kv_set_durable(self, "takeover_gate_pending", &gate_fact_value(fact))
    }

    fn persist_takeover_gate_claimed(&self, fact: GateFact) -> Result<(), MetaError> {
        #[cfg(test)]
        if hold_faults::GATE_WRITE.with(std::cell::Cell::get) {
            return Err(MetaError::Invalid(
                "injected takeover gate fact write fault".into(),
            ));
        }
        Meta::kv_set_all_durable(
            self,
            &[
                ("takeover_gate_pending", &gate_fact_value(Some(fact))),
                ("lease_released", &release_record_value(None)),
            ],
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use constellation_fs_core::types::ROOT_INO;
    use constellation_meta::delegation::GEN_EPOCH_SHIFT;

    /// ADR-59 part A (metered-shared+links seed 1781): a holder that shipped
    /// a transaction ahead of a held one, and then follows a later epoch,
    /// still reads that row as in the log; the held one it never shipped
    /// stays out. (Before: the holder's own ship advanced the position
    /// without the rows, so after the epoch moved on its kept-row merge as
    /// the next claimant found a gap below its own copy and dropped the
    /// acknowledged rows past it.)
    #[test]
    fn a_holders_row_shipped_ahead_stays_in_the_log_after_the_epoch_moves_on() {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        for name in ["a", "b", "c"] {
            meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
        }
        let txs = meta.journal_txs_from(1, 1000).unwrap();
        assert_eq!(txs.len(), 3);
        let rows = |i: usize| (txs[i].first..=txs[i].last).collect::<Vec<u64>>();
        let jseq = txs[0].last;
        let at = |i: usize| Some((JournalPos { epoch: 1, jseq }, &txs[i].records[..]));
        Replica::ack_journal(&meta, &rows(0), &[], 1, at(0)).unwrap();
        // The third ships ahead of the second, which stays held.
        Replica::ack_journal(&meta, &rows(2), &[], 2, at(2)).unwrap();
        assert!(Replica::row_in_log(&meta, 1, txs[2].last));
        meta.session()
            .advance(3, Some(JournalPos { epoch: 2, jseq: 0 }));
        assert!(Replica::row_in_log(&meta, 1, txs[0].last));
        assert!(Replica::row_in_log(&meta, 1, txs[2].last), "shipped ahead");
        assert!(!Replica::row_in_log(&meta, 1, txs[1].last), "held");
    }

    /// ADR-43: the executors (`holder.rs` `mutate_request`, the delegate
    /// stream's append and drain) ask the replica's `deps_lost` before
    /// `reaches_streams`. A dependency past the cut of a key-less generation
    /// that ended before the open must be lost at that first question, or
    /// the op executes ahead of its cause once the second question voids it.
    #[test]
    fn the_replicas_deps_lost_voids_a_generation_that_ended_before_the_open() {
        let g = (5u64 << GEN_EPOCH_SHIFT) | 3;
        let rebuilt = Meta::open_in_memory().unwrap();
        rebuilt
            .apply_segment(
                1,
                1,
                &[
                    LogRecord::delegate_one(
                        4,
                        g,
                        ROOT_INO,
                        constellation_meta::SubtreeKind::Placed,
                    ),
                    LogRecord::DelegateNodeEnded {
                        node: 4,
                        gen: g,
                        through: 0,
                    },
                ],
                &TouchSet::default(),
            )
            .unwrap();
        // The generation ended before the rebuilt replica's own window:
        // it holds no key of it.
        rebuilt.kv_del(&format!("deleg_void_cut:{g}")).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
        {
            let meta = Meta::open(&path).unwrap();
            meta.replace_ns_from_rebuilt(&rebuilt, &Default::default())
                .unwrap();
            meta.close().unwrap();
        }
        let meta = Meta::open(&path).unwrap();
        let mut streams = constellation_meta::Streams::NONE;
        assert!(streams.raise(g, 2));
        let deps = Position {
            seq: 0,
            pending: None,
            streams,
        };
        assert!(!meta.session().is_voided(g), "not voided yet");
        assert!(Replica::deps_lost(&meta, &deps));
        assert!(meta.session().is_voided(g));
    }

    /// Brehold: the pending-gate fact round-trips, clears, and a value that
    /// is not a fact is an error (callers fail closed), not "none".
    #[test]
    fn the_takeover_gate_fact_round_trips_and_a_malformed_one_is_unreadable() {
        let meta = Meta::open_in_memory().unwrap();
        assert_eq!(Replica::takeover_gate_pending(&meta).unwrap(), None);
        for fact in [
            GateFact {
                epoch: 7,
                tail: None,
            },
            GateFact {
                epoch: 7,
                tail: Some(6),
            },
        ] {
            Replica::persist_takeover_gate_pending(&meta, Some(fact)).unwrap();
            assert_eq!(Replica::takeover_gate_pending(&meta).unwrap(), Some(fact));
        }
        Replica::persist_takeover_gate_pending(&meta, None).unwrap();
        assert_eq!(Replica::takeover_gate_pending(&meta).unwrap(), None);
        for bad in ["x", "7:", "7:y", ":3"] {
            meta.kv_set("takeover_gate_pending", bad).unwrap();
            assert!(
                Replica::takeover_gate_pending(&meta).is_err(),
                "{bad:?} read as a fact"
            );
        }
    }

    /// Every node counts the rows of an ended stream, up to the cut, as present.
    /// So the end does not ship ahead of one that waits for its chunk: a third
    /// node that has read the row and names it would have its op run by the next
    /// root before the row is there.
    #[test]
    fn a_streams_end_does_not_ship_ahead_of_its_rows() {
        use constellation_fs_core::{ChunkInfo, Manifest};
        use replicix_chunkfmt::ChunkHash;
        const GEN: u64 = 7;
        let [root, reader, next_root] = [1, 4, 5].map(|node| {
            let meta = Meta::open_in_memory().unwrap();
            meta.set_node_prefix(node).unwrap();
            let grant =
                LogRecord::delegate_one(3, GEN, ROOT_INO, constellation_meta::SubtreeKind::Placed);
            let file = LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino: (3 << 40) | 1,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 5,
            };
            let at = [(0, 0); 2];
            Replica::apply_segment(&meta, 1, 1, 2, &[1, 2], &at, &[grant, file]).unwrap();
            meta
        });
        root.set_holder_epoch(1);
        let hash = ChunkHash::of(b"content");
        let manifest = Manifest {
            layout: replicix_chunkfmt::ChunkLayout::new(4096),
            file_len: 7,
            chunks: ChunkInfo::Inline([(0u64, hash)].into()),
        };
        let row = LogRecord::WriteManifest {
            ino: (3 << 40) | 1,
            base_manifest: None,
            manifest: manifest.encode(),
            size: 7,
            time_ns: 6,
            mtime_ns: 6,
        };
        root.add_pending_upload(&hash, (3 << 40) | 1).unwrap();
        assert!(Replica::apply_delegate_tx(&root, &[row], None, GEN, 1, Position::ZERO).unwrap());
        let mut read = Position::ZERO;
        read.streams.raise(GEN, 1);
        reader.session().raise_observed(read);
        let end = LogRecord::DelegateNodeEnded {
            node: 3,
            gen: GEN,
            through: 1,
        };
        root.apply_records_journaled(&[end]).unwrap();
        Replica::void_stream(&root, GEN, 1);
        Replica::note_void_cut(&root, GEN, 1);
        let ship = |at: u64| {
            let batch = root.take_journal_grouped(usize::MAX).unwrap();
            let rows = batch.into_iter().flat_map(|(_, rows)| rows);
            let (seqs, records): (Vec<u64>, Vec<LogRecord>) = rows.unzip();
            let origins = root.journal_origins(&seqs).unwrap();
            for meta in [&reader, &next_root] {
                Replica::apply_segment(meta, at, 1, 0, &seqs, &origins, &records).unwrap();
            }
            Replica::ack_journal(&root, &seqs, &origins, at, None).unwrap();
        };
        ship(2);
        let has_row = |meta: &Meta| {
            let (attr, _) = meta.getattr_stamped((3 << 40) | 1).unwrap().unwrap();
            attr.size == 7
        };
        assert!(!has_row(&next_root), "premise: the row waits");
        let named = Replica::deps(&reader).unwrap();
        assert_eq!(named.streams.get(GEN), Some(1));
        assert!(
            !next_root.reaches_streams_deps(&named),
            "the next root runs the op ahead of the row"
        );
        root.cancel_pending_upload(&hash, (3 << 40) | 1).unwrap();
        ship(3);
        assert!(has_row(&next_root));
        let named = Replica::deps(&reader).unwrap();
        assert!(next_root.reaches_streams_deps(&named));
        assert!(!next_root.delegation_table().has_gen(GEN));
    }
}
