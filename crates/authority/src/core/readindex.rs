//! Plan 30 §M8: `cto=strict` — ReadIndex, read delegations and recalls.
//!
//! # The reader
//!
//! A strict open or lookup on a node that is not the sequencer
//! (`Control::ReadIndex`, from a FUSE thread that found no delegation to
//! read under) asks the sequencer for a **position**: the state that
//! covers every mutation of what it reads that was acknowledged before
//! the question arrived. The FUSE thread then waits (M6's session wait,
//! with the position as a per-read floor) and reads its own replica. The
//! answer may carry a **read delegation** on the inode; the core installs
//! it in `Meta`'s table (`constellation_meta::readdeleg`), and later opens
//! and lookups under it are answered locally by the FUSE thread, with no
//! event and no round trip, until it expires or is recalled. No live
//! sequencer, or no P2P path to ask one: the core tails the log to its
//! head in S3 instead (`ReadAnswer::Tailed`; M13's P2P-off mode — see the
//! module doc's last section). No answer within the budget: `Unserved`
//! (`EIO`), never read from the replica (Q-STRICT-READ-EIO).
//!
//! # The sequencer
//!
//! It answers a ReadIndex only while its lease is usable and its view is
//! open (not in the takeover gate, not releasing) — the lease-read rule:
//! a usable lease is exclusive, so its replica is the authority. The
//! position is `(head_seq, pending)`, where `pending` — its unshipped
//! journal position — is included only when the unshipped journal
//! touched what the reader reads (`Meta::unshipped_touches_read`): a
//! file nobody else writes costs the reader one round trip and no wait,
//! however busy the sequencer is with other files. A grant is made
//! **before** the position is read (the ordering the FUSE fast path
//! relies on, see `readdeleg`'s module doc), is persisted as a horizon
//! before it is answered (a restart inside the lease must not forget it),
//! and is capped so it never outlives the lease that backs it.
//!
//! Before the acknowledgement of any mutation that touched a delegated
//! inode leaves this node — a forwarded op's reply, a local op's reply,
//! the FUSE fast path's return (`Control::Recall`), an inbox op's
//! execution (whose acknowledgement is the log), a release (which lets
//! another node take over at once) — every grant on it held by a node
//! other than the writer is recalled over P2P, or outwaited: the grant is
//! live until `granted + ttl + margin` by this node's clock. The wait is
//! a *parked* continuation, never a blocked handler: unrelated keys, the
//! ship round and other requesters proceed. A forwarded op whose reply is
//! parked longer than `recall_hold_ms` is answered `Held`, and the
//! requester retries the same rid (the reply then comes from dedup, or
//! re-attaches to the park).
//!
//! # The margins
//!
//! The delegate honours a grant until `sent + ttl − margin` (its honour
//! clock, from when it sent the request: plan 43 C7-H1), the sequencer
//! outwaits it until `granted + ttl + margin` (its wait clock: a wall step
//! cannot end the wait early), and a grant's
//! `ttl` is capped at `lease.honour_end − margin − now` (the lease's end on
//! the sequencer's honour clock) — `margin` being the lease's own
//! `expiry_margin_ms` everywhere. `crates/model/src/cto.rs` has the
//! argument (every condition reduces to the lease's own `margin > 2D`
//! for clocks within `D` of real time) and the model that checks it.
//!
//! # P2P off (M13's inbox)
//!
//! With no P2P there is no ReadIndex, no delegation and no recall: a
//! strict open tails S3 to head and reads. That makes every close whose
//! records are *in the log* when the open starts visible — which covers
//! every write that went through the inbox (its outcome, hence its
//! close, comes from the log). The sequencer's *own* writes are
//! acknowledged before they ship, so under P2P off they become visible
//! to other nodes' strict opens only at its next ship: strict degrades
//! to "the log", as bounded as the ship interval. The inbox path with
//! P2P *on* elsewhere (one requester cut off) is handled: the sequencer
//! recalls before it executes an inbox op on a delegated inode, and
//! blocks new grants on it until it has.

use super::client::Phase as ClientPhase;
use super::delegate::ReadRoute;
use super::{Core, S3For, Timer};
use crate::action::{Action, AnswerSource, ControlOk, ReadAnswer, S3Op};
use crate::event::{PeerMsg, ReadAhead, ReadGrantMsg, ReadIndexOutcome, S3Result};
use crate::ids::{HonourMs, NodeId, Now, OpId, Seq, TimerId, WaitMs};
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::readdeleg::GrantHorizon;
use constellation_meta::{
    HeldDelegation, MutateOp, MutateOutcome, OwnChunks, Position, RecallNeed, Rid,
};
use constellation_types::Code;
use std::collections::{BTreeMap, BTreeSet};

/// A parked acknowledgement of a delegate's stream that waited this long
/// counts as slow (`Stats::deleg_stream_acks_slow`).
const SLOW_ACK_MS: u64 = 1_000;
/// ... and as late at this (`Stats::deleg_stream_acks_late`): the ask for the
/// commit answers within a few ticks, the next batch's acknowledgement does
/// not.
const LATE_ACK_MS: u64 = 200;

/// A strict read waiting for its answer.
#[derive(Debug)]
struct ReadReq {
    ino: Ino,
    dir: bool,
    name: Option<String>,
    /// Read-ahead asked for: sent with the first attempt, and not after a
    /// redirect.
    ahead: ReadAhead,
    /// The peer request in flight, if any.
    req: Option<OpId>,
    holder: NodeId,
    /// When the request was sent (the delegation's lifetime counts from
    /// here), on the honour clock (plan 43 C7-H1), and the recall
    /// generation then.
    sent_at: HonourMs,
    gen: u64,
    attempts: u32,
    redirected: bool,
    /// Q-ABANDON-STALE-READ: the keys were under a non-stealable stream this
    /// node holds when the read began: such a read that no answer reached
    /// ends `EIO`, not degraded, even if the stream ended meanwhile.
    own_stream: bool,
    /// The read waited for a renewal of that stream (counted once).
    parked: bool,
    /// When the read began, for the wait a peer's read at another node's
    /// non-stealable stream is owed ([`Core::peer_wait_left`]).
    began: WaitMs,
    /// The keys were under another node's non-stealable stream when the read
    /// began or at a deadline of it (Q-ABREAD-PEER-WAIT-EIO): latched, so that
    /// the read ends `EIO`, never degraded, whatever the table or the void
    /// notes say by the time it ends (the void note precedes the log's end
    /// this replica has not applied).
    peer_stream: bool,
    deadline: TimerId,
}

/// A grant being recalled.
#[derive(Debug)]
struct Recalling {
    req: OpId,
    timer: TimerId,
}

/// What a parked acknowledgement will do once its recalls are done.
#[derive(Debug)]
pub(crate) enum ParkedWhat {
    /// A forwarded op's reply. `req: None` once it was answered `Held`
    /// (the requester's retry re-attaches).
    Reply {
        to: NodeId,
        req: Option<OpId>,
        rid: Rid,
        outcome: MutateOutcome,
        base: Option<Seq>,
        position: Position,
        gen: u64,
        held_timer: Option<TimerId>,
        /// Chunk close-stall-followup: what the op's transaction waits
        /// for from `to` (`Core::own_record_blockers`), and when that was
        /// worked out. Kept while the acknowledgement waits: see
        /// `Core::on_held_reply_timer`.
        blockers: Option<(WaitMs, constellation_meta::RemoteBlockers)>,
        /// Plan 43 C2a: what the answer waits for (the class the row was
        /// journaled under), counted when it leaves.
        class: constellation_meta::RowCommit,
        /// Plan 43 C2f: the rid's `completed` row when the answer parked for
        /// durability. A row rolled back meanwhile (`repair drop-held`
        /// strands a held transaction and queues its op again) leaves the
        /// journal seq the answer waits for to another row: the answer is
        /// then not released when the log covers that seq, but aborted (the
        /// requester retries by rid).
        completed: Option<constellation_meta::CompletedOutcome>,
    },
    /// A local client op's `finish`, as the sequencer that decided it
    /// (`class`: what the answer waits for).
    Finish {
        rid: Rid,
        outcome: MutateOutcome,
        class: constellation_meta::RowCommit,
    },
    /// A FUSE fast-path write (`Control::Recall`).
    Control { op: OpId },
    /// ADR-59 part B (D4): `repair drop-held` decided the drop of `ino` (its
    /// `DropHeld` record is journaled at `jseq`, `durable`); the drop's effect
    /// runs when the archive covers the record, and only then answers the
    /// control op. Aborted when the lease is lost first (the record is
    /// fenced: nothing was dropped).
    DropApply {
        /// `None`: a decision of an earlier incarnation, with no operator
        /// waiting (`Core::drop_plans_start`).
        op: Option<OpId>,
        ino: Ino,
        /// The record's place in the log: `(epoch, jseq = durable)`.
        epoch: u64,
        sessions: constellation_meta::LiveSessions,
    },
    /// A release CAS.
    Release,
    /// An inbox op halted before executing: poll its requester again.
    InboxRepoll { node: NodeId },
    /// Plan 30 §M11: a forwarded op the root executes once the write
    /// delegations its keys fall under are recalled and its `deps` are
    /// here (`req: None` once answered `Held`; the retry re-attaches).
    ExecuteReply {
        from: NodeId,
        req: Option<OpId>,
        rid: Rid,
        op: MutateOp,
        acked_through: u64,
        deps: Position,
        held_timer: Option<TimerId>,
        /// Plan 30 §M14 phase 2: the op's fencing token.
        tag: constellation_meta::locks::LockTag,
        /// Plan 43 C2: a settle of the rid (`PeerMsg::MutateRequest::settle`).
        settle: bool,
        /// ADR-47: the forward's fence; the wake passes it back to
        /// `on_mutate_request`, so it is checked against the generation
        /// current then.
        fence: super::holder::Fence,
        /// Late-landing S2b: when the latest message of this rid from its
        /// requester arrived (the attempt, or a retry re-attaching to it),
        /// on this node's wait clock. The park executes on completion only
        /// if that was less than `Deadlines::inbox_read_fresh` ago.
        arrived: WaitMs,
    },
    /// Plan 30 §M11: a local op of this root, executed (and finished)
    /// once the recall is done and its `deps` are here.
    ExecuteLocal { rid: Rid },
    /// Phase 2b: a delegate's release of subtrees (plan 46 M1.2 step 10)
    /// streams once the read delegations it granted under them are recalled.
    ReleaseHeld { gen: u64 },
    /// ADR-64: a delegate's cut row went out; its release row journals once
    /// the read delegations under the cut subtrees are recalled.
    ReleaseCutHeld { gen: u64, cut_row: u64 },
}

impl ParkedWhat {
    /// Plan 43 C2 (§5.2): the answer goes to another node than `me` (a
    /// forward's requester): it may not leave on a lone root's disk alone
    /// (`Core::park_durable`).
    pub(crate) fn to_remote(&self, me: NodeId) -> bool {
        match self {
            ParkedWhat::Reply { to, outcome, .. } => {
                *to != me || *outcome == MutateOutcome::Abandoned
            }
            // Plan 43 C2g's review: a settle's refusal is answered once
            // committed, also to this node's own client (never the lone
            // shortcut: `Core::settle_refusal`).
            ParkedWhat::Finish { outcome, .. } => *outcome == MutateOutcome::Abandoned,
            _ => false,
        }
    }
}

#[derive(Debug)]
struct Parked {
    waiting: BTreeSet<u64>,
    quarantine: Option<WaitMs>,
    /// Plan 30 §M9: the journal seq that must be durable (on every
    /// backup, or shipped) before this acknowledgement leaves.
    durable: Option<u64>,
    /// Plan 30 §M11: the position the replica must reach first.
    deps: Option<Position>,
    /// Phase 2b: a delegate's `(gen, idx)` that must be on its backup or
    /// in an applied segment first.
    stream_need: Option<(u64, u64)>,
    /// Plan 46 M0.2 (R3): an `ExecuteReply` parked behind the replay queue
    /// — it executes once no entry ahead of it overlaps its keys
    /// (`Core::queue_gate_blocks`), re-read at every release.
    queue_gated: bool,
    /// ADR-52: a singleton's answer held because a fresh clock read found
    /// the lease unusable. `durable` is its row; it leaves when the archive
    /// carries the row or a fresh read finds the lease usable again
    /// (`Core::complete_ready`), and a deposition ends it in doubt
    /// (`Core::abort_durable_parks`).
    stale_lease: bool,
    since: WaitMs,
    what: ParkedWhat,
}

/// What a parked acknowledgement waits for besides durability.
pub(crate) type RecallWait = (BTreeSet<u64>, Option<WaitMs>);

impl ReadState {
    #[cfg(test)]
    pub(super) fn parked_len(&self) -> usize {
        self.parked.len()
    }

    pub(crate) fn container_sizes(&self) -> Vec<(&'static str, usize)> {
        vec![
            ("rd_parked", self.parked.len()),
            ("rd_reads", self.reads.len()),
            ("rd_by_req", self.by_req.len()),
            ("rd_recalls", self.recalls.len()),
            ("rd_parked_rids", self.parked_rids.len()),
            ("rd_horizon_parked", self.horizon_parked.len()),
            ("rd_tail_refuse", self.tail_refuse.len()),
            ("rd_tail_expired", self.tail_expired.len()),
            ("rd_read_tails", self.read_tails.len()),
        ]
    }
}

#[derive(Debug, Default)]
pub(crate) struct ReadState {
    reads: BTreeMap<OpId, ReadReq>,
    by_req: BTreeMap<OpId, OpId>,
    recalls: BTreeMap<u64, Recalling>,
    recall_by_req: BTreeMap<OpId, u64>,
    parked: BTreeMap<u64, Parked>,
    next_park: u64,
    pub(super) parked_rids: BTreeMap<Rid, u64>,
    /// Plan 41 P41-01 (review S3): the grant recalls a local acknowledgement
    /// was still waiting for when its deadline aborted its durability park
    /// (`abort_durable_park_of`), by rid. The op's retry finds it completed
    /// and waits for them again (`dedup_acceptance_wait`); only recalls
    /// still running count.
    aborted_recalls: BTreeMap<Rid, BTreeSet<u64>>,
    /// `execute_local` found recalls (or a durability wait) needed;
    /// `finish` parks.
    pub(crate) parked_local: BTreeMap<Rid, (RecallWait, Option<u64>)>,
    /// Inodes an inbox op waits to execute on: no new grants until then.
    pub(crate) blocked: BTreeMap<Ino, WaitMs>,
    /// Strict reads answered by a tail to head (no live sequencer, or no
    /// P2P): the leader's job, not yet started, that later reads join —
    /// a tail that starts after a read began covers it — and each
    /// leader's followers.
    pub(crate) read_tail_open: Option<OpId>,
    pub(crate) read_tails: BTreeMap<OpId, Vec<OpId>>,
    /// Strict reads that went to a tail to head and that must end `EIO`,
    /// never degraded, if it fails: reads under a non-stealable stream (this
    /// node's, or one a peer's read waited for).
    tail_refuse: BTreeMap<OpId, Option<TimerId>>,
    /// Leaders of a tail whose own read ended at its bound while the tail was
    /// still queued or running: answered, so the tail's end does not answer
    /// them again.
    tail_expired: BTreeSet<OpId>,
    quarantine_timer: Option<TimerId>,
    /// The write-ahead lanes of the read-grant horizons, by
    /// [`GrantHorizon::index`].
    horizon: [HorizonLane; 2],
    /// The last strict read this node served found the root's horizon too
    /// short for the grant it would have made (`grant_horizon_covers`).
    horizon_missed: bool,
    /// Strict reads the root's horizon did not cover, held until the write
    /// the lane asked for is durable (`on_grant_horizon_persisted`), so the
    /// first read after a quiet spell gets its grant (and a scan's
    /// read-ahead) instead of a plain position.
    horizon_parked: Vec<HorizonParked>,
    /// Ends the hold of `horizon_parked` ([`HORIZON_PARK_MS`]).
    horizon_park_timer: Option<TimerId>,
    /// The hold ran out before the write landed: reads arriving until it
    /// does are answered at once (a scan would otherwise wait the bound
    /// again for every lookup).
    horizon_park_expired: bool,
}

/// A strict read held for the root's grant horizon.
#[derive(Debug)]
struct HorizonParked {
    /// When the hold ends, whatever the writes landing meanwhile: the
    /// arrival plus [`HORIZON_PARK_MS`], kept when the read is held again.
    deadline: WaitMs,
    from: NodeId,
    req: OpId,
    ino: Ino,
    dir: bool,
    name: Option<String>,
    ahead: ReadAhead,
}

/// The longest a strict read waits for the horizon write: a disk that syncs
/// slower than this (a loaded one: seconds) answers it with its position
/// alone, as the lane did before it held reads, so the wait never costs a
/// read more than this.
const HORIZON_PARK_MS: u64 = 100;

/// ADR-59 part B: the pause before a failed apply of a decided drop is tried
/// again (`Stats::drop_apply_errors`).
const DROP_APPLY_RETRY_MS: u64 = 1_000;

/// The most strict reads held for a horizon write; past it a read is
/// answered at once with its position alone.
const HORIZON_PARKED_MAX: usize = 4096;

/// One read-grant horizon's write-ahead lane (`Core::grant_horizon_covers`).
#[derive(Debug, Default)]
struct HorizonLane {
    /// A grant found the durable horizon short of what steady granting
    /// needs: `want` is to be written (`grant_horizon_after_event`).
    pending: bool,
    /// The horizon to ask for, an `until` of `Meta::persist_grant_horizon`.
    want: WaitMs,
    /// The write in flight (its `until`), if any: one at a time, later
    /// needs coalesce into the next, which carries the highest.
    writing: Option<WaitMs>,
}

/// Plan 30 §M8's view for `status`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReadView {
    pub reads_in_flight: usize,
    pub recalls_in_flight: usize,
    pub parked_acks: usize,
}

impl Core {
    /// Whether a read grant of `kind` up to `until` may be made: only up to
    /// the horizon known durable, so the persist-before-grant rule holds
    /// without a sync on the core. When the durable horizon is less than a
    /// grant's lifetime and a second ahead, a write of `now + span + 1 s`
    /// (stored a second more) is asked for off the core
    /// (`Action::PersistGrantHorizon`, from `grant_horizon_after_event`),
    /// whether or not this grant is covered: in steady reading the next
    /// grants always find the horizon ahead of them and no read waits for a
    /// write. A grant that is not covered is not made; its read is answered
    /// with the position alone.
    pub(crate) fn grant_horizon_covers(
        &mut self,
        kind: GrantHorizon,
        now: Now,
        until: WaitMs,
        replica: &dyn Replica,
    ) -> bool {
        let durable = replica.grant_horizon_known(kind);
        let span = self.cfg.read_delegation_ttl_ms + self.cfg.expiry_margin_ms;
        let ahead = now.wait.plus(span + 1_000);
        if durable < ahead {
            let lane = &mut self.rd.horizon[kind.index()];
            lane.want = lane.want.max(ahead);
            lane.pending = true;
        }
        let covered = until <= durable;
        if !covered {
            self.stats.read_grants_uncovered += 1;
            if kind == GrantHorizon::Root {
                self.rd.horizon_missed = true;
            }
        }
        covered
    }

    /// Issues the write-ahead a grant asked for, if none is in flight.
    pub(crate) fn grant_horizon_after_event(
        &mut self,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        for kind in GrantHorizon::ALL {
            let lane = &mut self.rd.horizon[kind.index()];
            if !lane.pending || lane.writing.is_some() {
                continue;
            }
            lane.pending = false;
            if lane.want <= replica.grant_horizon_known(kind) {
                continue;
            }
            let until = lane.want;
            lane.writing = Some(until);
            self.stats.grant_horizon_writes += 1;
            out.push(Action::PersistGrantHorizon { kind, until });
        }
    }

    /// `Action::PersistGrantHorizon` finished. The horizon's new value is
    /// read from the replica when a grant next asks; a failure only counts
    /// (the next grant asks again).
    pub(crate) fn on_grant_horizon_persisted(
        &mut self,
        now: Now,
        kind: GrantHorizon,
        until: WaitMs,
        durable: Option<WaitMs>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let lane = &mut self.rd.horizon[kind.index()];
        if lane.writing == Some(until) {
            lane.writing = None;
        }
        // Another write is wanted (a later need outran this one): a read
        // that is still short may wait for that too.
        let again = lane.pending && durable.is_some();
        if durable.is_none() {
            self.stats.grant_horizon_failed += 1;
        }
        if kind != GrantHorizon::Root {
            return;
        }
        self.rd.horizon_park_expired = false;
        // The reads held for the write are served now, as if they had just
        // arrived: with the horizon durable they are granted. A failed
        // write serves them their position alone (`may_park` off), as an
        // uncovered read was before the hold.
        self.serve_horizon_parked(now, again, replica, out);
    }

    /// `Timer::HorizonPark`: the write has not landed in
    /// [`HORIZON_PARK_MS`]; the reads held for it get their position alone.
    pub(crate) fn on_horizon_park_timer(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.rd.horizon_park_timer = None;
        self.rd.horizon_park_expired = true;
        self.serve_horizon_parked(now, false, replica, out);
    }

    fn serve_horizon_parked(
        &mut self,
        now: Now,
        may_park: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(id) = self.rd.horizon_park_timer.take() {
            self.cancel_timer(id, out);
        }
        for p in std::mem::take(&mut self.rd.horizon_parked) {
            // A read held again keeps its own deadline: the bound is per
            // read, not per hold.
            let until = may_park.then_some(p.deadline);
            self.serve_read_index(
                now, p.from, p.req, p.ino, p.dir, p.name, p.ahead, until, replica, out,
            );
        }
    }

    #[cfg(test)]
    pub(crate) fn read_view_horizon_parked(&self) -> usize {
        self.rd.horizon_parked.len()
    }

    pub fn read_view(&self) -> ReadView {
        ReadView {
            reads_in_flight: self.rd.reads.len(),
            recalls_in_flight: self.rd.recalls.len(),
            parked_acks: self.rd.parked.len(),
        }
    }

    /// At start: a previous incarnation's grants may still be honoured.
    pub(crate) fn read_start(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        // Not gated on `read_delegations`: the horizon is also the takeover
        // floor's read part (`persist_floor`), which is armed whatever that
        // setting, and acknowledgements wait on it as on a grant's.
        if let Some(until) = replica.load_grant_quarantine(now, self.dl_t().read_span as i64) {
            tracing::info!(
                node = self.cfg.node_id,
                wait_ms = until.since(now.wait),
                "read delegations granted before this restart may still be honoured; \
                 acknowledgements wait until they have expired"
            );
            let id = self.set_timer_wait(until, Timer::GrantQuarantine, out);
            self.rd.quarantine_timer = Some(id);
        }
    }

    // ------------------------------------------------------------ holder

    /// Another node showed itself. A lone strict node's kernel cache must
    /// drain before anything another node started is acknowledged (see
    /// `Config::kernel_cache_ttl_ms`): the latch flips once, and the drain
    /// deadline joins the quarantine every acknowledgement waits on.
    pub(crate) fn note_foreign(&mut self, now: Now, replica: &dyn Replica, out: &mut Vec<Action>) {
        if self.cfg.kernel_cache_ttl_ms == 0 {
            return;
        }
        if let Some(until) = replica
            .read_delegations()
            .leave_alone(now.wait, self.cfg.kernel_cache_ttl_ms)
        {
            tracing::info!(
                node = self.cfg.node_id,
                drain_ms = self.cfg.kernel_cache_ttl_ms,
                "another node showed itself: strict mounts stop caching in the kernel; \
                 acknowledgements wait once for the entries cached until now to expire"
            );
            if self.rd.quarantine_timer.is_none() {
                let id = self.set_timer_wait(until, Timer::GrantQuarantine, out);
                self.rd.quarantine_timer = Some(id);
            }
        }
    }

    /// The sequencer answers where the state a strict reader reads is.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_read_index(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        ino: Ino,
        dir: bool,
        name: Option<String>,
        ahead: ReadAhead,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let deadline = Some(now.wait.plus(HORIZON_PARK_MS));
        self.serve_read_index(
            now, from, req, ino, dir, name, ahead, deadline, replica, out,
        );
    }

    /// [`Self::on_read_index`]; `park_until`: a read whose grant only the
    /// root's horizon kept back is held for the write the lane asked for
    /// until then, instead of being answered with its position alone
    /// (`None`: answered at once).
    #[allow(clippy::too_many_arguments)]
    fn serve_read_index(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        ino: Ino,
        dir: bool,
        name: Option<String>,
        ahead: ReadAhead,
        park_until: Option<WaitMs>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.note_foreign(now, replica, out);
        // Phase 2b: this node as the delegate of the subtree.
        if let Some(outcome) = self.deleg_read_index(now, from, ino, name.as_deref(), replica) {
            out.push(Action::Send {
                to: from,
                msg: PeerMsg::ReadIndexReply { req, outcome },
            });
            return;
        }
        // Phase 2b: keys under another node's live delegation have that
        // delegate's index, not the holder's (a stale requester's table):
        // send it there, and never grant a read delegation over them.
        if let Some((n, gen)) = self.deleg_read_owner_gen(now, ino, name.as_deref(), replica) {
            if n != self.cfg.node_id {
                // The redirect carries the delegation's generation: the
                // requester's table may not list the delegate yet, and a
                // delegate is a route, never the lease holder.
                out.push(Action::Send {
                    to: from,
                    msg: PeerMsg::ReadIndexReply {
                        req,
                        outcome: ReadIndexOutcome::NotHolder { holder: n, gen },
                    },
                });
                return;
            }
        }
        let outcome = if !self.lease.usable(now, &self.cfg) {
            self.stats.read_index_refused += 1;
            let holder = self
                .lease
                .cached_holder
                .filter(|h| *h != self.cfg.node_id)
                .unwrap_or(0);
            ReadIndexOutcome::NotHolder { holder, gen: 0 }
        } else if self.lease.fenced() {
            self.stats.read_index_refused += 1;
            ReadIndexOutcome::Busy
        } else if !self.strict_answer_allowed(now, out) || !self.ensure_granting_marked(out) {
            // Plan 30 §M9: a tenure that may be taken over before its
            // lease expires answers strict reads only with fresh S3
            // liveness, and only once the lease says it does (its
            // successor then waits the horizon out).
            self.stats.read_index_refused += 1;
            ReadIndexOutcome::Busy
        } else {
            let epoch = self.lease.epoch().unwrap_or(0);
            self.rd.horizon_missed = false;
            let grant = self.maybe_grant(now, from, ino, epoch, replica);
            // The children granted besides (a scan's next lookups), made
            // before the position is read like the grant above. Only here,
            // where this node answers for itself: the request is the plain
            // read of `ino` (all the redirects above and the delegate's
            // answer are keyed on it and carry no read-ahead).
            let ahead_grants = match &ahead {
                ReadAhead::Listing if dir => {
                    self.grant_ahead(now, from, (ino, None), epoch, replica)
                }
                ReadAhead::Siblings { dir: parent, name } => {
                    // The directory's entries are this node's to answer
                    // for by its table, whatever the requester's says.
                    let root_owned = self
                        .deleg_read_owner(now, *parent, Some(name), replica)
                        .is_none()
                        && self.deleg_read_owner(now, *parent, None, replica).is_none();
                    if root_owned {
                        self.grant_ahead(now, from, (*parent, Some(name)), epoch, replica)
                    } else {
                        None
                    }
                }
                _ => None,
            };
            // Nothing was granted only because the root's horizon is not
            // durable that far yet (the first read after a quiet spell):
            // the lane is writing it now, so hold the read for the write
            // and grant then, rather than answer a scan's first lookup
            // plain and every lookup after it until the write lands.
            if park_until.is_some_and(|d| now.wait < d)
                && !self.rd.horizon_park_expired
                && grant.is_none()
                && ahead_grants.is_none()
                && self.rd.horizon_missed
            {
                // A read held past its deadline (the timer ran late: a
                // loaded core) is answered now, plain, never dropped.
                let (late, held): (Vec<_>, Vec<_>) = std::mem::take(&mut self.rd.horizon_parked)
                    .into_iter()
                    .partition(|p| p.deadline <= now.wait);
                self.rd.horizon_parked = held;
                for p in late {
                    self.serve_read_index(
                        now, p.from, p.req, p.ino, p.dir, p.name, p.ahead, None, replica, out,
                    );
                }
                if self.rd.horizon_parked.len() < HORIZON_PARKED_MAX {
                    let deadline = park_until.unwrap_or(now.wait);
                    self.stats.read_index_horizon_parked += 1;
                    self.rd.horizon_parked.push(HorizonParked {
                        deadline,
                        from,
                        req,
                        ino,
                        dir,
                        name,
                        ahead,
                    });
                    if self.rd.horizon_park_timer.is_none() {
                        let id = self.set_timer_wait(deadline, Timer::HorizonPark, out);
                        self.rd.horizon_park_timer = Some(id);
                    }
                    return;
                }
            }
            // After the grants (see `readdeleg`'s ordering argument).
            let child = name.as_deref().map(|n| (n, replica.lookup_ino(ino, n)));
            let touched = replica.unshipped_touches_read(ino, dir, child)
                || ahead_grants.as_ref().is_some_and(|a| {
                    let inos: Vec<Ino> = a.grants.iter().map(|(i, _)| *i).collect();
                    replica.unshipped_touches_inos(&inos)
                });
            let pending = if touched {
                replica.journal_position(epoch)
            } else {
                None
            };
            if pending.is_some() {
                // The reader waits for the ship that carries it: soon.
                self.nudge(now, out);
            }
            self.stats.read_index_served += 1;
            tracing::debug!(
                node = self.cfg.node_id,
                from,
                ino,
                dir,
                ?name,
                touched,
                head = self.ship.head_seq,
                ?pending,
                granted = grant.is_some(),
                ahead_granted = ahead_grants.as_ref().map_or(0, |a| a.grants.len()),
                "answered a ReadIndex"
            );
            ReadIndexOutcome::Ok {
                position: Position {
                    seq: self.ship.head_seq,
                    pending,
                    streams: Default::default(),
                },
                grant,
                ahead: ahead_grants,
            }
        };
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::ReadIndexReply { req, outcome },
        });
    }

    /// Read delegations on the next children of directory `dir`, for a
    /// scan that will look them up one by one (`View::lookup` reads each
    /// child strictly, and a delegation spares it a round trip). At most
    /// `read_ahead_grants`, taken in name order from `from` (the entry
    /// looked up) or from the first; each an ordinary grant, so a write to
    /// any one of them recalls it as it would a single grant. Made before
    /// the answer's position is read, with the single grant's lifetime
    /// (capped by the lease) and one persisted grant horizon.
    ///
    /// Not granted: directories (a lookup of one keeps its strict read),
    /// an inode an inbox op waits to execute on (`blocked`), an inode a
    /// delegate owns (its owner grants it), and nothing at all in a
    /// continuation epoch or when this node cannot grant.
    fn grant_ahead(
        &mut self,
        now: Now,
        to: NodeId,
        (dir, from): (Ino, Option<&String>),
        epoch: u64,
        replica: &dyn Replica,
    ) -> Option<Box<crate::event::AheadGrants>> {
        let limit = self.cfg.read_ahead_grants;
        if limit == 0
            || !self.cfg.read_delegations
            || self.lease.epoch_held()
            || to == self.cfg.node_id
        {
            return None;
        }
        if self.own_stream_covers(dir, replica) {
            return None;
        }
        self.lease.held.as_ref()?;
        let left = self.lease.honour_left_ms(now, &self.cfg)?;
        let ttl = self.dl_t().read_grant_ttl(left);
        if ttl <= 0 {
            return None;
        }
        // At most `read_grants_per_node` live on the node, the single
        // grant just made included: past it the read-ahead grants nothing.
        let room = self
            .cfg
            .read_grants_per_node
            .saturating_sub(replica.read_delegations().live_for_node(to, now.wait));
        if room == 0 {
            return None;
        }
        let limit = limit.min(room);
        let inos: Vec<Ino> = replica
            .children_ahead(dir, from.map(String::as_str), limit)
            .into_iter()
            .filter(|(_, is_dir)| !*is_dir)
            .map(|(ino, _)| ino)
            .filter(|ino| {
                !self
                    .rd
                    .blocked
                    .get(ino)
                    .is_some_and(|until| *until > now.wait)
                    && self.deleg_read_owner(now, *ino, None, replica).is_none()
                    && !self.under_pending_designation(now, *ino, replica)
                    // ADR-57: no grant over a key a pending acknowledged row
                    // touches (as `maybe_grant`'s).
                    && !replica.read_hold_touches_ino(*ino)
            })
            .collect();
        if inos.is_empty() {
            return None;
        }
        let until = now
            .wait
            .plus((ttl + self.cfg.expiry_margin_ms as i64) as u64);
        if !self.grant_horizon_covers(GrantHorizon::Root, now, until, replica) {
            return None;
        }
        let grants = replica
            .read_delegations()
            .grant_many(to, &inos, until, now.wait);
        if grants.is_empty() {
            return None;
        }
        self.stats.read_grants += grants.len() as u64;
        self.stats.read_ahead_grants += grants.len() as u64;
        Some(Box::new(crate::event::AheadGrants {
            ttl_ms: ttl as u64,
            epoch,
            grants,
        }))
    }

    fn maybe_grant(
        &mut self,
        now: Now,
        to: NodeId,
        ino: Ino,
        epoch: u64,
        replica: &dyn Replica,
    ) -> Option<ReadGrantMsg> {
        if !self.cfg.read_delegations || self.lease.epoch_held() || to == self.cfg.node_id {
            return None;
        }
        // ADR-57: no grant over keys a pending acknowledged row touches.
        if replica.read_hold_touches_ino(ino) {
            return None;
        }
        if self.own_stream_covers(ino, replica) {
            return None;
        }
        if self
            .rd
            .blocked
            .get(&ino)
            .is_some_and(|until| *until > now.wait)
            || self.under_pending_designation(now, ino, replica)
        {
            return None;
        }
        self.lease.held.as_ref()?;
        let margin = self.cfg.expiry_margin_ms as i64;
        // Never outlive the lease that backs the promise: on the honour
        // clock (plan 43 C7-H1, R6); no honour end, no grant.
        let left = self.lease.honour_left_ms(now, &self.cfg)?;
        let ttl = self.dl_t().read_grant_ttl(left);
        if ttl <= 0 {
            return None;
        }
        // The grant's record runs on this node's wait clock; the restart
        // horizon is persisted as a boot stamp of it (plan 43 C7a).
        let until = now.wait.plus((ttl + margin) as u64);
        if !self.grant_horizon_covers(GrantHorizon::Root, now, until, replica) {
            return None;
        }
        let id = replica.read_delegations().grant(to, ino, until);
        self.stats.read_grants += 1;
        Some(ReadGrantMsg {
            id,
            ttl_ms: ttl as u64,
            epoch,
        })
    }

    /// What acknowledging a mutation with these touched inodes must wait
    /// for, the recalls started. `None`: nothing (the common case, one
    /// lock and an empty map).
    pub(crate) fn recall_needed(
        &mut self,
        now: Now,
        inos: &[Ino],
        except: Option<NodeId>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Option<(BTreeSet<u64>, Option<WaitMs>)> {
        if !self.cfg.recall_before_ack {
            return None;
        }
        let need = replica.read_delegations().touching(inos, except, now.wait);
        self.start_recalls(now, need, out)
    }

    /// Plan 41 P41-01: what an acceptance answered from the dedup (an op
    /// that took effect before, found completed) waits for: the
    /// read-delegation quarantine, as a fresh execution's acknowledgement
    /// does (`recall_needed`). A successor applies its predecessor's
    /// backup tail with the ops whose replies the predecessor held for a
    /// recall that never came back; their requesters' retries find them
    /// completed here, and the grants they were held for are what the
    /// quarantine (the takeover floor) stands for. With the inbox off the
    /// gate opens before the quarantine ends, so nothing else holds such
    /// an answer (`strict-isolated-reader-holder-step-forward` seed
    /// 217254: the successor answered its own client's create 0.4 s after
    /// the takeover, and the isolated reader served the name as absent
    /// for more than a second after that under its grant). Within one
    /// tenure a dedup hit is an op this tenure executed, whose own answer
    /// waited for the quarantine already; waiting again costs nothing once
    /// it is over.
    ///
    /// Within one tenure the answer may also have waited for a grant's
    /// recall that its deadline then gave up (`abort_durable_park_of`); a
    /// retry by `rid` waits for that recall, still running, again.
    pub(crate) fn dedup_acceptance_wait(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Option<RecallWait> {
        let mut wait = self.recall_needed(now, &[], None, replica, out);
        if let Some(grants) = self.rd.aborted_recalls.remove(&rid) {
            let live: BTreeSet<u64> = grants
                .into_iter()
                .filter(|g| self.rd.recalls.contains_key(g))
                .collect();
            if !live.is_empty() {
                wait.get_or_insert_with(Default::default).0.extend(live);
            }
        }
        wait
    }

    pub(crate) fn start_recalls(
        &mut self,
        now: Now,
        need: RecallNeed,
        out: &mut Vec<Action>,
    ) -> Option<(BTreeSet<u64>, Option<WaitMs>)> {
        if need.is_empty() {
            return None;
        }
        let mut waiting = BTreeSet::new();
        for g in need.grants {
            waiting.insert(g.id);
            if self.rd.recalls.contains_key(&g.id) {
                continue;
            }
            let req = self.op_id();
            let timer = self.set_timer_wait(g.until, Timer::GrantExpiry(g.id), out);
            self.rd.recalls.insert(g.id, Recalling { req, timer });
            self.rd.recall_by_req.insert(req, g.id);
            self.stats.recalls_sent += 1;
            tracing::debug!(
                node = self.cfg.node_id,
                delegate = g.node,
                ino = g.ino,
                grant = g.id,
                "recalling a read delegation"
            );
            out.push(Action::Send {
                to: g.node,
                msg: PeerMsg::DelegationRecall {
                    req,
                    ino: g.ino,
                    grant: g.id,
                },
            });
        }
        let quarantine = need.quarantine_until;
        if let (Some(at), None) = (quarantine, self.rd.quarantine_timer) {
            let id = self.set_timer_wait(at, Timer::GrantQuarantine, out);
            self.rd.quarantine_timer = Some(id);
        }
        let _ = now;
        Some((waiting, quarantine))
    }

    pub(crate) fn park(
        &mut self,
        now: Now,
        wait: RecallWait,
        durable: Option<u64>,
        what: ParkedWhat,
    ) -> u64 {
        self.park_with_deps(now, wait, durable, None, what)
    }

    pub(crate) fn park_with_deps(
        &mut self,
        now: Now,
        wait: RecallWait,
        durable: Option<u64>,
        deps: Option<Position>,
        what: ParkedWhat,
    ) -> u64 {
        self.rd.next_park += 1;
        let id = self.rd.next_park;
        if !wait.0.is_empty() || wait.1.is_some() {
            self.stats.recall_waits += 1;
        }
        if durable.is_some() {
            self.stats.acks_waited += 1;
        }
        self.rd.parked.insert(
            id,
            Parked {
                waiting: wait.0,
                quarantine: wait.1,
                durable,
                deps,
                stream_need: None,
                queue_gated: false,
                stale_lease: false,
                since: now.wait,
                what,
            },
        );
        id
    }

    /// Phase 2b: park an acknowledgement until stream transaction
    /// `(gen, idx)` is durable (`Core::deleg_stream_durable`).
    pub(crate) fn park_stream_need(
        &mut self,
        now: Now,
        gen: u64,
        idx: u64,
        what: ParkedWhat,
    ) -> u64 {
        self.rd.next_park += 1;
        let id = self.rd.next_park;
        self.stats.acks_waited += 1;
        if let ParkedWhat::Reply { rid, .. } = &what {
            self.rd.parked_rids.insert(*rid, id);
        }
        self.rd.parked.insert(
            id,
            Parked {
                waiting: BTreeSet::new(),
                quarantine: None,
                durable: None,
                deps: None,
                stream_need: Some((gen, idx)),
                queue_gated: false,
                stale_lease: false,
                since: now.wait,
                what,
            },
        );
        id
    }

    /// Phase 2b: the parks waiting on generation `gen`'s durability.
    pub(crate) fn stream_parks_of(&self, gen: u64) -> Vec<u64> {
        self.rd
            .parked
            .iter()
            .filter(|(_, p)| p.stream_need.is_some_and(|(g, _)| g == gen))
            .map(|(id, _)| *id)
            .collect()
    }

    /// Plan 43 C2 (D7): the parks waiting on a row of generation `gen`
    /// past `through`, the cut its end carried.
    pub(crate) fn stream_parks_past(&self, gen: u64, through: u64) -> Vec<u64> {
        self.rd
            .parked
            .iter()
            .filter(|(_, p)| p.stream_need.is_some_and(|(g, i)| g == gen && i > through))
            .map(|(id, _)| *id)
            .collect()
    }

    /// The parks waiting on a row of a delegate's stream: `(generation, index,
    /// since when it has waited)`.
    pub(crate) fn stream_parks(&self) -> impl Iterator<Item = (u64, u64, WaitMs)> + '_ {
        self.rd
            .parked
            .values()
            .filter_map(|p| p.stream_need.map(|(g, i)| (g, i, p.since)))
    }

    /// Tests: the parked reply of `rid`, if any: its reply generation, its
    /// position's pending journal position, whether it kept the rid's
    /// `completed` snapshot, and the journal seq it waits on.
    #[cfg(test)]
    pub(crate) fn parked_reply_of(
        &self,
        rid: Rid,
    ) -> Option<(
        u64,
        Option<constellation_meta::JournalPos>,
        bool,
        Option<u64>,
    )> {
        let id = self.rd.parked_rids.get(&rid)?;
        let p = self.rd.parked.get(id)?;
        match &p.what {
            ParkedWhat::Reply {
                gen,
                position,
                completed,
                ..
            } => Some((*gen, position.pending, completed.is_some(), p.durable)),
            _ => None,
        }
    }

    pub(crate) fn has_stream_parks(&self) -> bool {
        self.rd.parked.values().any(|p| p.stream_need.is_some())
    }

    /// This node's own client's answer, executed (or refused) here and never
    /// given, is in doubt from now on: retried by the same rid. A row that is
    /// not gated is replayed by this node's recovery, and its replay entry is
    /// marked unacked, so that a refusal of it is this client's answer, not a
    /// conflict copy (the mark is dropped when the client is told, `finish`).
    /// `to_lease`: this node holds no tenure to answer from the row under
    /// (Q-STALE-ROOT-ANSWER), so the retry takes the lease path (the op is
    /// routed to the sequencer in force, or this node takes the lease and the
    /// holding rule applies) instead of backing off at `forward_backoff_ms` to
    /// its own delegation, which finds the same row each time.
    pub(crate) fn own_answer_in_doubt(
        &mut self,
        now: Now,
        rid: Rid,
        class: constellation_meta::RowCommit,
        to_lease: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if !class.gated() {
            self.replay.unacked.insert(rid);
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = ClientPhase::WaitingLease;
            c.mark_sent();
        }
        if to_lease {
            self.lease_path(now, rid, replica, out);
        } else {
            self.retry_or_lease(now, rid, replica, out);
        }
    }

    /// Phase 2b: answer a parked acknowledgement `Busy` (the requester,
    /// or this node's client, retries by rid).
    pub(crate) fn abort_park_busy(
        &mut self,
        now: Now,
        id: u64,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.abort_park(now, id, MutateOutcome::Busy, replica, out);
    }

    /// [`Self::abort_park_busy`] with `reply` as what a peer's parked answer
    /// is told (every other park ignores it).
    fn abort_park(
        &mut self,
        now: Now,
        id: u64,
        reply: MutateOutcome,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(p) = self.rd.parked.remove(&id) else {
            return;
        };
        match p.what {
            ParkedWhat::Reply {
                to,
                req,
                rid,
                held_timer,
                ..
            } => {
                self.rd.parked_rids.remove(&rid);
                if let Some(t) = held_timer {
                    self.cancel_timer(t, out);
                }
                if let Some(req) = req {
                    out.push(Action::Send {
                        to,
                        msg: PeerMsg::MutateReply {
                            req,
                            outcome: reply,
                            base: None,
                            position: Position::ZERO,
                            gen: 0,
                            own_chunks: OwnChunks::None,
                            own_rows: None,
                            committed: false,
                            non_stealable: false,
                            stamp: None,
                        },
                    });
                }
            }
            ParkedWhat::Finish { rid, class, .. } => {
                // Executed here, never answered: in doubt from now on (a
                // later execution must find its row, and the deadline must
                // not take it for an op that never left this node — plan 43
                // C2g's review: it settled such an op locally `Abandoned`
                // while its row still landed).
                //
                // As `abort_durable_parks` does (ADR-52 review SHOULD-2): a
                // row that is not gated is replayed by this node's recovery,
                // and its replay entry is marked unacked, so that a refusal
                // of it is this client's answer, not a conflict copy. (A
                // stalled singleton held for its lease and found deposed
                // already, in the window before `finish_recovery`.)
                self.own_answer_in_doubt(now, rid, class, false, replica, out);
            }
            // Phase 2b: the root's execution parks (a lease lost with a
            // recall in flight): the requester is answered `Busy` and
            // re-sends; a local op takes the lease path; an inbox batch
            // is polled again by whoever holds the lease next.
            ParkedWhat::ExecuteReply {
                from,
                req,
                rid,
                held_timer,
                ..
            } => {
                self.rd.parked_rids.remove(&rid);
                if let Some(t) = held_timer {
                    self.cancel_timer(t, out);
                }
                if let Some(req) = req {
                    out.push(Action::Send {
                        to: from,
                        msg: PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::Busy,
                            base: None,
                            position: Position::ZERO,
                            gen: 0,
                            own_chunks: OwnChunks::None,
                            own_rows: None,
                            committed: false,
                            non_stealable: false,
                            stamp: None,
                        },
                    });
                }
            }
            ParkedWhat::ExecuteLocal { rid } => {
                self.dl.pending_exec.remove(&rid);
                if let Some(c) = self.clients.get_mut(&rid) {
                    c.phase = ClientPhase::WaitingLease;
                }
                self.retry_or_lease(now, rid, replica, out);
            }
            ParkedWhat::InboxRepoll { .. } => {}
            other => {
                self.rd.parked.insert(id, Parked { what: other, ..p });
            }
        }
    }

    /// ADR-58 C3: whether `rid`'s row is behind a *lost* chunk, the word the
    /// answer to its requester carries: held on a chunk that exists nowhere,
    /// or deferred behind the upload of a node that is gone. A node this one
    /// reaches (the requester itself, say, cut from S3) may still upload, so
    /// nothing is lost yet. Where the uploader is not known, or without P2P
    /// (no way to tell that it is gone), the answer claims less: not lost.
    fn rid_lost_chunk(&self, now: Now, rid: Rid, replica: &dyn Replica) -> bool {
        replica.rid_behind_lost_chunk(rid)
            && replica.rid_pending_uploaders(rid).is_none_or(|nodes| {
                self.cfg.p2p && nodes.iter().any(|node| !self.reach_verdict(now, *node).0)
            })
    }

    /// Plan 46 M0.2 (R4): `rid`'s answer, executed here and parked for
    /// durability, belongs to a row `repair drop-held` rolled back (its
    /// placeholder is queued): it can never be given. Answered `Busy` now
    /// — C2f's abort, which waited for the log to pass the row's journal
    /// seq (the next ship round, up to the idle backoff) — so the
    /// requester retries at once, to the placeholder's place.
    pub(crate) fn abort_parked_answer_of(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(id) = self.answer_parked(rid) else {
            return;
        };
        self.stats.acks_row_gone += 1;
        self.abort_park_busy(now, id, replica, out);
    }

    /// [`Self::abort_parked_answer_of`] as the drop's own apply does it: the
    /// peer is told `Held`, not `Busy`. It is true (this
    /// node is alive, the hold has ended, ask again for the outcome), and a
    /// settle's final ask is given one more window by it, never past the
    /// settle's cap; a `Busy` left that ask to run out just before the
    /// refusal reached it.
    fn answer_dropped_park(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(id) = self.answer_parked(rid) else {
            return;
        };
        self.stats.acks_row_gone += 1;
        self.abort_park(now, id, MutateOutcome::held(1), replica, out);
    }

    /// Whether `rid`'s executed answer is parked here (waiting for
    /// durability or recalls): the root ran it (ADR-54/55: it then says
    /// `yours` for no one).
    pub(crate) fn rid_answer_parked(&self, rid: Rid) -> bool {
        self.rd.parked_rids.get(&rid).is_some_and(|id| {
            matches!(
                self.rd.parked.get(id),
                Some(Parked {
                    what: ParkedWhat::Reply { .. },
                    ..
                })
            )
        })
    }

    /// ADR-59 part B (D4): the log carries the `DropHeld` record of the drop
    /// of `ino`; run its effect, settle the answers it refuses (D3: no
    /// client waits for a retry to learn it), answer the control op.
    fn apply_drop(
        &mut self,
        now: Now,
        op: Option<OpId>,
        ino: Ino,
        sessions: constellation_meta::LiveSessions,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let live = self.ops_naming_manifests_of(ino);
        let live_ops = |hash: &replicix_chunkfmt::ChunkHash| -> Vec<Rid> {
            live.iter()
                .filter(|(_, manifest)| constellation_meta::manifest_names(manifest, hash))
                .map(|(rid, _)| *rid)
                .collect()
        };
        let unanswered = |rid: Rid| self.unanswered(rid);
        // The `Refused` rows the apply journals are the archive's, at the
        // configuration this tenure's journal is in (plan 46 M1.1 step 4).
        let _class = constellation_meta::PendingClass::set(constellation_meta::RowCommit::group(
            self.root_config_version(),
            constellation_meta::GroupOn::Archive,
        ));
        // Without the lease (a deposed dropper, or one restarted after its
        // record shipped) the effect follows the log on this replica and
        // journals nothing: no `Refused` row could ship, the successor's gate
        // answers the rids from the record (`tail_retired`).
        let sequencer = self.lease.held.is_some() && !self.lease.lost;
        let applied = replica.drop_held_apply(
            ino,
            now.wall.0 / 1000,
            &unanswered,
            &live_ops,
            &sessions,
            sequencer,
        );
        match applied {
            Ok(dropped) => {
                if let Some(jseq) = dropped.pending {
                    // A follow-up decision: the effect waits for it too.
                    self.park(
                        now,
                        (BTreeSet::new(), None),
                        Some(jseq),
                        ParkedWhat::DropApply {
                            op,
                            ino,
                            epoch: dropped.pending_epoch,
                            sessions,
                        },
                    );
                    return;
                }
                self.stats.drops_applied += 1;
                if dropped.deposed {
                    self.stats.drops_applied_deposed += 1;
                }
                self.stats.drop_follow_ups += dropped.follow_ups as u64;
                self.stats.drop_apply_leftovers += dropped.leftovers as u64;
                // D3: no client waits for a retry to learn the refusal: every
                // park of a rid the drop refused or rolled back is settled
                // now (the retry meets the `Refused` row).
                for rid in dropped
                    .placeholders
                    .iter()
                    .chain(&dropped.refused)
                    .copied()
                    .collect::<Vec<_>>()
                {
                    self.answer_dropped_park(now, rid, replica, out);
                }
                if let Some(op) = op {
                    out.push(Action::ControlDone {
                        op,
                        result: Ok(ControlOk::DroppedHeld(dropped)),
                    });
                }
            }
            Err(e) => {
                // The plan stays, and so do the answers it holds: in doubt,
                // never `Ok` (D3). The apply is tried again after a pause;
                // the record is in the log, so it is ready then.
                self.stats.drop_apply_errors += 1;
                tracing::warn!(
                    error = %e,
                    ino,
                    retry_ms = DROP_APPLY_RETRY_MS,
                    "a decided drop could not be applied: answers held by an unapplied plan; \
                     retrying"
                );
                if let Some(op) = op {
                    out.push(Action::ControlDone {
                        op,
                        result: Err(format!(
                            "{e}: the drop is decided and its record is in the log; its apply \
                             is retried, and the answers it names wait for it"
                        )),
                    });
                }
                // The plan's record seq and epoch. A failed read of the
                // plans re-parks all the same (the record is in the log: seq
                // 0 is covered, epoch 0 is never fenced); the retry's apply
                // finds out.
                let plan = match replica.drop_plans() {
                    Ok(plans) => plans
                        .into_iter()
                        .find(|(i, ..)| *i == ino)
                        .map(|(_, jseq, epoch, _)| (jseq, epoch)),
                    Err(error) => {
                        tracing::warn!(%error, ino, "the drop plans could not be read: retrying the apply");
                        Some((0, 0))
                    }
                };
                if let Some((jseq, epoch)) = plan {
                    let at = now.wait.plus(DROP_APPLY_RETRY_MS);
                    self.park(
                        now,
                        (BTreeSet::new(), Some(at)),
                        Some(jseq),
                        ParkedWhat::DropApply {
                            op: None,
                            ino,
                            epoch,
                            sessions,
                        },
                    );
                    self.arm_grant_quarantine(at, out);
                }
            }
        }
    }

    /// A decided drop whose record never reached the log (D2): the plan
    /// goes, the operator is told nothing was dropped.
    fn cancel_drop(
        &mut self,
        op: Option<OpId>,
        ino: Ino,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Err(error) = replica.drop_held_cancel(ino) {
            tracing::warn!(%error, ino, "a decided drop could not be cancelled");
        }
        self.stats.drops_unapplied += 1;
        if let Some(op) = op {
            out.push(Action::ControlDone {
                op,
                result: Err(
                    "the lease (or the stream holding the record) was lost before the drop was \
                     in the log; nothing was dropped"
                        .to_string(),
                ),
            });
        }
    }

    /// ADR-59 part B: the drops a previous incarnation decided and did not
    /// apply: one whose record the log carries is applied now, before this
    /// node serves; one whose record is not in the log waits for it (shipped
    /// by this tenure) or, the lease lost, is cancelled with the park.
    pub(crate) fn drop_plans_start(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        for (ino, jseq, epoch, shipped) in replica.drop_plans_known() {
            // A stream holder's drop waits for its stream, whatever the lease.
            // (A plan that cannot be read is taken as one: parked, looked at
            // again there, never cancelled here.)
            if !matches!(replica.drop_plan_of(ino), Ok(None | Some(None))) {
                if shipped {
                    self.apply_drop(now, None, ino, Default::default(), replica, out);
                } else {
                    self.park(
                        now,
                        (BTreeSet::new(), None),
                        Some(jseq),
                        ParkedWhat::DropApply {
                            op: None,
                            ino,
                            epoch,
                            sessions: Default::default(),
                        },
                    );
                }
                continue;
            }
            // The record is in the log exactly when this node shipped it (the
            // plan says so, persisted by the acknowledgement of its row).
            // Else the park waits for the shipment, or for the log to move
            // past the tenure without the record (fenced, `complete_ready`):
            // the drop never happened. (Not `row_in_log`: for a closed epoch
            // it is a coverage test, true for a record that never shipped once
            // a successor sealed the tenure past its seq. Nor the journal's
            // acknowledged watermark, which stops below the held rows the
            // record was journaled above.)
            if jseq != 0 && !shipped && replica.applied_epoch() > epoch {
                self.cancel_drop(None, ino, replica, out);
            } else if jseq != 0 && !shipped {
                self.park(
                    now,
                    (BTreeSet::new(), None),
                    Some(jseq),
                    ParkedWhat::DropApply {
                        op: None,
                        ino,
                        epoch,
                        sessions: Default::default(),
                    },
                );
            } else {
                self.apply_drop(now, None, ino, Default::default(), replica, out);
            }
        }
    }

    /// The park of `rid`'s executed answer, waiting for durability: the
    /// answer has certainly not left this node (plan 46 M0.2 review: what
    /// makes a group row's drop a placeholder).
    pub(crate) fn answer_parked(&self, rid: Rid) -> Option<u64> {
        if let Some(&id) = self.rd.parked_rids.get(&rid) {
            if matches!(
                self.rd.parked.get(&id),
                Some(Parked {
                    durable: Some(_),
                    what: ParkedWhat::Reply {
                        completed: Some(_),
                        ..
                    },
                    ..
                })
            ) {
                return Some(id);
            }
        }
        // ADR-59 part B (D3): an own client's `Finish` parked for durability
        // is an answer that has not left either (a settle's own refusal is
        // no executed op's answer).
        self.rd.parked.iter().find_map(|(id, p)| {
            (p.durable.is_some()
                && matches!(
                &p.what,
                ParkedWhat::Finish { rid: r, outcome: MutateOutcome::Accepted { .. }, .. } if *r == rid
            ))
            .then_some(*id)
        })
    }

    /// Whether whoever asked for `rid` has certainly had no answer yet: it is parked here
    /// ([`Self::answer_parked`]). The drain's own run of a queued change says nothing
    /// about that: the change may have been answered before it was queued. (Unless the
    /// client is here again, which it is only when it got none.)
    pub(crate) fn unanswered(&self, rid: Rid) -> bool {
        let Some(id) = self.answer_parked(rid) else {
            return false;
        };
        if !matches!(self.rd.parked[&id].what, ParkedWhat::Finish { .. }) {
            return true;
        }
        self.clients.get(&rid).is_some_and(|c| {
            c.also_client || !matches!(c.origin, super::client::Origin::Replay { .. })
        })
    }

    /// The forwarded ops parked here unexecuted (`ExecuteReply`): their
    /// rids and ops (`repair drop-held` asks which chunks they name).
    pub(crate) fn parked_exec_ops(&self) -> impl Iterator<Item = (Rid, &MutateOp)> {
        self.rd.parked.values().filter_map(|p| match &p.what {
            ParkedWhat::ExecuteReply { rid, op, .. } => Some((*rid, op)),
            _ => None,
        })
    }

    /// Whether an op is parked behind the replay queue (plan 46 M0.2, R3).
    pub(crate) fn queue_parks(&self) -> bool {
        self.rd.parked.values().any(|p| p.queue_gated)
    }

    /// Plan 30 §M11: park a forwarded op's *execution* (the root recalls
    /// the write delegations first, or waits for `deps`); the requester
    /// is answered `Held` before its RPC times out and re-attaches.
    /// `queue_gated` (plan 46 M0.2, R3): it waits for the replay queue.
    #[allow(clippy::type_complexity)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn park_exec_reply(
        &mut self,
        now: Now,
        wait: RecallWait,
        deps: Option<Position>,
        from: NodeId,
        (req, rid, op, acked_through, tag, settle, fence): (
            OpId,
            Rid,
            MutateOp,
            u64,
            constellation_meta::locks::LockTag,
            bool,
            super::holder::Fence,
        ),
        queue_gated: bool,
        out: &mut Vec<Action>,
    ) {
        let id = self.park_with_deps(
            now,
            wait,
            None,
            deps,
            ParkedWhat::ExecuteReply {
                from,
                req: Some(req),
                rid,
                op,
                acked_through,
                deps: deps.unwrap_or(Position::ZERO),
                held_timer: None,
                tag,
                settle,
                fence,
                arrived: now.wait,
            },
        );
        self.rd.parked_rids.insert(rid, id);
        let timer = self.set_timer_wait(
            now.wait.plus(self.cfg.recall_hold_ms),
            Timer::HeldReply(id),
            out,
        );
        if let Some(parked) = self.rd.parked.get_mut(&id) {
            parked.queue_gated = queue_gated;
            if let ParkedWhat::ExecuteReply { held_timer, .. } = &mut parked.what {
                *held_timer = Some(timer);
            }
        }
    }

    /// Plan 43 C2 (§5.3 item 5): a settle of `rid` arrived while the rid's
    /// earlier attempt is parked here *unexecuted* (`ExecuteReply`: waiting
    /// for a recall or its `deps`): drop that park, so it can never execute
    /// the op after the settle (`true`). Its requester is the settle's: it
    /// stopped waiting for the attempt. A parked *answer* (executed, waiting
    /// for durability or recalls) is left for the settle to re-attach to.
    pub(crate) fn drop_unexecuted_park(&mut self, rid: Rid, out: &mut Vec<Action>) -> bool {
        let Some(&id) = self.rd.parked_rids.get(&rid) else {
            return false;
        };
        if !matches!(
            self.rd.parked.get(&id),
            Some(Parked {
                what: ParkedWhat::ExecuteReply { .. },
                ..
            })
        ) {
            return false;
        }
        self.rd.parked_rids.remove(&rid);
        if let Some(Parked {
            what:
                ParkedWhat::ExecuteReply {
                    held_timer: Some(t),
                    ..
                },
            ..
        }) = self.rd.parked.remove(&id)
        {
            self.cancel_timer(t, out);
        }
        true
    }

    /// Plan 30 §M11: park a local op's execution.
    pub(crate) fn park_exec_local(
        &mut self,
        now: Now,
        wait: RecallWait,
        deps: Option<Position>,
        rid: Rid,
        queue_gated: bool,
    ) {
        // One park per rid: an op routed again while parked (its forward
        // beside the park was answered `Held`) waits for what it needs now.
        if !self.dl.pending_exec.insert(rid) {
            self.abort_exec_local_park(rid);
            self.dl.pending_exec.insert(rid);
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = ClientPhase::Recalling;
        }
        let id = self.park_with_deps(now, wait, None, deps, ParkedWhat::ExecuteLocal { rid });
        if let Some(p) = self.rd.parked.get_mut(&id) {
            p.queue_gated = queue_gated;
        }
    }

    /// Whether any parked continuation waits for a position.
    pub(crate) fn has_deps_parks(&self) -> bool {
        self.rd.parked.values().any(|p| p.deps.is_some())
    }

    /// When the latest live generation window ends (the root's wait clock)
    /// that `rid`'s local execution is parked on the recall of; `None` if it
    /// waits on no generation. The root outwaits a silent delegate once its
    /// window runs out, so that is the latest the park waits.
    pub(crate) fn exec_local_park_outwait(&self, rid: Rid) -> Option<WaitMs> {
        let id = self
            .rd
            .parked
            .iter()
            .find(|(_, p)| matches!(p.what, ParkedWhat::ExecuteLocal { rid: r } if r == rid))
            .map(|(id, _)| *id)?;
        self.park_outwait_end(id)
    }

    /// When the latest live generation window ends (the root's wait clock)
    /// that parked continuation `id` waits on the recall of; `None` if it
    /// waits on no live generation. Shared by the root's own parked op (held
    /// past its deadline) and the `Held` a parked settle sends its requester
    /// (`outwait_ms`).
    pub(crate) fn park_outwait_end(&self, id: u64) -> Option<WaitMs> {
        let p = self.rd.parked.get(&id)?;
        p.waiting
            .iter()
            .filter(|w| **w >= super::delegate::DELEG_WAIT_BASE)
            .filter_map(|w| {
                let gen = w - super::delegate::DELEG_WAIT_BASE;
                self.dl
                    .gens
                    .get(&gen)
                    .filter(|g| !g.ended)
                    .map(|_| self.gen_until(gen))
            })
            .max()
    }

    /// A test's: the first parked continuation's id, and a generation it is
    /// made to wait on as well.
    #[cfg(test)]
    pub(crate) fn first_park_for_tests(&self) -> Option<u64> {
        self.rd.parked.keys().next().copied()
    }

    /// The park `id` waits for journal seq `jseq`.
    #[cfg(test)]
    pub(crate) fn park_waits_for_row_for_tests(&mut self, id: u64, jseq: u64) {
        let park = self.rd.parked.get_mut(&id).expect("a park");
        park.durable = Some(jseq);
    }

    #[cfg(test)]
    pub(crate) fn park_waits_on_gen_for_tests(&mut self, id: u64, gen: u64) {
        if let Some(p) = self.rd.parked.get_mut(&id) {
            p.waiting.insert(super::delegate::DELEG_WAIT_BASE + gen);
        }
    }

    /// Phase 2b round 2: a local op parked on a recall (`ExecuteLocal`)
    /// reached its client deadline: the park is dropped (the op never
    /// ran; the client hears in doubt and retries by rid). Also when the op
    /// ends any other way while parked (`finish`, `finish_in_doubt`): what
    /// ended is never executed by a park it left.
    pub(crate) fn abort_exec_local_park(&mut self, rid: Rid) -> bool {
        let id = self
            .rd
            .parked
            .iter()
            .find(|(_, p)| matches!(p.what, ParkedWhat::ExecuteLocal { rid: r } if r == rid))
            .map(|(id, _)| *id);
        let Some(id) = id else {
            return false;
        };
        self.rd.parked.remove(&id);
        self.dl.pending_exec.remove(&rid);
        true
    }

    /// Phase 2b: the root lost its lease with executions parked on its
    /// generations' recalls — abort them (`Busy` to a requester, the
    /// lease path for a local op).
    pub(crate) fn abort_parks_waiting_on(
        &mut self,
        now: Now,
        ids: &BTreeSet<u64>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let parked: Vec<u64> = self
            .rd
            .parked
            .iter()
            .filter(|(_, p)| {
                // A release's wait (`release_recall_waits`) is not an
                // execution: `deleg_on_lease_gone` ends it on its own.
                !matches!(p.what, ParkedWhat::Release) && p.waiting.iter().any(|w| ids.contains(w))
            })
            .map(|(id, _)| *id)
            .collect();
        for id in parked {
            self.abort_park_busy(now, id, replica, out);
        }
    }

    /// Plan 30 §M11: a write delegation's wait id is done (its generation
    /// ended): release what waited on it.
    pub(crate) fn deleg_wait_done(
        &mut self,
        now: Now,
        id: u64,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        for p in self.rd.parked.values_mut() {
            p.waiting.remove(&id);
        }
        self.complete_ready(now, replica, out);
        // Phase 2b: the generations a cross-subtree op ended are granted
        // again once it ran.
        self.deleg_redelegate_after_cross(now, replica, out);
    }

    /// The root just appended delegate transactions: a local op of this
    /// node parked on a recall whose rid they complete (it was forwarded
    /// to the delegate before this node became the root, or before the
    /// recall began) has its outcome in the journal now. Its park is made
    /// ready, and `complete_ready` answers it from the completion (with
    /// the durability wait an acknowledgement needs) instead of letting
    /// it wait for the recall — which a delegate that is gone ends only
    /// at its grant's horizon, past the client's deadline: `EIO` for a
    /// write the log carried (long-delegated seed 79725). A refusal is an
    /// outcome too: a settle parked for a sticky holder is refused by that
    /// holder's row, and the generation it waits on may never end. (A failed
    /// read wakes nothing: the next append, or the deadline, asks again.)
    pub(crate) fn release_exec_parks_completed(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let mut any = false;
        for p in self.rd.parked.values_mut() {
            if let ParkedWhat::ExecuteLocal { rid } = p.what {
                let in_doubt = self
                    .clients
                    .get(&rid)
                    .is_some_and(|c| c.forwarded() || c.attempts > 0);
                if in_doubt && replica.completed_outcome(rid).ok().flatten().is_some() {
                    p.waiting.clear();
                    p.deps = None;
                    any = true;
                }
            }
        }
        if any {
            self.complete_ready(now, replica, out);
        }
    }

    /// ADR-64 (R4): the delegate's `ReleaseCut` row of `gen` is in this
    /// node's log. A settle parked on the generation's recall
    /// (`ExecuteReply { settle: true }`, `ExecuteLocal` of an own settle)
    /// whose keys are now at the cut no longer waits for it: it is woken and
    /// answered from what this node holds (dedup, else `ABANDONED`).
    pub(crate) fn root_cut_seen(
        &mut self,
        now: Now,
        gens: &BTreeSet<u64>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.cfg.root_ignores_cut {
            return;
        }
        let ids: BTreeSet<u64> = gens.iter().map(|g| super::delegate::wait_id(*g)).collect();
        let mut woken = 0u64;
        for p in self.rd.parked.values_mut() {
            if !p.waiting.iter().any(|w| ids.contains(w)) {
                continue;
            }
            let at_cut = match &p.what {
                ParkedWhat::ExecuteReply {
                    settle: true, op, ..
                } => replica.settle_at_cut(&super::holder::keys_of_op_in(op, replica)),
                ParkedWhat::ExecuteLocal { rid } => self.clients.get(rid).is_some_and(|c| {
                    c.settle && replica.settle_at_cut(&super::holder::keys_of_op_in(&c.op, replica))
                }),
                _ => false,
            };
            if at_cut {
                p.waiting.retain(|w| !ids.contains(w));
                woken += 1;
            }
        }
        if woken > 0 {
            self.complete_ready(now, replica, out);
        }
    }

    /// Phase 2b: whether any parked continuation still waits on the
    /// recall of generation `gen`.
    pub(crate) fn rd_has_recall_wait(&self, gen: u64) -> bool {
        let id = super::delegate::wait_id(gen);
        self.rd.parked.values().any(|p| p.waiting.contains(&id))
    }

    /// Phase 2b: whether any execution (a forwarded op, a local op, an
    /// inbox batch) is parked on the root at all — a re-delegation
    /// before it ran would only make it recall again.
    pub(crate) fn has_exec_parks(&self) -> bool {
        self.rd.parked.values().any(|p| {
            matches!(
                p.what,
                ParkedWhat::ExecuteReply { .. }
                    | ParkedWhat::ExecuteLocal { .. }
                    | ParkedWhat::InboxRepoll { .. }
            )
        })
    }

    /// Acknowledgements parked for durability (plan 30 §M9, `status`).
    pub(crate) fn parked_durable_count(&self) -> usize {
        self.rd
            .parked
            .values()
            .filter(|p| p.durable.is_some())
            .count()
    }

    /// Arm the quarantine timer at `at` (plan 30 §M9's successor floor
    /// joins M8's restart quarantine).
    pub(crate) fn arm_grant_quarantine(&mut self, at: WaitMs, out: &mut Vec<Action>) {
        if self.rd.quarantine_timer.is_none() {
            let id = self.set_timer_wait(at, Timer::GrantQuarantine, out);
            self.rd.quarantine_timer = Some(id);
        }
    }

    /// Plan 30 §M9: a local op parked for durability reached its deadline:
    /// answer it in doubt (its row is journaled here and ships when it
    /// can; the client's retry by rid finds it completed). `false` when
    /// `rid` is not parked for durability (a recall park: bounded by the
    /// grant's TTL, so the deadline lets it be).
    pub(crate) fn abort_durable_park_of(
        &mut self,
        rid: Rid,
        stopped_gens: &BTreeSet<u64>,
        out: &mut Vec<Action>,
    ) -> bool {
        let id = self
            .rd
            .parked
            .iter()
            .find(|(_, p)| {
                (p.durable.is_some()
                    || p.stream_need
                        .is_some_and(|(g, _)| stopped_gens.contains(&g)))
                    && matches!(p.what, ParkedWhat::Finish { rid: r, .. } if r == rid)
            })
            .map(|(id, _)| *id);
        let Some(id) = id else {
            return false;
        };
        if let Some(p) = self.rd.parked.remove(&id) {
            // Plan 41 P41-01 (review S3): the retry waits for the recalls
            // this park still waited for (ended ones are dropped here, so
            // the map stays bounded by the recalls running).
            let recalls = &self.rd.recalls;
            self.rd
                .aborted_recalls
                .retain(|_, g| g.iter().any(|id| recalls.contains_key(id)));
            let live: BTreeSet<u64> = p
                .waiting
                .into_iter()
                .filter(|g| recalls.contains_key(g))
                .collect();
            if !live.is_empty() {
                self.rd.aborted_recalls.insert(rid, live);
            }
        }
        let _ = out;
        true
    }

    /// Whether `rid`'s answer is parked (`ParkedWhat::Finish`) for its row's
    /// durability alone: no recall, no stream position, no dependency.
    pub(crate) fn durable_only_park_of(&self, rid: Rid) -> bool {
        self.rd.parked.values().any(|p| {
            p.durable.is_some()
                && p.waiting.is_empty()
                && p.stream_need.is_none()
                && p.deps.is_none()
                && matches!(p.what, ParkedWhat::Finish { rid: r, .. } if r == rid)
        })
    }

    /// Plan 30 §M9: the lease is gone; every acknowledgement parked for
    /// durability is answered as not given (see `backup.rs`). Returns how
    /// many.
    pub(crate) fn abort_durable_parks(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> u64 {
        self.abort_parks(now, false, replica, out)
    }

    /// Late-landing S2b: the tenure ends without a deposition (a release
    /// landed or was given up in doubt, a forced loss): a forward parked
    /// unexecuted is dropped as a deposition drops it, or a requester that
    /// keeps retrying keeps it fresh and it runs if this node holds the
    /// lease again. Parked answers are left as they are.
    pub(crate) fn drop_unexecuted_parks(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.abort_parks(now, true, replica, out);
    }

    fn abort_parks(
        &mut self,
        now: Now,
        only_unexecuted: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> u64 {
        let ids: Vec<u64> = self
            .rd
            .parked
            .iter()
            // (Plan 46 M0.2 review: an op parked behind the replay queue
            // waits for this node's queue, which a lost lease hands to the
            // recovery; its requester retries at the new holder.)
            // Late-landing S2b: nor an unexecuted forward, which would run
            // if this node regained the lease and the recall ended; its
            // requester retries by rid at the new holder.
            .filter(|(_, p)| {
                matches!(p.what, ParkedWhat::ExecuteReply { .. })
                    || (!only_unexecuted && (p.durable.is_some() || p.queue_gated))
            })
            .map(|(id, _)| *id)
            .collect();
        let mut n = 0;
        for id in ids {
            // Re-entrancy tolerance as `complete_ready` (M5's rule).
            let Some(p) = self.rd.parked.remove(&id) else {
                continue;
            };
            n += 1;
            match p.what {
                ParkedWhat::Reply {
                    to,
                    req,
                    rid,
                    held_timer,
                    ..
                } => {
                    self.rd.parked_rids.remove(&rid);
                    if let Some(t) = held_timer {
                        self.cancel_timer(t, out);
                    }
                    if let Some(req) = req {
                        out.push(Action::Send {
                            to,
                            msg: PeerMsg::MutateReply {
                                req,
                                outcome: MutateOutcome::Busy,
                                base: None,
                                position: Position::ZERO,
                                gen: 0,
                                own_chunks: OwnChunks::None,
                                own_rows: None,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                        });
                    }
                }
                ParkedWhat::DropApply {
                    op,
                    ino,
                    epoch,
                    sessions,
                } => {
                    // ADR-59 part B: a stream holder's drop does not rest on
                    // the lease; its record is fenced with the stream (the
                    // plan goes when the stream ends without it).
                    // (Nor is one that cannot be read cancelled.)
                    if !matches!(replica.drop_plan_of(ino), Ok(None | Some(None))) {
                        self.rd.parked.insert(
                            id,
                            Parked {
                                what: ParkedWhat::DropApply {
                                    op,
                                    ino,
                                    epoch,
                                    sessions,
                                },
                                ..p
                            },
                        );
                        n -= 1;
                        continue;
                    }
                    // The record reached the log before the lease went: the
                    // decision stands, and so does its apply.
                    let shipped = replica.journal_acked_seq().unwrap_or(0);
                    if p.durable.is_some_and(|j| self.archive_covers(j, shipped)) {
                        self.apply_drop(now, op, ino, sessions, replica, out);
                        continue;
                    }
                    // The record's segment is out (its PUT answers after the
                    // lease went): it may land, and then the log carries the
                    // decision, which a deposed dropper follows like every
                    // replica (D2) instead of deciding the opposite locally.
                    // The park stays; the PUT's ack, or the reader meeting the
                    // segment, releases it, and the fence rule (the log moved
                    // past the tenure without the record) cancels it if the
                    // PUT never lands.
                    if p.durable.is_some_and(|j| self.ship_in_flight_has(j)) {
                        self.rd.parked.insert(
                            id,
                            Parked {
                                what: ParkedWhat::DropApply {
                                    op,
                                    ino,
                                    epoch,
                                    sessions,
                                },
                                ..p
                            },
                        );
                        n -= 1;
                        continue;
                    }
                    // The lease went before the record left: it is fenced,
                    // nothing was dropped (D2).
                    self.cancel_drop(op, ino, replica, out);
                }
                ParkedWhat::Finish { rid, class, .. } => {
                    // Executed here but never acknowledged: in doubt, and
                    // retried by the same rid (the row is stranded and
                    // replayed by the recovery; `completed` dedups — a
                    // refusal too, since the holder journals refusals —
                    // and the replay entry is marked unacked so that a
                    // refusal of it is this client's answer, not a
                    // conflict copy).
                    //
                    // Plan 43 C1-4: a gated row is not replayed by this node
                    // (the recovery moves it to the member copy of its epoch,
                    // nothing is queued to mark): its client's retry dedups
                    // against the successor's re-ship if the group held it,
                    // and executes once if not.
                    if !class.gated() {
                        self.replay.unacked.insert(rid);
                    }
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.mark_sent();
                        c.phase = ClientPhase::WaitingLease;
                    }
                    self.retry_or_lease(now, rid, replica, out);
                }
                ParkedWhat::Control { op } => out.push(Action::ControlDone {
                    op,
                    result: Err("the lease was lost before the write was durable".into()),
                }),
                ParkedWhat::Release => {}
                ParkedWhat::InboxRepoll { .. } => {}
                ParkedWhat::ExecuteReply {
                    from,
                    req,
                    rid,
                    held_timer,
                    ..
                } => {
                    self.rd.parked_rids.remove(&rid);
                    if let Some(t) = held_timer {
                        self.cancel_timer(t, out);
                    }
                    // (Not executed: the requester retries by rid.)
                    if let Some(req) = req {
                        out.push(Action::Send {
                            to: from,
                            msg: PeerMsg::MutateReply {
                                req,
                                outcome: MutateOutcome::Busy,
                                base: None,
                                position: Position::ZERO,
                                gen: 0,
                                own_chunks: OwnChunks::None,
                                own_rows: None,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                        });
                    }
                }
                ParkedWhat::ExecuteLocal { rid } => {
                    self.dl.pending_exec.remove(&rid);
                    if let Some(c) = self.clients.get_mut(&rid) {
                        c.phase = ClientPhase::WaitingLease;
                    }
                    self.retry_or_lease(now, rid, replica, out);
                }
                ParkedWhat::ReleaseHeld { gen } => {
                    // Released as it stands: the root outwaits the read
                    // grants by its horizon anyway.
                    self.deleg_release_unheld(now, gen, replica, out);
                }
                ParkedWhat::ReleaseCutHeld { gen, cut_row } => {
                    // The same, for the release row after a cut.
                    self.deleg_cut_reads_clear(now, gen, cut_row, replica, out);
                }
            }
        }
        n
    }

    /// A forwarded op's reply must wait: park it, and answer `Held` if it
    /// is still parked shortly before the requester's RPC gives up.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn park_reply(
        &mut self,
        now: Now,
        wait: RecallWait,
        durable: Option<u64>,
        to: NodeId,
        req: OpId,
        rid: Rid,
        outcome: MutateOutcome,
        base: Option<Seq>,
        position: Position,
        gen: u64,
        class: constellation_meta::RowCommit,
        out: &mut Vec<Action>,
    ) {
        let id = self.park(
            now,
            wait,
            durable,
            ParkedWhat::Reply {
                to,
                req: Some(req),
                rid,
                outcome,
                base,
                position,
                gen,
                class,
                held_timer: None,
                blockers: None,
                completed: None,
            },
        );
        self.rd.parked_rids.insert(rid, id);
        self.arm_held_reply(now, id, out);
    }

    /// Arms the hold interval of the parked peer answer `id`
    /// ([`Self::on_held_reply_timer`]): its requester hears `Held` if the
    /// answer still waits then, the first attempt as a retry does
    /// ([`Self::reattach_parked`]).
    pub(crate) fn arm_held_reply(&mut self, now: Now, id: u64, out: &mut Vec<Action>) {
        let timer = self.set_timer_wait(
            now.wait.plus(self.cfg.recall_hold_ms),
            Timer::HeldReply(id),
            out,
        );
        if let Some(Parked {
            what: ParkedWhat::Reply { held_timer, .. },
            ..
        }) = self.rd.parked.get_mut(&id)
        {
            *held_timer = Some(timer);
        }
    }

    /// Keep `blockers` (worked out at `now`) with `rid`'s parked reply
    /// (see `Core::on_held_reply_timer`).
    pub(crate) fn keep_parked_blockers(
        &mut self,
        now: Now,
        rid: Rid,
        b: constellation_meta::RemoteBlockers,
    ) {
        let Some(id) = self.rd.parked_rids.get(&rid) else {
            return;
        };
        if let Some(Parked {
            what: ParkedWhat::Reply { blockers, .. },
            ..
        }) = self.rd.parked.get_mut(id)
        {
            *blockers = Some((now.wait, b));
        }
    }

    /// Plan 43 C2f: keep `rid`'s `completed` row with its reply parked for
    /// durability (`ParkedWhat::Reply::completed`).
    /// Unreadable: the reply is not kept, the requester is answered `Busy`
    /// and asks again by rid; `false` says so (nothing is parked any more).
    pub(crate) fn keep_parked_completed(
        &mut self,
        now: Now,
        rid: Rid,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(&id) = self.rd.parked_rids.get(&rid) else {
            return true;
        };
        let Some(Parked {
            what: ParkedWhat::Reply { completed, .. },
            ..
        }) = self.rd.parked.get_mut(&id)
        else {
            return true;
        };
        let Ok(now_completed) = replica.completed_outcome(rid) else {
            self.abort_park_busy(now, id, replica, out);
            return false;
        };
        *completed = now_completed;
        true
    }

    /// A retry of a forwarded op whose reply is parked: attach it. So is a `settle`,
    /// which only takes over the answer: it is no newer message of the op.
    pub(crate) fn reattach_parked(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        (rid, settle): (Rid, bool),
        retry_run_by: Option<HonourMs>,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(&id) = self.rd.parked_rids.get(&rid) else {
            return false;
        };
        let hold = self.cfg.recall_hold_ms;
        let timer = self.set_timer_wait(now.wait.plus(hold), Timer::HeldReply(id), out);
        let (to, r, held_timer) = match self.rd.parked.get_mut(&id) {
            Some(Parked {
                what:
                    ParkedWhat::Reply {
                        to,
                        req: r,
                        held_timer,
                        ..
                    },
                ..
            }) => (to, r, held_timer),
            Some(Parked {
                what:
                    ParkedWhat::ExecuteReply {
                        from,
                        req: r,
                        held_timer,
                        arrived,
                        fence,
                        ..
                    },
                ..
            }) => {
                // (The retry is a fresh arrival of the rid's latest message.)
                if !settle {
                    *arrived = now.wait;
                }
                // ADR-88 (DF4): and its echo, if valid, is a later bound for
                // the run than the park arrived with (a requester asks again
                // at its backoff with the stamp it has just heard); never an
                // earlier one.
                if let Some(run_by) = retry_run_by {
                    fence.run_by = Some(fence.run_by.map_or(run_by, |old| old.max(run_by)));
                }
                (from, r, held_timer)
            }
            _ => return false,
        };
        *to = from;
        *r = Some(req);
        let old = held_timer.replace(timer);
        if let Some(old) = old {
            self.cancel_timer(old, out);
        }
        true
    }

    /// Chunk close-stall-metered: `rid`'s reply was just parked for its
    /// acknowledgement's durability, and that waits for chunks only its
    /// requester can upload (`OwnChunks::Upload`): say so now, as a `Held`
    /// the requester re-sends after `held_retry_ms` (re-attaching), rather
    /// than after the hold interval — under `ack=s3` every forwarded `back`
    /// close would wait that long before its upload began.
    pub(crate) fn held_for_upload(
        &mut self,
        rid: Rid,
        own_chunks: OwnChunks,
        out: &mut Vec<Action>,
    ) {
        let Some(&id) = self.rd.parked_rids.get(&rid) else {
            return;
        };
        let Some(Parked {
            what:
                ParkedWhat::Reply {
                    to,
                    req,
                    held_timer,
                    gen,
                    ..
                },
            ..
        }) = self.rd.parked.get_mut(&id)
        else {
            return;
        };
        let Some(req) = req.take() else {
            return;
        };
        let (to, gen) = (*to, *gen);
        let old = held_timer.take();
        if let Some(old) = old {
            self.cancel_timer(old, out);
        }
        self.stats.held_replies += 1;
        self.stats.held_for_upload += 1;
        out.push(Action::Send {
            to,
            msg: PeerMsg::MutateReply {
                req,
                outcome: MutateOutcome::held(self.cfg.held_retry_ms),
                base: None,
                position: Position::ZERO,
                // (A delegate's: see `on_held_reply_timer`.)
                gen,
                own_chunks,
                own_rows: None,
                committed: false,
                non_stealable: false,
                stamp: None,
            },
        });
    }

    pub(crate) fn on_held_reply_timer(
        &mut self,
        now: Now,
        id: u64,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Chunk close-stall-metered: an acknowledgement's wait (durability
        // on the root, the stream's on a delegate) that needs its
        // requester's own chunks says so; a recall's or a parked
        // execution's never does (`OwnChunks`).
        //
        // Chunk close-stall-followup: what the transaction waits for is
        // kept from one hold interval to the next and worked out again
        // only every `own_record_wait_ms` (a walk of the unshipped journal
        // when the requester has chunks pending here, inside this step,
        // every 250 ms per parked reply otherwise). A kept answer can only
        // be too large: the transaction and everything before it are
        // fixed, so its blockers shrink as the requester reports chunks up
        // (a kept inode it already uploaded costs it an empty pass); the
        // refresh bounds that, and covers a row enrolled again meanwhile.
        // The requester repeats its upload on the same period by itself.
        let refresh = self.cfg.own_record_wait_ms.max(self.cfg.recall_hold_ms);
        let mut fresh = None;
        let own_chunks = match self.rd.parked.get(&id) {
            Some(Parked {
                what:
                    ParkedWhat::Reply {
                        to,
                        rid,
                        outcome,
                        position,
                        gen,
                        blockers,
                        ..
                    },
                durable,
                stream_need,
                ..
            }) if durable.is_some() || stream_need.is_some() => {
                let blockers = match blockers {
                    Some((at, kept)) if now.wait < at.plus(refresh) => kept.clone(),
                    _ => {
                        let upto = position.pending.map(|p| p.jseq);
                        let b = self.own_record_blockers(*to, *rid, outcome, *gen, upto, replica);
                        fresh = Some(b.clone());
                        b
                    }
                };
                match self.own_chunks_given(*to, (*gen, position), blockers, replica) {
                    upload @ OwnChunks::Upload(_) => upload,
                    _ => OwnChunks::None,
                }
            }
            _ => OwnChunks::None,
        };
        if let Some(b) = fresh {
            if let Some(Parked {
                what: ParkedWhat::Reply { blockers, .. },
                ..
            }) = self.rd.parked.get_mut(&id)
            {
                *blockers = Some((now.wait, b));
            }
        }
        // (The generation of a delegate's parked answer goes with the
        // `Held`: a delegate's answer says nothing about the lease, and the
        // requester caches no holder from it. Plan 43 C2g's sweeps: a
        // requester settling at a delegate cut from its dead root took the
        // delegate for the root and never took the lease over.)
        // ADR-87 (2.3.3): a decided answer to another node that waits for the
        // archive in a continuation epoch of one member says `Held { Archive }`:
        // the requester holds for it without a cap while it hears it, so the
        // capped outwait of ADR-82 is not used.
        let archive_hold = matches!(
            self.rd.parked.get(&id),
            Some(Parked {
                what: ParkedWhat::Reply { to, .. },
                durable: Some(_),
                ..
            }) if self.epoch_one_waits(*to != self.cfg.node_id)
        );
        // Plan 46 M1.2 step 13: a settle this root holds for the end of a
        // generation it outwaits says how long (relative, so no clock is
        // shared): the settling client moves its second deadline past it.
        // ADR-82 (Q-ARCHIVE-HELD-WINDOW, `sticky-s4-idle+unsettled+s3ack` seed
        // 691 at lr): a decided answer of the root's own (generation 0)
        // parked only for its commit (`durable`: the archive, a delegate's
        // row the log does not hold, the requester's own upload) says it
        // holds the op, outwait 0 (unknown: each answer rolls the
        // requester's deadline one window, capped), while this node's lease
        // is usable for it (`commit_wait_holds_settle`). Not behind a lost
        // chunk (ADR-58 C3/C5's labelled end), and step 13's value stays the
        // one source for an execution parked for a settle (one entry, one
        // outwait). A plain `Held` let the window end first while the root
        // that held the answer was reachable.
        let (outwait_ms, commit_hold) = match self.rd.parked.get(&id) {
            _ if archive_hold => (None, false),
            Some(Parked {
                what: ParkedWhat::ExecuteReply { settle: true, .. },
                ..
            }) => (
                self.park_outwait_end(id)
                    .map(|end| (end.0 - now.wait.0).max(0) as u64),
                false,
            ),
            Some(Parked {
                what: ParkedWhat::Reply { rid, gen: 0, .. },
                durable: Some(_),
                ..
            }) if self.commit_wait_holds_settle(now)
                && !self.rid_lost_chunk(now, *rid, replica) =>
            {
                (Some(0), true)
            }
            _ => (None, false),
        };
        // ADR-58 C3: an answer waiting for the durability of a row that the
        // ship plan holds behind a lost chunk says so. FX-3 (C5): with
        // `releasing` when a drop decided and not yet applied ends that hold
        // at its apply (the last ship round's word, or a plan that names the
        // rid now: the decision is newer than the round). `lost_chunk` itself,
        // the requester's label, is the plan's word alone.
        let (lost_chunk, releasing) = match self.rd.parked.get(&id) {
            Some(Parked {
                what: ParkedWhat::Reply { rid, .. } | ParkedWhat::ExecuteReply { rid, .. },
                durable: Some(_),
                ..
            }) => {
                let lost = self.rid_lost_chunk(now, *rid, replica);
                let releasing = lost
                    && (replica.rid_released_by_decided_drop(*rid)
                        || replica.drop_plan_names_rid(*rid));
                (lost, releasing)
            }
            _ => (false, false),
        };
        // ADR-54/55: an op parked here unexecuted (waiting for the recall of
        // the generation that owns its keys, or its `deps`) has not run, and
        // does not run before that recall has drained the delegate's stream:
        // a delegate that runs it meanwhile has its row appended first, and
        // the parked op then finds its rid completed. Its requester may run
        // it. An executed answer waiting for durability is the root's.
        let yours = matches!(
            self.rd.parked.get(&id),
            Some(Parked {
                what: ParkedWhat::ExecuteReply { .. },
                ..
            })
        );
        let (to, req, held_timer, durable, gen) = match self.rd.parked.get_mut(&id) {
            Some(Parked {
                what:
                    ParkedWhat::Reply {
                        to,
                        req,
                        held_timer,
                        gen,
                        ..
                    },
                durable,
                ..
            }) => (to, req, held_timer, durable, *gen),
            Some(Parked {
                what:
                    ParkedWhat::ExecuteReply {
                        from,
                        req,
                        held_timer,
                        ..
                    },
                durable,
                ..
            }) => (from, req, held_timer, durable, 0),
            _ => return,
        };
        // A durability wait (an S3 round trip) is longer than a LAN
        // recall: the retry comes back at the hold interval, not every
        // few ms.
        let retry_ms = if durable.is_some() {
            self.cfg.recall_hold_ms
        } else {
            self.cfg.held_retry_ms
        };
        *held_timer = None;
        if let Some(req) = req.take() {
            self.stats.held_replies += 1;
            if commit_hold {
                self.stats.settles_held_for_commit += 1;
            }
            out.push(Action::Send {
                to: *to,
                msg: PeerMsg::MutateReply {
                    req,
                    outcome: MutateOutcome::Held {
                        retry_ms,
                        outwait_ms,
                        lost_chunk,
                        releasing,
                        yours,
                        kind: if archive_hold {
                            constellation_meta::HoldKind::Archive
                        } else {
                            constellation_meta::HoldKind::Plain
                        },
                    },
                    base: None,
                    position: Position::ZERO,
                    gen,
                    own_chunks,
                    own_rows: None,
                    committed: false,
                    non_stealable: false,
                    stamp: None,
                },
            });
        }
    }

    /// The FUSE fast path wrote inodes that may carry delegations.
    pub(crate) fn on_recall_control(
        &mut self,
        now: Now,
        op: OpId,
        inos: Vec<Ino>,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        match self.recall_needed(now, &inos, None, replica, out) {
            None => out.push(Action::ControlDone {
                op,
                result: Ok(ControlOk::Done),
            }),
            Some(wait) => {
                self.park(now, wait, None, ParkedWhat::Control { op });
            }
        }
    }

    /// A release lets another node take over at once: every live grant
    /// must be gone first. `true`: parked; the release is re-issued when
    /// the recalls are done.
    ///
    /// The write delegations being recalled must end here first too
    /// (`release_recall_waits`).
    pub(crate) fn park_release_for_recalls(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let gens = self.release_recall_waits(now, out);
        let reads = if !self.cfg.read_delegations && self.cfg.kernel_cache_ttl_ms == 0 {
            None
        } else {
            // Releasing lets another node take over at once: that is
            // another node for the kernel-cache latch too.
            self.note_foreign(now, replica, out);
            // `all_live` carries the kernel drain, not the restart
            // quarantine.
            let need = replica.read_delegations().all_live(now.wait);
            self.start_recalls(now, need, out)
        };
        if reads.is_none() && gens.is_empty() {
            return false;
        }
        let (mut waiting, quarantine) = reads.unwrap_or_default();
        if !waiting.is_empty() {
            tracing::debug!(
                node = self.cfg.node_id,
                grants = waiting.len(),
                "release waits for read delegations to be recalled"
            );
        }
        waiting.extend(gens);
        self.park(now, (waiting, quarantine), None, ParkedWhat::Release);
        true
    }

    /// The bound of a release's wait for the generations being recalled
    /// (`release_recall_waits`) passed, or the lease went while it waited
    /// (`deleg_on_lease_gone`): the release stops waiting for them.
    pub(crate) fn on_release_recall_bound(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(w) = self.dl.release_wait.as_mut() else {
            return;
        };
        let first = !w.bound_passed;
        w.bound_passed = true;
        let gens = w.gens.clone();
        let left: Vec<u64> = gens
            .iter()
            .copied()
            .filter(|g| self.dl.gens.get(g).is_some_and(|s| !s.ended))
            .collect();
        if first && !left.is_empty() {
            self.stats.deleg_release_wait_bound += 1;
            tracing::warn!(
                node = self.cfg.node_id,
                generations = ?left,
                "the release's wait for recalls reached its bound; releasing without their end"
            );
        }
        let ids: BTreeSet<u64> = gens.iter().map(|g| super::delegate::wait_id(*g)).collect();
        for p in self.rd.parked.values_mut() {
            if matches!(p.what, ParkedWhat::Release) {
                p.waiting.retain(|id| !ids.contains(id));
            }
        }
        self.complete_ready(now, replica, out);
        // No release waits any more (the lease went with no release
        // parked, or the release went on): nothing for a later one. Not
        // while the release waits for its record's write: its re-entry
        // (`on_release_record_persisted`) must find the bound passed.
        if !self
            .rd
            .parked
            .values()
            .any(|p| matches!(p.what, ParkedWhat::Release))
            && !self.release_record_pending()
        {
            self.dl.release_wait = None;
        }
    }

    /// An op of `requester` not executed yet would touch `inos`: recall
    /// every live grant on them (the requester's own excepted) and block new
    /// grants on them until it executes (`recall_unblock`). `Some`: what its
    /// execution waits for (the grants and the table's quarantine).
    ///
    /// The root recalls before it executes — an inbox op, and a forwarded
    /// one (maintainer decision 2026-11-05, option (c)) — so that no row of
    /// it is journaled, let alone shipped, while a grant that misses it can
    /// still serve reads: then whoever answers the requester from the
    /// `Completed` row (a non-root's `inbox_enqueue` shortcut after the
    /// root crashed, say) answers after every such grant ended.
    ///
    /// `quarantine`: also wait out the table's quarantine (predecessor
    /// grants, the kernel drain). Not for an op whose requester is this
    /// node itself: its own acknowledgement waits for the quarantine after
    /// the execution (`recall_needed` again), and no other node answers its
    /// rid from the log; holding its execution too would only delay the
    /// op past its client's settle window under a long quarantine.
    pub(crate) fn recall_before_execute(
        &mut self,
        now: Now,
        requester: NodeId,
        inos: &[Ino],
        quarantine: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> Option<RecallWait> {
        let mut wait = self.recall_needed(now, inos, Some(requester), replica, out)?;
        if !quarantine {
            wait.1 = None;
            if wait.0.is_empty() {
                return None;
            }
        }
        let until = now.wait.plus(self.dl_t().read_block);
        for ino in inos {
            self.rd.blocked.insert(*ino, until);
        }
        Some(wait)
    }

    /// An inbox op would touch delegated inodes: recall, block new grants
    /// on them, and have the requester polled again when done.
    pub(crate) fn inbox_recall_first(
        &mut self,
        now: Now,
        node: NodeId,
        inos: &[Ino],
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) -> bool {
        let Some(wait) = self.recall_before_execute(now, node, inos, true, replica, out) else {
            return false;
        };
        self.park(now, wait, None, ParkedWhat::InboxRepoll { node });
        true
    }

    /// The op executed (an inbox op, a forwarded one): grants on its
    /// inodes may resume.
    pub(crate) fn recall_unblock(&mut self, now: Now, inos: &[Ino]) {
        for ino in inos {
            self.rd.blocked.remove(ino);
        }
        self.rd.blocked.retain(|_, until| *until > now.wait);
    }

    pub(crate) fn on_delegation_recalled(
        &mut self,
        now: Now,
        req: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Plan 46 M1.3 step 13: the answer to an abandon's void request.
        if self.deleg_abandon_acked(req) {
            self.abandon_progress(now, replica, out);
            return;
        }
        // ADR-46: the answer to this holder's own void after a restart.
        if self.deleg_restart_void_acked(req) {
            self.complete_ready(now, replica, out);
            return;
        }
        let Some(id) = self.rd.recall_by_req.remove(&req) else {
            return;
        };
        self.stats.recalls_acked += 1;
        self.grant_done(now, id, replica, out);
    }

    pub(crate) fn on_grant_expiry(
        &mut self,
        now: Now,
        id: u64,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if let Some(r) = self.rd.recalls.get(&id) {
            self.rd.recall_by_req.remove(&r.req);
            self.stats.recalls_expired += 1;
            tracing::info!(
                node = self.cfg.node_id,
                grant = id,
                "a read delegation's recall went unanswered; outwaited it (TTL + margin)"
            );
        }
        self.grant_done(now, id, replica, out);
    }

    pub(crate) fn on_grant_quarantine(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        self.rd.quarantine_timer = None;
        let q = replica.read_delegations().quarantine_until();
        if q > now.wait {
            let id = self.set_timer_wait(q, Timer::GrantQuarantine, out);
            self.rd.quarantine_timer = Some(id);
            return;
        }
        self.complete_ready(now, replica, out);
        self.deleg_read_quarantine_over(now, replica, out);
        // A takeover gate that waited for the quarantine can finish now.
        self.nudge(now, out);
    }

    fn grant_done(&mut self, now: Now, id: u64, replica: &dyn Replica, out: &mut Vec<Action>) {
        replica.read_delegations().forget(id);
        if let Some(r) = self.rd.recalls.remove(&id) {
            self.cancel_timer(r.timer, out);
            self.rd.recall_by_req.remove(&r.req);
        }
        for p in self.rd.parked.values_mut() {
            p.waiting.remove(&id);
        }
        self.deleg_read_grant_gone(now, id, replica, out);
        self.complete_ready(now, replica, out);
    }

    pub(crate) fn complete_ready(
        &mut self,
        now: Now,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Plan 30 §M9: a row at or below the journal's shipped watermark
        // is in the log — durable whatever the lease says now (long-acks3
        // seed 801715: the holder's segment landed while it was paused
        // past its lease; the acknowledgement it was parked for was
        // never released, and its client heard `EIO` at the deadline).
        let shipped = replica.journal_acked_seq().unwrap_or(0);
        // ADR-59 part B (D2): a decided drop whose record the log passed by:
        // the log is at a higher epoch than the tenure that journaled the
        // record, and does not carry it. Its dropper lost the lease before
        // the record shipped; the drop never happened.
        let fenced: Vec<u64> = self
            .rd
            .parked
            .iter()
            .filter(|(_, p)| match (&p.what, p.durable) {
                (ParkedWhat::DropApply { epoch, ino, .. }, Some(j)) => {
                    match replica.drop_plan_of(*ino) {
                        // A stream holder's: fenced with its stream (the strand of
                        // its unshipped record took the plan).
                        // (A plan that cannot be read may be decided: it waits.)
                        Err(_) | Ok(Some(Some(_))) => false,
                        Ok(None) => true,
                        Ok(Some(None)) => {
                            !self.archive_covers(j, shipped)
                                && matches!(replica.drop_plan_shipped(*ino), Ok(false))
                                && replica.applied_epoch() > *epoch
                        }
                    }
                }
                _ => false,
            })
            .map(|(id, _)| *id)
            .collect();
        for id in fenced {
            if let Some(Parked {
                what: ParkedWhat::DropApply { op, ino, .. },
                ..
            }) = self.rd.parked.remove(&id)
            {
                self.cancel_drop(op, ino, replica, out);
            }
        }
        // The log's index of each generation is read at most once for all
        // of them.
        let mut cache = super::delegate::StreamCache::default();
        let mut dropped: Vec<u64> = Vec::new();
        let mut gone: Vec<u64> = Vec::new();
        // (park id, code): answers released as the refusal the store holds.
        let mut refused: Vec<(u64, Code)> = Vec::new();
        let ready: Vec<u64> = self
            .rd
            .parked
            .iter()
            .filter(|(id, p)| {
                let ready = p.waiting.is_empty()
                    && p.quarantine.is_none_or(|q| q <= now.wait)
                    && p.durable
                        .is_none_or(|j| self.park_released(&p.what, j, shipped, replica))
                    // ADR-52: a singleton's answer held for a stale lease
                    // leaves when the archive carries its row or a fresh
                    // read finds the lease usable again (a renewal landed);
                    // `park_durable` alone would release a lone root's own
                    // answer at once.
                    && (!p.stale_lease
                        || p.durable.is_some_and(|j| self.archive_covers(j, shipped))
                        || self.lease.usable(self.fresh_now(), &self.cfg))
                    && p.deps.as_ref().is_none_or(|d| replica.reaches_streams(d))
                    && (!p.queue_gated
                        || match &p.what {
                            ParkedWhat::ExecuteReply { rid, op, .. } => {
                                !self.queue_gate_blocks(*rid, op, replica)
                            }
                            ParkedWhat::ExecuteLocal { rid } => self
                                .clients
                                .get(rid)
                                .is_none_or(|c| !self.queue_gate_blocks(*rid, &c.op, replica)),
                            _ => true,
                        })
                    && p.stream_need.is_none_or(|(g, i)| {
                        match self.deleg_stream_state_cached(g, i, replica, &mut cache) {
                            super::delegate::StreamState::Committed => true,
                            super::delegate::StreamState::Waiting => false,
                            super::delegate::StreamState::Dropped => {
                                dropped.push(**id);
                                false
                            }
                        }
                    });
                // ADR-59 part B (D3), over Plan 43 C2f: an answer about to
                // leave is what the store says at that moment, never a
                // snapshot taken earlier. `Executed` as it was parked:
                // released as it is. `Refused` (a drop rolled the row back
                // and refused its rid while the answer waited): the client
                // is told the refusal, not `Ok`. No outcome (the row is
                // gone, the retry meets the log): aborted.
                if let (
                    true,
                    Some(_),
                    ParkedWhat::Reply {
                        rid,
                        completed: Some(c),
                        ..
                    },
                ) = (ready, p.durable, &p.what)
                {
                    // (Unreadable: it stays parked and is looked at again.)
                    let Ok(completed) = replica.completed_outcome(*rid) else {
                        return false;
                    };
                    match completed {
                        Some(now) if now == *c => {}
                        Some(constellation_meta::CompletedOutcome::Refused { code }) => {
                            refused.push((**id, code));
                        }
                        _ => {
                            gone.push(**id);
                            return false;
                        }
                    }
                }
                // Plan 46 M1.1 step 5: the same for an own client's answer
                // (`Finish`) that waited long for its configuration's rule
                // (the archive past a change of the lease): its row was
                // rolled back (`repair drop-held`) while it waited, no
                // outcome is left, and the log passing its seq is no commit
                // (`drop-held-chain-backed` seed 592). ADR-59 part B (D3): a
                // refusal the drop wrote for the rid is the answer.
                if let (true, Some(_), ParkedWhat::Finish { rid, outcome, .. }) =
                    (ready, p.durable, &p.what)
                {
                    let Ok(completed) = replica.completed_outcome(*rid) else {
                        return false;
                    };
                    match completed {
                        // (A settle's own refusal is its answer already.)
                        Some(constellation_meta::CompletedOutcome::Refused { code })
                            if matches!(outcome, MutateOutcome::Accepted { .. }) =>
                        {
                            refused.push((**id, code));
                        }
                        None => match replica.try_journal_class_of_rid(*rid) {
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                gone.push(**id);
                                return false;
                            }
                            Err(_) => return false,
                        },
                        Some(_) => {}
                    }
                }
                ready
            })
            .map(|(id, _)| *id)
            .collect();
        // Plan 43 C2 (D7): a row that left the journal without the log
        // carrying it was dropped; its acknowledgement is never given.
        for id in dropped {
            self.stats.deleg_acks_dropped += 1;
            self.abort_park_busy(now, id, replica, out);
        }
        for id in gone {
            self.stats.acks_row_gone += 1;
            self.abort_park_busy(now, id, replica, out);
        }
        for id in ready {
            // Tolerate re-entrancy the way M5's `release_gated` does: a
            // continuation run earlier in this loop (a `finish`, which
            // re-enters `release_gated`) may have completed or replaced
            // later entries.
            let Some(mut p) = self.rd.parked.remove(&id) else {
                continue;
            };
            if let Some((_, code)) = refused.iter().find(|(i, _)| *i == id) {
                self.stats.answers_refused_at_release += 1;
                if let ParkedWhat::Reply { outcome, .. } | ParkedWhat::Finish { outcome, .. } =
                    &mut p.what
                {
                    *outcome = MutateOutcome::Errno(*code);
                }
            }
            // Plan 43 C2 (§3.3): an index answered under the delegation's
            // group: what `removal_safe` must keep covered.
            if let Some((g, i)) = p.stream_need {
                if let Some(d) = self.dl.mine.get_mut(&g) {
                    d.acked_max = d.acked_max.max(i);
                }
            }
            let waited = now.wait.since(p.since).max(0) as u64;
            if let Some((g, i)) = p.stream_need {
                self.stats.deleg_stream_acks_released += 1;
                self.stats.deleg_stream_ack_wait_ms += waited;
                self.stats.deleg_stream_ack_wait_max_ms =
                    self.stats.deleg_stream_ack_wait_max_ms.max(waited);
                let bucket = (u64::BITS - waited.leading_zeros()).min(15) as usize;
                self.stats.deleg_stream_ack_wait_hist[bucket] += 1;
                self.stats.deleg_stream_acks_slow += u64::from(waited >= SLOW_ACK_MS);
                self.stats.deleg_stream_acks_late += u64::from(waited >= LATE_ACK_MS);
                // Released by the log, not by the group's commit: the row
                // reached the log while the root's committed prefix (or the
                // backup's acknowledgement) had not been heard (ADR-41).
                // (A non-stealable stream's rows answered to another node
                // count only the epoch group's word, ADR-87.)
                let by_log = !self.cfg.ack_s3
                    && self.dl.mine.get(&g).is_some_and(|d| {
                        let group = if d.non_stealable && !self.cfg.ns_remote_final {
                            d.root_group_committed
                        } else {
                            Core::deleg_group_through(d)
                        };
                        group < i
                    });
                self.stats.deleg_stream_acks_by_log += u64::from(by_log);
            }
            // Plan 43 C1-2 (D4): a gated answer released because the gate
            // went off (the group is gone and no peer is eligible, or an
            // epoch hold took over), not because the row is committed, is
            // the answer a lone node gives: its row is re-tagged `Lone`
            // before the answer leaves, and a reply to a requester says it
            // is not committed (`MutateReply::committed`), so what a
            // deposition does with the row matches what the client was
            // told. Nothing that *waits* is re-decided; only a row about to
            // be answered on this node's disk alone. The answer is counted
            // and sourced as the lone node's it is (`Lone`), not as the
            // class it was parked for.
            //
            // The row the answer rests on is the rid's own transaction, not
            // what the answer waited for (`p.durable`): for an in-doubt rid
            // resolved from the journal (`resolve_in_doubt_then_execute`) that
            // is the journal's tip, a later op's row (long-backup seed 84
            // under `+commit`: two inbox ops of a takeover, answered `Lone`
            // with their rows still tagged `Archive`). `journal_class_of_rid`
            // sees unshipped rows only: a rid with none has its row in the log
            // (or gone), so nothing is judged or re-tagged, whatever the tip.
            let row = match &p.what {
                ParkedWhat::Reply { rid, .. } | ParkedWhat::Finish { rid, .. }
                    if p.durable.is_some() =>
                {
                    replica.journal_class_of_rid(*rid).map(|(first, _)| first)
                }
                _ => p.durable,
            };
            let unarchived = row.is_some_and(|j| {
                !self.archive_covers(j, shipped) && self.durable_jseq() == u64::MAX
            });
            // Plan 43 C2f review (§5.2, Q3): another node's answer released by
            // a continuation epoch's hold (the only way one leaves with the
            // gate off before the log carries it) is the hold's (a one-member
            // hold's, or the knob's): uncommitted, its row re-tagged so (never `Lone`): what a
            // deposition or `repair drop-held` does with the row then follows
            // the answer, which was given.
            let held_for_remote = unarchived && p.what.to_remote(self.cfg.node_id);
            let downgraded = unarchived
                && !held_for_remote
                && match &p.what {
                    // Plan 46 M1.1 review (SHOULD-1, ADR-33 step 5): a row of
                    // a configuration a change has replaced is answered by
                    // its own rule, committed once the gate is off
                    // (`durable_jseq`'s caps), and keeps it; the row of the
                    // configuration in force (or any row of an epoch's hold)
                    // is the one answered on this disk alone.
                    ParkedWhat::Reply { class, .. } | ParkedWhat::Finish { class, .. } => {
                        class.gated()
                            && (self.lease.epoch_held()
                                || class
                                    .config_version()
                                    .is_none_or(|v| v >= self.root_config_version()))
                    }
                    _ => false,
                }
                // (Nor a refusal that no node's disk can carry alone:
                // `finish` holds it for its own row.)
                && !matches!(&p.what, ParkedWhat::Finish { rid, .. }
                    if self.row_answers_remote(*rid, replica));
            // ADR-52: a singleton's answer held for a stale lease and
            // released because the log carries its row is the archive's
            // answer; released by a usable lease it is the singleton's it
            // was.
            let by_archive =
                p.stale_lease && p.durable.is_some_and(|j| self.archive_covers(j, shipped));
            // A re-tag the store fails leaves the row gated-class: the
            // answer can claim neither that class (nothing committed the
            // row) nor `Lone` (not recorded), so the op is answered a
            // non-final `Held` (the C1-2/C1-3 review; ADR-88 DF2: it was
            // `EIO`, for a row that stands). A peer asks again; this node's
            // own op asks again at its backoff.
            if held_for_remote {
                if let Some(j) = row {
                    if let Err(error) =
                        replica.reclass_journal_tx(j, constellation_meta::RowCommit::FINAL)
                    {
                        tracing::warn!(node = self.cfg.node_id, %error, "could not re-tag a row answered in a hold: held");
                        self.stats.held_unrecorded += 1;
                        if let ParkedWhat::Reply { outcome, .. } = &mut p.what {
                            *outcome = MutateOutcome::held(self.cfg.recall_hold_ms.max(50));
                        }
                    }
                }
            }
            // FX-1 (class K): an answer parked under a class other than the
            // hold's (a root group whose configuration lists no member, the
            // archive, a singleton's, an earlier epoch's hold) and released
            // while this node owns a hold group leaves as the hold's, as an
            // answer given in the hold is ([`Core::hold_answer_class`]): the
            // row re-tagged so before the answer claims the class. What
            // released it is a member's copy (`park_released` reads the hold's
            // acknowledgements in a hold group; the code does not check which
            // member), so the hold's class is what committed the row, never
            // the parked class's claim. Left alone: a `Final` class (it
            // never waits); a row the archive covers (the archive released
            // it, its label stays, and no unshipped row is left to re-tag);
            // a refusal the store holds (the refusal is the answer, no
            // class is claimed for it).
            let released_by_refusal = refused.iter().any(|(i, _)| *i == id);
            let want_hold: constellation_meta::RowCommit =
                self.root_rule(crate::core::Asker::Own).into();
            let hold_relabel = p.durable.is_some_and(|j| !self.archive_covers(j, shipped))
                && !released_by_refusal
                && self.hold_group()
                && match &p.what {
                    ParkedWhat::Reply { class, .. } | ParkedWhat::Finish { class, .. } => {
                        !class.is_final() && *class != want_hold
                    }
                    _ => false,
                };
            let mut hold_label = None;
            if hold_relabel {
                if let ParkedWhat::Reply { rid, outcome, .. }
                | ParkedWhat::Finish { rid, outcome, .. } = &mut p.what
                {
                    hold_label = Some(match self.hold_answer_class(replica, *rid) {
                        Ok(label) => label,
                        // The store failed the re-tag: the row keeps its
                        // old tag, so the answer claims no group (the
                        // parked class's claim is the K bug), and no
                        // record of it either. A non-final `Held`, sourced as
                        // this node's uncommitted answer as
                        // `held_unless_recorded` does; the requester's retry
                        // by rid re-tags and answers.
                        Err(_) => {
                            self.stats.held_unrecorded += 1;
                            *outcome = MutateOutcome::held(self.cfg.recall_hold_ms.max(50));
                            constellation_meta::RowCommit::LONE
                        }
                    });
                }
            }
            if downgraded {
                if let Some(j) = row {
                    if let Err(error) = replica.reclass_journal_tx(
                        j,
                        constellation_meta::RowCommit::Singleton {
                            config_version: self.root_config_version(),
                        },
                    ) {
                        tracing::warn!(node = self.cfg.node_id, %error, "could not re-tag a row answered with the gate off: held");
                        self.stats.held_unrecorded += 1;
                        if let ParkedWhat::Reply { outcome, .. }
                        | ParkedWhat::Finish { outcome, .. } = &mut p.what
                        {
                            *outcome = MutateOutcome::held(self.cfg.recall_hold_ms.max(50));
                        }
                    } else {
                        self.stats.acks_downgraded_lone += 1;
                    }
                }
            }
            if p.durable.is_some() {
                self.stats.ack_wait_ms_total += waited;
                let req = match &p.what {
                    ParkedWhat::Reply { req, .. } => req.map(|r| r.0),
                    _ => None,
                };
                tracing::trace!(
                    target: "constellation_authority::ack_wait",
                    node = self.cfg.node_id,
                    waited_ms = waited,
                    need = p.durable,
                    durable = self.durable_jseq(),
                    req,
                    "parked acknowledgement released"
                );
            } else {
                self.stats.recall_wait_ms_total += waited;
            }
            match p.what {
                ParkedWhat::Reply {
                    to,
                    req,
                    rid,
                    outcome,
                    base,
                    position,
                    gen,
                    held_timer,
                    // Worked out afresh: the reply leaves once.
                    blockers: _,
                    completed: _,
                    class,
                } => {
                    let class = if by_archive {
                        constellation_meta::RowCommit::ARCHIVE
                    } else if let Some(label) = hold_label {
                        label
                    } else if downgraded {
                        // The row's own version (never the placeholder 0).
                        class.as_singleton(self.root_config_version())
                    } else if held_for_remote {
                        constellation_meta::RowCommit::FINAL
                    } else if p.durable.is_some() {
                        self.released_label(replica, rid, class, shipped)
                    } else {
                        class
                    };
                    self.rd.parked_rids.remove(&rid);
                    if let Some(t) = held_timer {
                        self.cancel_timer(t, out);
                    }
                    if let Some(req) = req {
                        let (own_chunks, own_rows) =
                            self.own_reply_parts(to, rid, &outcome, (gen, &position), replica);
                        self.send_answer_committed(
                            now,
                            rid,
                            super::backup::EmissionPath::Release,
                            to,
                            PeerMsg::MutateReply {
                                req,
                                outcome,
                                base,
                                position,
                                gen,
                                own_chunks,
                                own_rows,
                                committed: false,
                                non_stealable: false,
                                stamp: None,
                            },
                            class,
                            class.gated(),
                            replica,
                            out,
                        );
                    }
                    // Answered `Held` already: the retry is answered from
                    // the holder's dedup.
                }
                ParkedWhat::Finish { rid, outcome, .. } if !super::backup::is_answer(&outcome) => {
                    // The store failed a re-tag (above): this node's own op
                    // asks again at its backoff instead of hearing `EIO`.
                    let _ = self.own_answer_unrecorded(now, rid, out);
                }
                ParkedWhat::Finish {
                    rid,
                    outcome,
                    class,
                } => self.finish_as(
                    now,
                    rid,
                    outcome,
                    AnswerSource::Sequenced(if by_archive {
                        constellation_meta::RowCommit::ARCHIVE
                    } else if let Some(label) = hold_label {
                        label
                    } else if downgraded {
                        class.as_singleton(self.root_config_version())
                    } else if p.durable.is_some() {
                        self.released_label(replica, rid, class, shipped)
                    } else {
                        class
                    }),
                    replica,
                    out,
                ),
                ParkedWhat::Control { op } => out.push(Action::ControlDone {
                    op,
                    result: Ok(ControlOk::Done),
                }),
                ParkedWhat::DropApply {
                    op, ino, sessions, ..
                } => self.apply_drop(now, op, ino, sessions, replica, out),
                ParkedWhat::Release => self.release_after_recalls(now, replica, out),
                ParkedWhat::InboxRepoll { node } => self.inbox_repoll(now, node, out),
                ParkedWhat::ExecuteReply {
                    from,
                    req,
                    rid,
                    op,
                    acked_through,
                    deps,
                    held_timer,
                    tag,
                    settle,
                    fence,
                    arrived,
                } => {
                    self.rd.parked_rids.remove(&rid);
                    if let Some(t) = held_timer {
                        self.cancel_timer(t, out);
                    }
                    // Late-landing S2b (the executor's freshness rule): an
                    // attempt whose latest message is older than the bound
                    // is not executed. Its requester is told to send it
                    // again (`Held`) if it is still waiting; that fresh
                    // arrival executes. One that went in doubt has no
                    // attempt to answer, and the reply is ignored.
                    if !settle && now.wait.since(arrived) >= self.dl_t().inbox_read_fresh as i64 {
                        self.stats.stale_parks_dropped += 1;
                        if let Some(req) = req {
                            out.push(Action::Send {
                                to: from,
                                msg: PeerMsg::MutateReply {
                                    req,
                                    outcome: MutateOutcome::held(self.cfg.recall_hold_ms.max(50)),
                                    base: None,
                                    position: Position::ZERO,
                                    gen: 0,
                                    own_chunks: OwnChunks::None,
                                    own_rows: None,
                                    committed: false,
                                    non_stealable: false,
                                    stamp: None,
                                },
                            });
                        }
                        continue;
                    }
                    // Executes now (the recall ended, `deps` are here); a
                    // retry answered `Held` meanwhile is answered from the
                    // dedup when it comes back.
                    self.on_mutate_request(
                        now,
                        from,
                        req.unwrap_or(OpId(0)),
                        rid,
                        op,
                        acked_through,
                        // What the requester had applied when it sent the
                        // op is not kept: 0 is below it, so the reply's
                        // `own_chunks` are worked out (`Core::own_chunks_for`).
                        (deps, 0),
                        tag,
                        settle,
                        // ADR-76 (review M3): the echo is not kept across the
                        // park, so a forward that no gate judged before it
                        // parked, and re-enters here under a generation (this
                        // node lost the lease meanwhile), is challenged,
                        // never run unbound. Its requester's timer sends it
                        // again with a fresh one (when `req` is `None`,
                        // nothing is answered). ADR-88: the instant a gate
                        // allowed it (`run_by`) is kept, and judged again at
                        // the release (`echo_gate`).
                        super::holder::Fence {
                            echo: None,
                            ..fence
                        },
                        replica,
                        out,
                    );
                }
                ParkedWhat::ReleaseHeld { gen } => {
                    // Released as it stands: the root outwaits the read
                    // grants by its horizon anyway.
                    self.deleg_release_unheld(now, gen, replica, out);
                }
                ParkedWhat::ReleaseCutHeld { gen, cut_row } => {
                    // The same, for the release row after a cut.
                    self.deleg_cut_reads_clear(now, gen, cut_row, replica, out);
                }
                ParkedWhat::ExecuteLocal { rid } => {
                    self.dl.pending_exec.remove(&rid);
                    if !self.clients.contains_key(&rid) {
                        continue;
                    }
                    if let Some(epoch) = self.lease.new_mutation_epoch(now, &self.cfg) {
                        let outcome =
                            self.resolve_in_doubt_then_execute(now, rid, epoch, replica, out);
                        tracing::debug!(
                            node = self.cfg.node_id,
                            ?rid,
                            ?outcome,
                            "parked local execution ran"
                        );
                        self.finish(now, rid, outcome, replica, out);
                    } else {
                        self.unparked_unrun(rid);
                        self.lease_path(now, rid, replica, out);
                    }
                }
            }
        }
    }

    /// ADR-52: whether any answer is held for a lease a fresh clock read
    /// found unusable (a renewal that lands releases them).
    pub(crate) fn has_stale_lease_parks(&self) -> bool {
        self.rd.parked.values().any(|p| p.stale_lease)
    }

    /// Tests only: take `rid`'s stale-lease park out as if it had never been
    /// made; its row's seq, outcome and class.
    #[cfg(test)]
    pub(crate) fn take_stale_park_for_tests(
        &mut self,
        rid: Rid,
    ) -> Option<(u64, MutateOutcome, constellation_meta::RowCommit)> {
        let id = *self.rd.parked.iter().find_map(|(id, p)| {
            (p.stale_lease && matches!(&p.what, ParkedWhat::Finish { rid: r, .. } if *r == rid))
                .then_some(id)
        })?;
        let p = self.rd.parked.remove(&id)?;
        match (p.what, p.durable) {
            (ParkedWhat::Finish { outcome, class, .. }, Some(seq)) => Some((seq, outcome, class)),
            _ => None,
        }
    }

    /// ADR-52: `finish` found `rid`'s singleton answer reaches the point it
    /// leaves on a lease a fresh clock read finds unusable: park it on its
    /// row `seq`. A rid already held stays held (one park). Deposed
    /// already: in doubt at once.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn park_stale_lease(
        &mut self,
        now: Now,
        rid: Rid,
        seq: u64,
        outcome: MutateOutcome,
        class: constellation_meta::RowCommit,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if self.rd.parked.values().any(|p| {
            p.stale_lease && matches!(&p.what, ParkedWhat::Finish { rid: r, .. } if *r == rid)
        }) {
            return;
        }
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = ClientPhase::Recalling;
        }
        let id = self.park(
            now,
            Default::default(),
            Some(seq),
            ParkedWhat::Finish {
                rid,
                outcome,
                class,
            },
        );
        if let Some(p) = self.rd.parked.get_mut(&id) {
            p.stale_lease = true;
        }
        if self.lease.lost {
            // The deposition ran before: nothing else would end this park.
            self.abort_park_busy(now, id, replica, out);
        }
    }

    /// ADR-52: [`Self::park_reply`] for a peer's singleton answer held for
    /// a lease a fresh clock read finds unusable; returns the park.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn park_stale_reply(
        &mut self,
        now: Now,
        seq: u64,
        to: NodeId,
        req: OpId,
        rid: Rid,
        outcome: MutateOutcome,
        base: Option<Seq>,
        position: Position,
        gen: u64,
        class: constellation_meta::RowCommit,
        out: &mut Vec<Action>,
    ) -> u64 {
        self.park_reply(
            now,
            Default::default(),
            Some(seq),
            to,
            req,
            rid,
            outcome,
            base,
            position,
            gen,
            class,
            out,
        );
        let id = self.rd.parked_rids[&rid];
        if let Some(p) = self.rd.parked.get_mut(&id) {
            p.stale_lease = true;
        }
        id
    }

    /// `finish` found this op's local execution needs recalls (or
    /// durability) first.
    pub(crate) fn park_finish(
        &mut self,
        now: Now,
        rid: Rid,
        wait: RecallWait,
        durable: Option<u64>,
        outcome: MutateOutcome,
        class: constellation_meta::RowCommit,
    ) {
        if let Some(c) = self.clients.get_mut(&rid) {
            c.phase = ClientPhase::Recalling;
        }
        self.park(
            now,
            wait,
            durable,
            ParkedWhat::Finish {
                rid,
                outcome,
                class,
            },
        );
    }

    // ------------------------------------------------------------ delegate

    /// The sequencer recalls a delegation: stop honouring it, then ack.
    pub(crate) fn on_delegation_recall(
        &mut self,
        from: NodeId,
        req: OpId,
        ino: Ino,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        replica.read_delegations().recall(Some(ino));
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::DelegationRecalled { req },
        });
    }

    /// Plan 46 M1.3 step 13 (C11): the root abandons stream `gen`. This
    /// node stops honouring the read delegations the stream's holder granted
    /// it, refuses any later one, then acks.
    pub(crate) fn on_deleg_read_void(
        &mut self,
        from: NodeId,
        req: OpId,
        gen: u64,
        scope: crate::event::VoidScope,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let epoch = super::DELEG_READ_EPOCH_BASE + gen;
        match scope {
            crate::event::VoidScope::Ended => replica.read_delegations().void_gen_epoch(epoch),
            crate::event::VoidScope::Restart => replica.read_delegations().void_restart(epoch),
        }
        out.push(Action::Send {
            to: from,
            msg: PeerMsg::DelegationRecalled { req },
        });
    }

    // ------------------------------------------------------------ reader

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_read_index_control(
        &mut self,
        now: Now,
        op: OpId,
        ino: Ino,
        dir: bool,
        name: Option<String>,
        ahead: ReadAhead,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Phase 2b (M8 under M11): the index of a delegated subtree is
        // its delegate's, the holder's included — the root's replica
        // trails the delegate's stream.
        let delegate = self
            .deleg_read_owner(now, ino, name.as_deref(), replica)
            .filter(|n| *n != self.cfg.node_id);
        // Keys under another node's non-stealable stream: a read of them that
        // no answer reaches ends `EIO`, never degraded, on every route. (Such
        // keys have a peer delegate, `deleg_read_route`, so the first branch
        // below is not taken for them; the refusal is kept there regardless.)
        let covered = self.peer_stream_covers(ino, name.as_deref(), replica);
        // Keys under a stream of this node's own that it may not answer from
        // its replica: a failed tail ends the read `EIO`, as in the ReadIndex
        // route.
        let own_stream = self.own_stream_refuses_stale(ino, name.as_deref(), replica);
        if delegate.is_none() && self.lease.usable(now, &self.cfg) && !self.lease.fenced() {
            // Plan 30 §M9: a holder of a tenure that may be taken over
            // before its lease expires reads its own replica only with
            // fresh S3 liveness; otherwise this read probes first (a tail
            // to head reveals a deposition), then reads.
            if self.strict_answer_allowed(now, out) {
                // (Covered keys have a peer delegate: not this branch.)
                debug_assert!(!covered, "a read of a peer's stream answered from here");
                self.read_answer(op, ReadAnswer::Holder, out);
            } else {
                self.read_tail_refusing(now, op, now.wait, covered, own_stream, replica, out);
            }
            return;
        }
        if !self.cfg.p2p {
            // No ReadIndex without P2P: the log in S3 is the index.
            self.read_tail_refusing(now, op, now.wait, covered, own_stream, replica, out);
            return;
        }
        // A read of keys under another node's non-stealable stream is owed
        // no longer than `read_span` (a configuration with a read budget
        // above it ends the read there).
        let budget = if covered {
            self.cfg.read_index_deadline_ms.min(self.dl_t().read_span)
        } else {
            self.cfg.read_index_deadline_ms
        };
        let deadline =
            self.set_timer_wait(now.wait.plus(budget), Timer::ReadIndexDeadline(op), out);
        self.rd.reads.insert(
            op,
            ReadReq {
                ino,
                dir,
                name,
                ahead,
                req: None,
                holder: 0,
                sent_at: now.honour,
                gen: 0,
                attempts: 0,
                redirected: false,
                own_stream,
                parked: false,
                began: now.wait,
                peer_stream: covered,
                deadline,
            },
        );
        self.read_route(now, op, replica, out);
    }

    fn read_route(&mut self, now: Now, op: OpId, replica: &dyn Replica, out: &mut Vec<Action>) {
        // Phase 2b (M8 under M11): a read under a delegated subtree asks
        // the delegate, not the holder; this node as that delegate reads
        // its own replica.
        let route = self
            .rd
            .reads
            .get(&op)
            .map(|r| self.deleg_read_route(now, r.ino, r.name.as_deref(), replica));
        match route {
            Some(ReadRoute::Own { .. }) => {
                if let Some(r) = self.rd.reads.remove(&op) {
                    self.cancel_timer(r.deadline, out);
                }
                self.stats.deleg_read_index_served += 1;
                self.read_answer(op, ReadAnswer::Holder, out);
                return;
            }
            // A reader that applied the root's abandon of the stream asks
            // the root, not the holder the ended stream's table entry names.
            Some(ReadRoute::Peer { node, gen })
                if self.cfg.holder_reads_unbounded
                    || !replica
                        .read_delegations()
                        .is_voided_epoch(super::DELEG_READ_EPOCH_BASE + gen) =>
            {
                self.send_read_index(now, op, node, replica, out);
                return;
            }
            // This node's own stream, past its read window: no replica
            // answers until a renewal is granted. The stream's own renewals
            // (every half ttl, resent after a timeout) are what the read
            // waits for; it looks again shortly (level-triggered, by the
            // retry timer): a granted renewal answers it from the replica,
            // the stream's end sends it to the root, and the read's own
            // deadline ends it `EIO`. A renewal asked for by the read itself
            // would move the stream's renewal timer and so the schedule of
            // every other op of the holder. Where this node holds the lease
            // the stream is the root's own and takes the root's ordinary
            // route.
            Some(ReadRoute::OwnUnfresh { .. }) if !self.lease.usable(now, &self.cfg) => {
                if let Some(r) = self.rd.reads.get_mut(&op) {
                    if !r.parked {
                        r.parked = true;
                        self.stats.deleg_own_reads_parked += 1;
                    }
                }
                self.read_retry(now, op, out);
                return;
            }
            Some(ReadRoute::Peer { .. } | ReadRoute::OwnUnfresh { .. } | ReadRoute::Root)
            | None => {}
        }
        match self.lease.cached_holder.filter(|h| *h != self.cfg.node_id) {
            Some(holder) => self.send_read_index(now, op, holder, replica, out),
            None => {
                self.issue_s3(S3Op::LeaseGet, S3For::ReadHolder(op), out);
            }
        }
    }

    fn send_read_index(
        &mut self,
        now: Now,
        op: OpId,
        holder: NodeId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let req = self.op_id();
        let timer_at = now.wait.plus(self.cfg.forward_timeout_ms);
        let Some(r) = self.rd.reads.get_mut(&op) else {
            return;
        };
        r.req = Some(req);
        r.holder = holder;
        r.sent_at = now.honour;
        r.gen = replica.read_delegations().recall_gen();
        let msg = PeerMsg::ReadIndex {
            req,
            ino: r.ino,
            dir: r.dir,
            name: r.name.clone(),
            ahead: r.ahead.clone(),
        };
        self.rd.by_req.insert(req, op);
        self.set_timer_wait(timer_at, Timer::ReadIndexTimeout(req), out);
        self.stats.read_index_sent += 1;
        out.push(Action::Send { to: holder, msg });
    }

    pub(crate) fn on_read_holder_learned(
        &mut self,
        now: Now,
        op: OpId,
        result: S3Result,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Only a read still waiting for this answer (its request not out):
        // a late one is not sent again.
        if !self.rd.reads.get(&op).is_some_and(|r| r.req.is_none()) {
            return;
        }
        let object = match result {
            S3Result::LeaseGet(Ok(Some((lease, _)))) => {
                self.lease.note_object(&lease);
                Some(lease)
            }
            S3Result::LeaseGet(Ok(None)) => None,
            _ => {
                self.read_retry(now, op, out);
                return;
            }
        };
        // The table may have delegated the keys while the lease was read:
        // their index is the delegate's then, not the lease holder's and
        // not the log in S3, which lacks the delegate's unshipped rows.
        if self
            .rd
            .reads
            .get(&op)
            .and_then(|r| self.deleg_read_owner(now, r.ino, r.name.as_deref(), replica))
            .is_some()
        {
            self.read_route(now, op, replica, out);
            return;
        }
        // Plan 43 C7b: live on this node's own observation (a cold reader
        // treats the holder as live: it sends a ReadIndex, and if the holder
        // is dead the retry finds the lease claimable one TTL later and
        // tails), never by the holder's wall expiry against this clock.
        let live =
            object.filter(|l| l.holder != 0 && !self.lease.claimable_observed(now, &self.cfg));
        match live {
            Some(lease) if lease.holder != self.cfg.node_id => {
                self.send_read_index(now, op, lease.holder, replica, out)
            }
            // Our own live lease while our view is closed (a gate, a
            // release): ask again shortly.
            Some(_) => self.read_retry(now, op, out),
            // Nobody holds it: every acknowledged write is in the log
            // (or was lost with an unshipped tenure, which nothing may be
            // owed). Tail to head and read.
            None => {
                let Some(r) = self.rd.reads.remove(&op) else {
                    return;
                };
                self.cancel_timer(r.deadline, out);
                // The renewal attempt (if this read was one) ended without a grant.
                replica.read_delegations().renewal_done(r.ino);
                self.read_tail_refusing(
                    now,
                    op,
                    r.began,
                    r.peer_stream,
                    r.own_stream,
                    replica,
                    out,
                );
            }
        }
    }

    pub(crate) fn on_read_index_reply(
        &mut self,
        now: Now,
        from: NodeId,
        req: OpId,
        outcome: ReadIndexOutcome,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(op) = self.rd.by_req.remove(&req) else {
            return;
        };
        if self.rd.reads.get(&op).is_none_or(|r| r.req != Some(req)) {
            return;
        }
        self.note_p2p_result(now, from, true);
        let Some(r) = self.rd.reads.get_mut(&op) else {
            return;
        };
        r.req = None;
        match outcome {
            ReadIndexOutcome::Ok {
                position,
                grant,
                ahead,
            } => {
                // Phase 2b: a delegate's answer (its position names its
                // stream) says nothing about the lease.
                if position.streams.is_empty() {
                    self.lease.name_holder(from, self.clk.honour);
                }
                let Some(r) = self.rd.reads.remove(&op) else {
                    return;
                };
                self.cancel_timer(r.deadline, out);
                // A read of keys under this node's own stream (live or ended
                // with its rows still here) the replica may not reach the
                // position of: no read delegation is installed (nor read-ahead
                // grant) that a later read would serve from the same replica.
                let stream = r.own_stream
                    || r.peer_stream
                    || self.own_stream_refuses_stale(r.ino, r.name.as_deref(), replica);
                // Q-STRICT-READ-EIO: every position's wait that times out
                // ends `EIO`.
                let eio_on_timeout = true;
                let (grant, ahead) = if stream { (None, None) } else { (grant, ahead) };
                let mut delegated = false;
                if let Some(g) = grant {
                    let margin = self.cfg.expiry_margin_ms as i64;
                    let ttl = g.ttl_ms as i64;
                    let held = HeldDelegation {
                        until: HonourMs(r.sent_at.0 + ttl - margin),
                        position,
                        epoch: g.epoch,
                        holder: from,
                        grant: g.id,
                        renew_at: HonourMs(r.sent_at.0 + ttl / 2),
                    };
                    if held.until > now.honour {
                        delegated = replica.read_delegations().install(r.ino, held, r.gen);
                    }
                }
                if !delegated {
                    replica.read_delegations().renewal_done(r.ino);
                }
                // The read-ahead: ordinary delegations on children, under
                // the same position, lifetime and recall-generation check
                // as the one above (a recall that overtook the answer
                // refuses the rest: the holder recalls what it granted).
                if let Some(a) = ahead {
                    let margin = self.cfg.expiry_margin_ms as i64;
                    let ttl = a.ttl_ms as i64;
                    let until = HonourMs(r.sent_at.0 + ttl - margin);
                    if until > now.honour {
                        for (child, id) in a.grants {
                            let held = HeldDelegation {
                                until,
                                position,
                                epoch: a.epoch,
                                holder: from,
                                grant: id,
                                renew_at: HonourMs(r.sent_at.0 + ttl / 2),
                            };
                            replica.read_delegations().install(child, held, r.gen);
                        }
                    }
                }
                self.stats.read_index_answered += 1;
                self.read_answer(
                    op,
                    ReadAnswer::Position {
                        position,
                        delegated,
                        eio_on_timeout,
                    },
                    out,
                );
            }
            ReadIndexOutcome::NotHolder { holder, gen } => {
                let redirect = holder != 0 && holder != from && holder != self.cfg.node_id;
                // Phase 2b: a redirect to a delegate is a route, not the
                // lease holder. One that carries a generation is the root
                // naming a delegation even when this node's table lags:
                // cached, it would route later ops to a designee unmarked
                // (I1).
                let names_delegate = holder != 0
                    && (gen != 0 || replica.delegation_table().iter().any(|e| e.node == holder));
                if redirect && !r.redirected {
                    r.redirected = true;
                    // Whoever answers after a redirect answers the plain read.
                    r.ahead = ReadAhead::None;
                    if !names_delegate {
                        self.lease.name_holder(holder, self.clk.honour);
                    }
                    self.send_read_index(now, op, holder, replica, out);
                } else {
                    // The root names this node the holder of a non-stealable
                    // stream this node cannot serve (stopped here, or its
                    // renewals refused during an abandon): the root answered,
                    // it is still the one to ask, and a node whose S3 is out
                    // could not find it again.
                    let named_me = holder == self.cfg.node_id
                        && !self.cfg.holder_reads_unbounded
                        && self.dl.mine.get(&gen).is_some_and(|d| d.non_stealable);
                    if !named_me {
                        self.lease.cached_holder = None;
                    }
                    self.read_retry(now, op, out);
                }
            }
            ReadIndexOutcome::Busy => self.read_retry(now, op, out),
        }
    }

    /// A read request failed at the transport, or its reply timed out.
    pub(crate) fn on_read_request_failed(
        &mut self,
        now: Now,
        req: OpId,
        to: NodeId,
        outage: bool,
        out: &mut Vec<Action>,
    ) -> bool {
        if let Some(id) = self.rd.recall_by_req.get(&req).copied() {
            // A recall that did not arrive: the grant's expiry answers it.
            tracing::debug!(
                node = self.cfg.node_id,
                delegate = to,
                grant = id,
                "a read-delegation recall failed at the transport; outwaiting the grant"
            );
            return true;
        }
        let Some(op) = self.rd.by_req.remove(&req) else {
            return false;
        };
        self.note_p2p_result(now, to, !outage);
        if let Some(r) = self.rd.reads.get_mut(&op) {
            if r.req == Some(req) {
                r.req = None;
                self.lease.cached_holder = None;
                self.read_retry(now, op, out);
            }
        }
        true
    }

    pub(crate) fn on_read_index_timeout(&mut self, now: Now, req: OpId, out: &mut Vec<Action>) {
        let Some(op) = self.rd.by_req.remove(&req) else {
            return;
        };
        if let Some(r) = self.rd.reads.get_mut(&op) {
            if r.req == Some(req) {
                r.req = None;
                self.read_retry(now, op, out);
            }
        }
    }

    fn read_retry(&mut self, now: Now, op: OpId, out: &mut Vec<Action>) {
        let poll = self.dl_t().lock_poll;
        let Some(r) = self.rd.reads.get_mut(&op) else {
            return;
        };
        r.attempts += 1;
        let delay = poll * u64::from(r.attempts.min(8));
        self.set_timer_wait(now.wait.plus(delay), Timer::ReadIndexRetry(op), out);
    }

    pub(crate) fn on_read_index_retry(
        &mut self,
        now: Now,
        op: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        let Some(r) = self.rd.reads.get(&op).filter(|r| r.req.is_none()) else {
            return;
        };
        // As at the first attempt: the index of a delegated subtree is its
        // delegate's, which the root's replica trails. A delegate that did
        // not answer is asked again until the deadline degrades the read;
        // the lease does not answer for its keys (the root read a delegate's
        // acknowledged, unshipped create as absent).
        let delegate = self
            .deleg_read_owner(now, r.ino, r.name.as_deref(), replica)
            .filter(|n| *n != self.cfg.node_id);
        if delegate.is_none() && self.lease.usable(now, &self.cfg) && !self.lease.fenced() {
            let Some(r) = self.rd.reads.remove(&op) else {
                return;
            };
            self.cancel_timer(r.deadline, out);
            if self.strict_answer_allowed(now, out) {
                self.read_answer(op, ReadAnswer::Holder, out);
            } else {
                // The renewal attempt (if this read was one) ended without a grant.
                replica.read_delegations().renewal_done(r.ino);
                self.read_tail_refusing(
                    now,
                    op,
                    r.began,
                    r.peer_stream,
                    r.own_stream,
                    replica,
                    out,
                );
            }
            return;
        }
        self.read_route(now, op, replica, out);
    }

    pub(crate) fn on_read_index_deadline(
        &mut self,
        now: Now,
        op: OpId,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        // Q-ABREAD-PEER-WAIT-EIO: a read of keys under another node's
        // non-stealable stream is not read from this replica at the budget:
        // the holder answers again once the root renews it (or the stream
        // ends and the root answers), which the retry timer asks for. It is
        // looked at again at each budget until the hold bound.
        let Some(r) = self.rd.reads.get(&op) else {
            // A read in a tail: its bound.
            self.tail_read_expired(op, out);
            return;
        };
        let covered = self.peer_stream_covers(r.ino, r.name.as_deref(), replica);
        if covered || r.peer_stream {
            let left = self.peer_wait_left(now, r.began);
            if let Some(r) = self.rd.reads.get_mut(&op) {
                r.peer_stream = true;
            }
            // Time left: wait on, for the holder or, once the stream ended
            // here, for the root. Out of time: `EIO` below.
            if left > 0 {
                let id = self.set_timer_wait(
                    now.wait.plus(left.min(self.cfg.read_index_deadline_ms)),
                    Timer::ReadIndexDeadline(op),
                    out,
                );
                if let Some(r) = self.rd.reads.get_mut(&op) {
                    r.deadline = id;
                }
                return;
            }
        }
        let Some(r) = self.rd.reads.remove(&op) else {
            return;
        };
        if let Some(req) = r.req {
            self.rd.by_req.remove(&req);
        }
        replica.read_delegations().renewal_done(r.ino);
        // No answer reached the read within the wait owed (its read window
        // ran out, its renewals are refused during an abandon, the sequencer
        // and S3 are out of reach): the read ends `EIO`, never degraded
        // (Q-STRICT-READ-EIO; ADR-90 for the keys under a non-stealable
        // stream). The replica it would read may be older than what the root
        // has completed, or hold rows the log voided.
        self.stats.read_index_unserved += 1;
        if r.own_stream
            || r.peer_stream
            || self.own_stream_refuses_stale(r.ino, r.name.as_deref(), replica)
        {
            tracing::warn!(
                node = self.cfg.node_id,
                ino = r.ino,
                "strict read under a non-stealable stream: no renewal or root answer came within \
                 the wait owed; refused (EIO), not read from the replica"
            );
        } else {
            tracing::debug!(
                node = self.cfg.node_id,
                ino = r.ino,
                "strict read: no sequencer answer within the budget; refused (EIO)"
            );
        }
        self.read_answer(op, ReadAnswer::Unserved, out);
    }

    /// Answer strict read `op` with a tail to head: joins a queued tail
    /// that has not started yet (it will read everything the read is
    /// owed), else queues one. One S3 tail answers every strict read
    /// that arrived while the previous one ran.
    fn read_tail(&mut self, now: Now, op: OpId, replica: &dyn Replica, out: &mut Vec<Action>) {
        self.stats.read_index_tailed += 1;
        if let Some(leader) = self.rd.read_tail_open {
            self.rd.read_tails.entry(leader).or_default().push(op);
            return;
        }
        self.rd.read_tail_open = Some(op);
        self.rd.read_tails.insert(op, Vec::new());
        self.enqueue_job(
            now,
            super::jobs::JobReq::TailToHead { control: op },
            replica,
            out,
        );
    }

    /// Answer strict read `op`, which must end `EIO`, never degraded, if the
    /// tail fails, with a tail to head. `peer`: the read is latched at another
    /// node's non-stealable stream, so the tail is bounded by what is left of
    /// `read_span` since `began` (the read's deadline stays armed; the bound
    /// spent, the read ends `EIO` at once). `own`: the read's keys are under a
    /// stream of this node's.
    #[allow(clippy::too_many_arguments)]
    fn read_tail_refusing(
        &mut self,
        now: Now,
        op: OpId,
        began: WaitMs,
        peer: bool,
        own: bool,
        replica: &dyn Replica,
        out: &mut Vec<Action>,
    ) {
        if peer {
            let left = self.peer_wait_left(now, began);
            if left == 0 {
                self.stats.read_index_unserved += 1;
                tracing::warn!(
                    node = self.cfg.node_id,
                    "strict read under a non-stealable stream: the wait owed is spent before its tail \
                     to head; refused (EIO), not read from the replica"
                );
                self.read_answer(op, ReadAnswer::Unserved, out);
                return;
            }
            let timer = self.set_timer_wait(now.wait.plus(left), Timer::ReadIndexDeadline(op), out);
            self.rd.tail_refuse.insert(op, Some(timer));
        } else if own {
            self.rd.tail_refuse.insert(op, None);
        }
        self.read_tail(now, op, replica, out);
    }

    /// The bound of a latched read that waits in a tail passed: it ends `EIO`
    /// and leaves the tail (a leader's tail still runs for its followers and
    /// does not answer it again).
    fn tail_read_expired(&mut self, op: OpId, out: &mut Vec<Action>) {
        if !matches!(self.rd.tail_refuse.get(&op), Some(Some(_))) {
            return;
        }
        self.rd.tail_refuse.remove(&op);
        if self.rd.read_tails.contains_key(&op) {
            self.rd.tail_expired.insert(op);
        } else {
            for followers in self.rd.read_tails.values_mut() {
                followers.retain(|f| *f != op);
            }
        }
        self.stats.read_index_unserved += 1;
        tracing::warn!(
            node = self.cfg.node_id,
            "strict read under a non-stealable stream: no answer within the wait owed, \
             the tail to head included; refused (EIO), not read from the replica"
        );
        self.read_answer(op, ReadAnswer::Unserved, out);
    }

    /// Every exit of a tail job: the leader was answered by `read_tail_done`
    /// alone, once at most (an expired leader not at all), and nothing of it
    /// is left.
    pub(crate) fn debug_assert_tail_done(&self, control: OpId, out: &[Action]) {
        debug_assert!(
            out.iter()
                .filter(|a| matches!(a, Action::ControlDone { op, .. } if *op == control))
                .count()
                <= 1,
            "a tail's leader was answered twice"
        );
        debug_assert!(
            !self.rd.tail_expired.contains(&control)
                && !self.rd.tail_refuse.contains_key(&control)
                && !self.rd.read_tails.contains_key(&control),
            "a tail's leader left state behind"
        );
    }

    /// The tail job `control` ended (every exit of it comes here, and none
    /// answers the leader itself): answer its leader and the reads that
    /// joined it.
    pub(crate) fn read_tail_done(
        &mut self,
        control: OpId,
        result: &Result<ControlOk, String>,
        out: &mut Vec<Action>,
    ) {
        if self.rd.read_tail_open == Some(control) {
            self.rd.read_tail_open = None;
        }
        if !self.rd.tail_expired.remove(&control) {
            let leader = self.tail_result(control, result.clone(), out);
            out.push(Action::ControlDone {
                op: control,
                result: leader,
            });
        }
        for op in self.rd.read_tails.remove(&control).unwrap_or_default() {
            let result = self.tail_result(op, result.clone(), out);
            out.push(Action::ControlDone { op, result });
        }
    }

    /// The answer of tail job `op` (or of the read that joined it): a failed
    /// tail ends a read that must not be degraded `EIO`, not as the failed
    /// control the engine reads as degraded. Its bound's timer is cancelled.
    pub(crate) fn tail_result(
        &mut self,
        op: OpId,
        result: Result<ControlOk, String>,
        out: &mut Vec<Action>,
    ) -> Result<ControlOk, String> {
        let Some(timer) = self.rd.tail_refuse.remove(&op) else {
            return result;
        };
        if let Some(timer) = timer {
            self.cancel_timer(timer, out);
        }
        if result.is_err() {
            self.stats.read_index_unserved += 1;
            return Ok(ControlOk::ReadIndex(ReadAnswer::Unserved));
        }
        result
    }

    fn read_answer(&mut self, op: OpId, answer: ReadAnswer, out: &mut Vec<Action>) {
        out.push(Action::ControlDone {
            op,
            result: Ok(ControlOk::ReadIndex(answer)),
        });
    }
}
