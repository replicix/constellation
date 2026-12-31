//! Everything that can happen *to* the core: the input side of
//! `Core::handle(now, event, replica) -> Vec<Action>`.
//!
//! An event is a fact the IO driver observed — a FUSE thread submitted an
//! op, a peer's message arrived, an S3 request completed, a timer fired —
//! never a request for the core to wait on something. Results correlate
//! with the action that asked for them through the [`OpId`] the core
//! minted (see [`crate::ids`]); the core keeps, per outstanding id, what
//! it was for, so a result that arrives after the core moved on (a round
//! it abandoned, a forward already answered another way) is recognised as
//! stale and dropped instead of being misread as the answer to something
//! else.

use crate::ids::{Epoch, HonourMs, NodeId, OpId, Seq, TimerId, WaitMs};
use constellation_fs_core::Ino;
use constellation_meta::locks::LockTag;
use constellation_meta::{BackupTx, DelegateTx, MutateOp, MutateOutcome, OwnChunks, Position, Rid};
use constellation_store_s3::heartbeat::Promise;
use constellation_store_s3::inbox::InboxBatch;
use replicix_objcas::{Lease, LeaseTag};

/// ADR-92: what a lock release's kernel launder reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KernelState {
    /// Delivered, or nothing could be dirty in the kernel.
    Clean,
    /// Not delivered: the data was still published under the grant, and the
    /// inode ends quarantined if no later attempt delivers.
    Unlaundered,
}

/// One input to the core.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "`Peer` carries a forward by value, as every step of the core takes it; ADR-88's \
              `DoubtFence` put it a few bytes over the lint's gap to the next variant, and boxing \
              would add an allocation per message"
)]
pub enum Event {
    /// A local client (a FUSE thread, or a system op such as retention
    /// pruning) submitted a mutation. `rid` is allocated by the caller
    /// once and kept across every retry (plan 30 §M2), which is what
    /// makes the reply (`Action::Reply`) addressable without a channel.
    Submit {
        rid: Rid,
        op: MutateOp,
        policy: Policy,
        /// Plan 30 §M14 phase 2: the fencing token — the cluster-lock
        /// grants the op's issuer held (empty: none). Carried on every
        /// forward, inbox batch and replay of the op; every executor
        /// refuses it once a named grant is no longer live.
        tag: LockTag,
    },
    /// `Submit` of a rid this node executed but never acknowledged: the
    /// FUSE fast path's acknowledgement wait ended with the lease lost
    /// (`DurableWait::Lost`) or ran out (`TimedOut`), and the write comes
    /// back through the core under its rid. The core marks the rid in
    /// doubt and submits it in one step, so the op can never run as one
    /// never sent: it reads `completed` before it executes, and a copy of
    /// the rid already live here (the deposition's queue entry) is the
    /// same op, not a second one.
    SubmitInDoubt {
        rid: Rid,
        op: MutateOp,
        policy: Policy,
        tag: LockTag,
    },
    /// A peer's message was delivered.
    Peer { from: NodeId, msg: PeerMsg },
    /// A peer request the core sent (`Action::Send` of a `PeerMsg`
    /// carrying a `req`) failed at the transport: no dial, connection
    /// lost, or the driver's own request timeout. The core treats it as
    /// it treats its own forward timeout: the request is in doubt, not
    /// refused. `outage` is M13's reachability evidence: the failure was
    /// a dial or transport error with no open connection to the peer
    /// left, not a slow reply on a live one.
    PeerFailed { req: OpId, to: NodeId, outage: bool },
    /// The driver did not send the forward `req`: what it has to say with it
    /// could not be read. No answer and no evidence about the peer: the op
    /// backs off and is sent again.
    ForwardUnsent { req: OpId },
    /// An S3 request completed (`Action::S3`).
    S3 { op: OpId, result: S3Result },
    /// A timer the core set fired.
    Timer { id: TimerId },
    /// `Action::UploadDirtyChunks` finished.
    UploadsDone { op: OpId, result: UploadResult },
    /// `Action::Publish` / `Action::FollowHead` finished (a commit
    /// landed, or it was deferred or failed). The core only clears its
    /// "publishing" flag on it.
    PublishDone { op: OpId, ok: bool },
    /// `Action::ConflictCopy` finished: the copy exists (`ok`), or could
    /// not be made yet (no holder took the steps).
    ConflictCopyDone { queue_seq: u64, ok: bool },
    /// `Action::RebuildReplica` finished (a deposition recovery with
    /// journal rows its strand left).
    RebuildDone { op: OpId, ok: bool },
    /// Plan 30 §M14: `Action::LockFlush` finished (`ok`: the file's dirty
    /// data and its manifest are acknowledged).
    LockFlushed {
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
        ok: bool,
        /// ADR-92: whether the kernel's pages of the file were laundered
        /// (written back under the grant and dropped) before the flush.
        kernel: KernelState,
    },
    /// Plan 30 §M14: `Action::PersistLockHorizon { until }` finished:
    /// `durable` is the horizon now on disk (at least `until`), `None`
    /// if the write failed; both are on this node's wait clock (plan 43
    /// C7a: internal, never serialised).
    LockHorizonPersisted {
        until: WaitMs,
        durable: Option<WaitMs>,
    },
    /// `Action::PersistReleaseRecord { record }` finished: `ok` the key
    /// is durable (written and synced); `false` it may or may not be.
    ReleaseRecordPersisted {
        record: Option<(Epoch, i64)>,
        ok: bool,
    },
    /// `Action::PersistGrantHorizon { kind, until }` finished: `durable`
    /// is the horizon now on disk, `None` if the write failed.
    GrantHorizonPersisted {
        kind: constellation_meta::readdeleg::GrantHorizon,
        until: WaitMs,
        durable: Option<WaitMs>,
    },
    /// `Action::SyncDelegStream { gen, through }` finished: `ok` the sync
    /// succeeded (the rows through `through` are on the disk).
    DelegStreamSynced { gen: u64, through: u64, ok: bool },
    /// `Action::NoteStreamAcked { epoch }` finished: `ok` it is on disk.
    StreamAckNoted { epoch: Epoch, ok: bool },
    /// One registry read for the node's roster object (ADR-50): M13's
    /// inbox polls it, M9 picks backups from it. `seq`: the driver's number
    /// for the read, taken in the order the reads were issued; a read not
    /// newer than the installed one is ignored. `issued`: this node's wait
    /// clock when the read was issued (taken before it, never after): a node
    /// that sent a request is dropped on a read only if it asked before that
    /// (`Roster::heard`), for an older read may predate the node's
    /// registration. `lapses`: how many `OwnLag` events the driver had
    /// handed this core before the read (taken before it, never after).
    /// `complete`: the scan read every node record. If not, `write_eligible`
    /// lists what was read: the core learns of those nodes, loses none, and
    /// treats the peer set as unknown (a peer could exist) until the next
    /// complete read. `replaced`: the live nodes whose P2P key a newer one has.
    Roster {
        seq: u64,
        write_eligible: Vec<NodeId>,
        read_only: Vec<NodeId>,
        replaced: Vec<NodeId>,
        complete: bool,
        lapses: u64,
        issued: WaitMs,
    },
    /// Plan 30 §M10: the filesystem's `epoch_slack` as `meta.json` now
    /// says (the driver re-reads it with the roster).
    Slack { epoch_slack: u32 },
    /// The P2P directory's view of the peers (M13's reachability rule,
    /// the holder's inbox poll set, M9's backup liveness). Sent whole,
    /// whenever the driver refreshes it. `lapses`: how many `OwnLag`
    /// events the driver had handed to this core when it took the snapshot
    /// (read before it, never after): the core is lone on it only if no
    /// lapse of its own was handed since (`Core::backup_could_be_had`).
    /// `registry_complete`: the directory behind the
    /// snapshot was filled by a registry scan that read every record
    /// (live nodes of both kinds, read-only members included) after this
    /// process started, and the flag was read before the snapshot. Only
    /// then do the links name everyone who may hold a read delegation
    /// (`Core::void_audience`).
    Peers {
        registry_complete: bool,
        links: Vec<PeerLink>,
        lapses: u64,
    },
    /// EC2 campaign 8 A-1: this node's own S3 path, as the driver sees it
    /// (sent with every `Peers` refresh). `stalled`: no S3 request of this
    /// node has completed for the driver's stall window
    /// (`CONSTELLATION_S3_STALL_MS`, default 6 s — longer than the 5 s
    /// registry poll, so a working path always shows a completion inside
    /// it). `peers_reach_s3`, asked of the live peers (`PingS3`) while
    /// stalled: `Some(true)` some peer reaches S3 (the outage is this
    /// node's own), `Some(false)` peers answered and none does (a bucket
    /// outage), `None` nobody answered (or not stalled).
    OwnS3 {
        stalled: bool,
        peers_reach_s3: Option<bool>,
    },
    /// A `PeerMsg::LockReleased` did not reach `to`, or its receipt did not
    /// come back.
    LockReleaseLost {
        to: NodeId,
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
    },
    /// M7: the driver dropped a subscriber of this holder's log stream
    /// (its bounded send buffer overflowed, or its connection went away):
    /// stop streaming to it. The subscriber falls back to S3 and
    /// resubscribes on its own.
    SubscriberGone { node: NodeId, req: OpId },
    /// The lease holder `from`'s off-core liveness heartbeat (the driver
    /// sends it while its core is responsive; `Payload::HolderAlive`),
    /// heard at `at` — its arrival on this node's wait clock, which may be
    /// well before this node's core gets to it. `listed: false`: the
    /// holder dropped this node's `candidacy`
    /// (`PeerMsg::BackupAppend::candidacy`) from its backups.
    /// `seq`, `sent`, `holder_expires` and `guard` are the beat's number,
    /// the holder's **wait** clock when it sent it, the end of the lease
    /// it beats for on that clock and what it waits out that its lease
    /// does not cap, on it too; `clock` is the id of that clock
    /// (`constellation_net::Beat`; plan 43 C7-H1: values of one holder
    /// clock, opaque on this node, never compared with its own readings:
    /// `Core::beat_cap` keeps them per clock id). The seal watch places the
    /// lease's end on this node's clock from them too (`Core::known_end`;
    /// plan 43 C7b, row 24: no wall expiry crosses nodes). `seq` 0: not a
    /// numbered beat (the driver handing the latest arrival over,
    /// `Driver::hand_heard`): `clock`, `sent` and `holder_expires` are then
    /// those of the latest beat or append it stands for (0: none).
    HolderAlive {
        from: NodeId,
        epoch: Epoch,
        candidacy: u64,
        listed: bool,
        at: WaitMs,
        seq: u64,
        clock: u64,
        sent: i64,
        holder_expires: i64,
        /// Plan 43 C7-F F-a: the latest instant on the holder's wait
        /// clock at which grants it waits out but its lease does not cap
        /// may still be honoured (its takeover floor, its lock and read
        /// quarantines, its subtree graces); 0: none, or an unnumbered
        /// arrival; `i64::MAX`: unknown (its takeover gate is pending),
        /// which disables the cap (`Core::beat_cap`).
        guard: i64,
    },
    /// This node's own runtime was held up from `from` until `until` (its
    /// lag probe woke at least an eighth of `backup_takeover_ms` late; a
    /// lapse still in progress is handed again as it grows, with the same
    /// `from`): what it stamped as an arrival meanwhile it stamped late,
    /// and what it has not stamped yet may already be here. A silence
    /// watch (the seal watch, `ack=s3`'s) counts silence only from the
    /// end of the latest lapse (`Core::attentive_since`).
    OwnLag { from: WaitMs, until: WaitMs },
    /// The off-core delegation renewal lane (`crate::deleg_lane`) sent a
    /// renewal of `gen` (stream round `round`) to root `to` as request `req`
    /// at `sent` (this node's honour clock, read before the send), because the
    /// core was stuck in a step. Sent on the urgent lane ahead of the
    /// answer, so the answer is known when it arrives
    /// ([`Core::on_deleg_renew_sent_off_core`]).
    DelegRenewSentOffCore {
        gen: u64,
        round: u64,
        to: NodeId,
        req: OpId,
        sent: HonourMs,
    },
    /// The root's P2P service answered delegate `from`'s renewal of `gen`
    /// off the core (plan 41 R2, `crate::deleg_lane::answer_root`): the
    /// shared window table is extended already, by a grant of `ttl_ms`. The
    /// core does the bookkeeping the answer skipped ([`Core::on_deleg_renew_answered_off_core`]):
    /// the statistics, the lease's activity stamp, the expiry timer, the
    /// lease renewal a short grant calls for. Sent on the urgent lane,
    /// after the request it answers (which the core still handles, and
    /// answers in full).
    DelegRenewAnsweredOffCore { gen: u64, from: NodeId, ttl_ms: u64 },
    /// Plan 41 D3: an off-core lane read the lease object for the tenure of
    /// `epoch` while this core was stuck, the request sent at `sent` (this
    /// node's honour clock, read before the send), and read `read`
    /// ([`crate::root_probe`]). The core treats it as a `LeaseGet` of its own
    /// ([`Core::on_root_probed`]): a tenure seen live is proven live as of
    /// `sent`, one seen taken over is deposed here. Urgent lane.
    RootProbed {
        epoch: Epoch,
        sent: HonourMs,
        read: crate::root_probe::LeaseRead,
    },
    /// Plan 41 L2, the lock lane extended `renewed` of this node's own
    /// grants at its own table while the core was busy
    /// ([`Core::on_lane_own`]): statistics, the mirror, the lease renewal a
    /// short window calls for. Urgent lane.
    LaneOwn { renewed: u32 },
    /// Plan 41 L4: the owner `from` answered the lane's `LockRenew` sent at
    /// `sent` (this node's honour clock): the lane applied every `Ok`
    /// already; the core applies every result as it applies its own
    /// renewal's (`Lost`, `NotOwner`, the release of a recalled grant)
    /// ([`Core::on_lane_renewed`]). Urgent lane.
    LaneRenewed {
        from: NodeId,
        sent: HonourMs,
        results: Vec<(
            constellation_fs_core::Ino,
            constellation_meta::locks::GrantId,
            LockRenewResult,
        )>,
    },
    /// The lane's `LockRenew` to `to` was not answered in time (or failed
    /// at the transport): the core learns the lock owner again, as after
    /// its own renewal's timeout ([`Core::on_lane_unanswered`]). Urgent
    /// lane.
    LaneUnanswered { to: NodeId },
    /// The off-core heartbeat thread did not run from `from` to `until`
    /// (this node's wait clock): the whole process was frozen, and nothing in it
    /// could renew a delegation (`Core::on_own_freeze`). The core uses it
    /// only to say, when it gives a grant up, whether the freeze alone
    /// explains the loss (`Stats::deleg_lapses_frozen`).
    OwnFreeze { from: WaitMs, until: WaitMs },
    /// The holder's side of the same heartbeat: backup `from` answered
    /// one sent at `at` (its process and link are up, whatever its core
    /// is doing). A backup known alive is given `backup_slow_max_ms`, not
    /// `backup_ack_timeout_ms`, to make acknowledgement progress.
    BackupAlive { from: NodeId, at: WaitMs },
    /// Local writes the driver's fast path executed without the core
    /// (the FUSE lease view's `admit`): the wait-clock time of the last one, for the
    /// idle-release clock, and their rid seqs, for the ack tracker
    /// (`acked_through`).
    Activity {
        last_write: WaitMs,
        acked_seqs: Vec<u64>,
    },
    /// A control-plane request from the daemon (unmount, `fsync`,
    /// snapshot publish, GC's tail-to-head, a placement claim offer, the
    /// continuation-epoch machinery).
    Control { op: OpId, req: Control },
}

/// What a submitted op may do to get executed (`Event::Submit`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Policy {
    /// A FUSE thread's mutation: forward with retries and a redirect,
    /// M13's inbox when there is no P2P path, then the lease path until
    /// the deadline.
    Client,
    /// A system op (retention pruning, conflict-copy steps): one forward
    /// to the known holder, then at most one lease acquisition — never a
    /// wait for a live holder to let go — and no idle-clock touch.
    System,
    /// A best-effort batch (read-time atime): one forward to the cached
    /// holder if one is known, nothing else.
    BestEffort,
}

/// How an upload pass ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadResult {
    /// Everything shippable is in S3; `held` is M4's count of journal
    /// transactions the pass had to hold back behind an unrecoverable
    /// chunk (0 when nothing is held).
    Done { held: u64 },
    /// A real upload failure (S3 unreachable): the round fails and
    /// nothing ships.
    Failed(String),
    /// The driver decided this round must not run (a continuation epoch
    /// is frozen, a test-only fault point): finish it quietly.
    Skip,
}

/// One peer as the driver's directory knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerLink {
    pub node: NodeId,
    /// The last RPC to it succeeded, or gossip has it as a neighbor.
    pub connected: bool,
    /// When it was last heard from (any successful exchange), on this
    /// node's wait clock.
    pub last_seen: Option<WaitMs>,
    /// Plan 30 §M9: the measured round trip to it, when known. Backup
    /// candidates are chosen by this against the RTT budget, never by
    /// assuming a LAN.
    pub rtt_ms: Option<u64>,
    /// Plan 30 §M9: since when the link has been up without a break
    /// (the plan prefers the peer connected the longest).
    pub since: Option<WaitMs>,
}

/// Plan 46 M1.3 step 17: who asked for a `Control::StickyRelease` (the reason
/// status shows when the release row is journaled).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StickyReleaseWhy {
    /// The operator's `sticky.release` (and the network dispatcher's).
    Command,
    /// The node unmounts: it releases placed grants too, and from here on takes
    /// no grant and no copy of another node's rows, so that what it holds of
    /// them ends.
    Unmount,
    /// The node suspends.
    Suspend,
}

/// Why the root asks a delegate to release subtrees (plan 46 M1.3 step 8,
/// ADR-56).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseWhy {
    /// A recall: the root takes the subtrees back.
    Recall,
    /// A handover: the root asks the holder of a sticky grant to let go of
    /// a subtree for the node that dominates it. The holder decides when;
    /// nothing is taken back.
    Handover,
}

impl ReleaseWhy {
    /// The wire byte of this reason.
    pub fn to_wire(self) -> u8 {
        match self {
            ReleaseWhy::Recall => 0,
            ReleaseWhy::Handover => 1,
        }
    }

    /// The reason a wire byte names; `None` for a byte no version sends.
    pub fn from_wire(b: u8) -> Option<Self> {
        match b {
            0 => Some(ReleaseWhy::Recall),
            1 => Some(ReleaseWhy::Handover),
            _ => None,
        }
    }
}

/// What `constellation repair abandon` gives up (plan 46 M1.3 step 13).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbandonTarget {
    /// A lease claim's wait for `epoch`'s backup group (`--epoch`).
    Epoch(Epoch),
    /// Generation `gen`, on its root (`--gen`).
    Gen(u64),
    /// Every live stream of `node`, or only `gen` (checked to be node's).
    Node { node: NodeId, gen: Option<u64> },
}

/// Control-plane requests (`SyncRequest`'s non-mutation arms).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Control {
    /// Run a round soon (`SyncRequest::Nudge`).
    Nudge,
    /// Plan 30 §M9: the FUSE fast path journaled a row under a
    /// durability gate; the holder's backups get their append now (the
    /// event itself is a no-op: every event ends in
    /// `backup_after_event`).
    Journaled,
    /// `--fsync-mode s3` barrier: ship this node's journal, then answer.
    /// `forwarded` (ADR-87): the caller wants the writes this node was
    /// answered for by another sequencer in the log it applied as well
    /// (`--fsync-mode s3` and every `Durable` fsync); snapshot drains and the
    /// control service's namespace barrier do not.
    Barrier { ino: Option<Ino>, forwarded: bool },
    /// ADR-87: the caller of barrier `op` stopped waiting (its `fsync` was
    /// interrupted or timed out): drop it, answer nothing.
    BarrierCancel { op: OpId },
    /// Ship everything and publish a commit now (snapshots).
    PublishNow,
    /// Tail to head without touching the lease (in-daemon GC).
    TailToHead,
    /// Take the lease if it is free (a snapshot barrier, a blocked FUSE
    /// gate): answered with `ControlOk::Lease`.
    Acquire,
    /// Placement offered this node the lease (`SyncRequest::ClaimOffer`).
    ClaimOffer { epoch: Epoch },
    /// Run the deposition recovery now, if this node was deposed, and
    /// report what it did (`reintegrate`).
    Reintegrate,
    /// `constellation repair abandon` (plan 46 M1.3 step 13, Q5): see
    /// [`AbandonTarget`]. Answered `Text` once done (a stream's abandon may
    /// wait for the read delegations its holder granted); refused with the
    /// reason otherwise. A generation's (or a node's) is refused, unless
    /// `force`, while this root has heard from its delegate or a strict member
    /// of its group within `delegation_ttl_ms`: such a node may not be gone.
    Abandon { target: AbandonTarget, force: bool },
    /// `constellation repair drop-held <ino> [--remote]` (plan 46 M0.2
    /// review): the drop runs in the core, which knows which answers of
    /// the dropped rows are still parked: such a row of another node
    /// becomes a placeholder, and its parked answer is aborted
    /// (`Busy`) in the same step — the requester's retry reaches the
    /// placeholder's place at once. Answered with `ControlOk::DroppedHeld`.
    ///
    /// `sessions`: what the engine's open write sessions of the inode
    /// name — the lost chunks they sealed keep their pending rows (the
    /// drop's "A lost chunk an op still names keeps its row").
    DropHeld {
        ino: Ino,
        remote: bool,
        /// The time the conflict copies carry in their names, in seconds.
        at_unix: i64,
        /// What was looked at before. If the drop would lose anything else,
        /// it is refused.
        seen: constellation_meta::DropPreview,
        sessions: constellation_meta::LiveSessions,
    },
    /// Flush the journal, publish if the holder, release the lease, and
    /// answer — without stopping (`leave`).
    Flush,
    /// Final flush + release on unmount (`Shipper::shutdown_all`); the
    /// core stops afterwards.
    Shutdown,
    /// Plan 30 §M8: a `cto=strict` open or lookup on this node needs a
    /// ReadIndex (answered with `ControlOk::ReadIndex`).
    ReadIndex {
        ino: Ino,
        dir: bool,
        name: Option<String>,
        /// Read-ahead wanted with the answer.
        ahead: ReadAhead,
    },
    /// Plan 30 §M8: a FUSE write this node executed as the sequencer
    /// touched `inos`, which carry read delegations: recall them (or
    /// wait them out), then answer `Done` — the write returns only then.
    Recall { inos: Vec<Ino> },
    /// Plan 30 §M14: a local lock on `ino` needs a cross-node grant in
    /// `mode` (answered with `ControlOk::Lock`; a blocking request waits
    /// at the owner, a non-blocking one is answered `WouldBlock`).
    Lock {
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        blocking: bool,
        /// How long the application has been waiting for this lock (a
        /// duration: the engine's rounds of one lock call, the clocks of
        /// nodes never compared). The owner queues the request from there,
        /// so a client that lost a round keeps its place.
        waited_ms: u64,
    },
    /// Plan 30 §M14: the last local lock under a recalled grant on `ino`
    /// left; the grant is released (`Done` at once).
    LockIdle { ino: Ino },
    /// Plan 30 §M14 phase 2: the last tagged mutation in flight under
    /// `ino`'s recalled grant was answered; a release waiting for it
    /// goes on now (`Done` at once).
    LockReleaseWake { ino: Ino },
    /// Plan 30 §M14: `getlk` — is a conflicting grant held elsewhere?
    LockTest {
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
    },
    /// Continuation epochs (DESIGN.md §5.3): the driver's epoch machine
    /// changed state. `open`: a promise or active epoch blocks S3
    /// takeover; `active`: writes are local (no S3 CAS); `frozen`: a
    /// member is missing, writes refused; `flushing`: the epoch closed
    /// and its journal must reach S3 before the lease is let go; `base`:
    /// the log position the epoch started from.
    Epoch {
        /// The open epoch's id: `Action::EpochClose` names it (ADR-99).
        epoch_id: Option<String>,
        open: bool,
        active: bool,
        frozen: bool,
        flushing: bool,
        base: Seq,
        /// Plan 30 §M10's claim rule (enforced since M9): the epoch's
        /// members, for whether a lease may be carried into it.
        members: Vec<NodeId>,
        /// Plan 30 §M10's claim resolution: the lease the epoch carries —
        /// the members' claim at the highest lease epoch, provided no
        /// member knows a later one and its policy may be carried — or
        /// none. Kept after the epoch closes (the flush re-claim of
        /// exactly this lease object needs no promise check).
        carrier: Option<Carrier>,
        /// Any member's lease claim below this epoch is stale: that
        /// member was taken over (it has not heard yet) and is deposed at
        /// activation.
        stale_below: Epoch,
    },
    /// Plan 30 §M10: this node's registry record is retired (admin
    /// `leave --node-id`): it never acquires, promises or acknowledges
    /// again.
    Retire,
    /// Plan 30 §M11: delegate `dir` to `node` (this node must hold the
    /// root lease; answered `Text`). `sticky` (plan 46 M1.3 step 4): the
    /// grant is one the TTL and the placement never take back.
    Delegate {
        dir: Ino,
        node: NodeId,
        sticky: bool,
    },
    /// Plan 30 §M11: recall the delegation on `dir` (drained, or outwaited
    /// by its grant's expiry; answered `Text` once the generation ended).
    /// A non-stealable grant (sticky or designated) has no expiry to
    /// outwait: with its holder unreachable the control waits until the
    /// holder returns, or the operator's abandon (plan 46 step 13) ends the
    /// stream; the CLI says so.
    Undelegate { dir: Ino },
    /// Plan 46 M1.2 step 11 ("Leave ends grants first"): this node is
    /// leaving the roster; release every stream it holds and answer (`Text`)
    /// once the log has ended them.
    ReleaseGrants,
    /// Plan 46 M1.3 step 5, the holder's release: this node releases the
    /// sticky subtrees `dirs` (empty: every sticky grant it holds). It
    /// drains its in-flight ops there, waits until the root has appended
    /// through the last row of the stream, then journals `SubtreeReleased`
    /// (some of the stream's subtrees) or `StreamReleased` (all of them);
    /// its read delegations there are recalled first, else waited out. A
    /// partial release never ends the stream. With `wait` the control is
    /// answered (`Text`) once the root has appended the release row (and
    /// so ended the stream, or shrunk it), else at once. A named directory
    /// that is no sticky grant of this node is an error.
    StickyRelease {
        dirs: Vec<Ino>,
        wait: bool,
        /// Plan 46 M1.3 step 17: who asked (status shows the reason).
        why: StickyReleaseWhy,
    },
    /// The engine's leave failed after `ReleaseGrants` was answered (the
    /// flush, or the registry's retirement): the node is not leaving any
    /// more, takes grants again, and tells its root so. Answered `Done`.
    LeaveFailed,
    /// The engine gives this node's own leave up (`why`) while
    /// `ReleaseGrants` is still waiting: that is answered with an error and
    /// the leave taken back, as at its deadline. Without effect once
    /// `ReleaseGrants` was answered: the retirement may be out. Answered
    /// `Done`.
    LeaveGiveUp { why: String },
    /// Whether `node` is gone, asked before an operator retires it from here
    /// without `--force`: what only it has goes with it, and it alone can
    /// say what that is (its own leave does). Answered `Text` when this node
    /// has not heard from it for `Deadlines::abandon_heard_window`, else an
    /// error that says why not; that this node cannot tell is one, too.
    NodeGone { node: NodeId },
    /// Plan 46 M1.2 step 11: `node` is being retired by an operator; the
    /// root recalls and ends every stream of it, by its release if it
    /// answers, else at the expiry, and answers (`Text`) once the log has
    /// ended them. A node that is not the root answers whether `node`
    /// holds any.
    EndGrantsOf { node: NodeId },
    /// Plan 30 §M11 phase 2b: the live write designations `(dir,
    /// designee)`; the root delegates the new ones (designated) and
    /// recalls the released ones. `damaged`: the names (`path_hash`) of the
    /// objects that can't be told to be released; the delegation of a
    /// directory whose path has such a name stays. Answered `Done` at once.
    SyncDesignations {
        entries: Vec<(Ino, NodeId)>,
        damaged: Vec<String>,
    },
    /// Plan 31 C8: how this node may take authority from now on — the
    /// engine profile's `LeaseMode::ForwardOnly` (`forward_only`), and a
    /// host suspension (`suspended`, from `Suspending` until `Resumed`).
    /// Answered `Done` at once; see [`crate::AuthorityMode`].
    Authority { forward_only: bool, suspended: bool },
}

/// FX-5: a transfer number of one carried lease's epoch hold: 0 at the
/// carrier's adoption, plus one per give. Compared only for the same key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct XferNo(pub u32);

impl XferNo {
    /// The number of the next give; `None` at the end of the range (no
    /// give: the request is declined).
    pub fn next(self) -> Option<XferNo> {
        self.0.checked_add(1).map(XferNo)
    }
}

/// FX-5: the answer to a [`PeerMsg::LeaseRequest`]. Built so that no
/// answer can say "released" and carry a hold at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffAnswer {
    /// Declined (either kind of request). `epoch`: the answering node's
    /// lease epoch, or 0.
    Declined { epoch: Epoch },
    /// The S3 handoff job flushed and released: the requester catches up
    /// to `head_seq` (when the answer names one) and claims.
    Released { epoch: Epoch, head_seq: Option<Seq> },
    /// A continuation epoch's hold: one transfer of one carried lease.
    Hold(HoldOffer),
}

/// FX-5: transfer `n` of the epoch hold of `key`, offered to the node
/// that asked. `kind` is for the log and the counters only: a first answer
/// and a re-offer are taken by the same guard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HoldOffer {
    pub key: Carrier,
    pub n: XferNo,
    pub kind: OfferKind,
}

/// See [`HoldOffer::kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferKind {
    /// The give itself.
    Transfer,
    /// The giver's record answering a later request for the same transfer.
    Reoffer,
}

/// Plan 30 §M10: the lease a continuation epoch carries, exactly as the
/// lease object read when the member claimed it (holder, epoch, expiry), or
/// may read once a renewal the holder had sent by then lands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Carrier {
    pub node: NodeId,
    pub epoch: Epoch,
    pub expires_unix_ms: i64,
}

impl Carrier {
    /// Whether the epoch still carries `lease`: the object as claimed, or as
    /// it was before the renewal the claim covers (that one did not land, or
    /// not yet). The members' rule and the holder's: the lease has moved once
    /// it is past the claim.
    pub(crate) fn covers(&self, lease: &Lease) -> bool {
        (lease.holder, lease.epoch) == (self.node, self.epoch)
            && lease.expires_unix_ms <= self.expires_unix_ms
    }
}

/// Why a node is asked to void the read delegations of a delegate stream
/// ([`PeerMsg::DelegReadVoid`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoidScope {
    /// The stream ended or is abandoned (plan 46 step 13): its epoch is
    /// remembered, and no grant of it is installed any more.
    Ended,
    /// The stream's holder restarted (ADR-46): the grants of its previous
    /// process are void, those of the new one are not.
    Restart,
}

/// ADR-76: a node's reading of its own HONOUR clock when it built a reply,
/// with the clock's id and its own node id. Meaningful only to the node
/// that minted it and only on the clock that did (a restart is a new
/// clock id), which is why the requester hands it back unread.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Stamp {
    pub node: NodeId,
    pub clock: u64,
    pub honour: HonourMs,
}

/// ADR-76: what a forward tells its holder about its requester's patience,
/// in the holder's own terms: the latest [`Stamp`] the requester holds from
/// that holder, how long the requester has waited (its WAIT clock) since it
/// heard it, and how much longer it will wait before it may answer the rid
/// in doubt (the budget; see `ClientOp::promised`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Echo {
    pub stamp: Stamp,
    pub elapsed_ms: u64,
    pub budget_ms: u64,
}

/// ADR-88: what a forward carries beyond its op, besides the echo.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DoubtFence {
    /// DF0: the pins of the requester's floor (`acked_through` is the
    /// floor): inclusive `(first, last)` ranges of seqs at or below it that
    /// a copy of may still run.
    pub pins: Vec<(u64, u64)>,
    /// A replay of a journal row (`Origin::Replay`): its row executed before
    /// and may have been acknowledged, so it is neither fenced by a floor
    /// nor judged by an echo (it is not a requester's fresh attempt).
    pub from_journal: bool,
    /// ADR-101: `deps.pending` as it was when the op was submitted
    /// (`ClientOp::rests_on`). `None`: it named no journal then.
    pub rests_on: Option<constellation_meta::JournalPos>,
}

/// Which rows of a [`PeerMsg::StreamAhead`] the holder's group (or the archive) has.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Committed {
    /// The batch's rows, all but those of `lone`.
    pub rows: bool,
    /// The first seqs, ascending, of the rows that the holder told its client of from its
    /// own disk alone. Marked one by one: the group confirmed the others, and their
    /// requester would run them again.
    pub lone: Vec<u64>,
}

impl Committed {
    /// Whether the row that begins at `first` is committed.
    pub fn has(&self, first: u64) -> bool {
        self.rows && self.lone.binary_search(&first).is_err()
    }

    /// Whether every row is committed.
    pub fn all(&self) -> bool {
        self.rows && self.lone.is_empty()
    }
}

impl From<bool> for Committed {
    fn from(rows: bool) -> Committed {
        let lone = Vec::new();
        Committed { rows, lone }
    }
}

/// Messages between cores. The driver maps these to and from
/// `constellation_net::Payload`; the core never sees the wire format.
/// Variants for later milestones are declared now so their arrival needs
/// no interface change: the core answers them with nothing until the
/// milestone that implements them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMsg {
    /// Forward `op` to the holder (`Payload::MutateRequest`). `req` is the
    /// requester's correlation id, echoed by the reply; `rid` is the op's
    /// exactly-once identity, stable across retries.
    MutateRequest {
        req: OpId,
        rid: Rid,
        op: MutateOp,
        /// Plan 30 §M2 GC receipt: the requester has seen replies for
        /// every seq of its incarnation up to here.
        acked_through: u64,
        /// Plan 30 §M11: the position the requester has observed (its
        /// causal dependencies): an executor runs the op only once its
        /// replica holds everything it names.
        deps: Position,
        /// The log sequence the requester had applied when it sent the
        /// op (chunk close-stall-followup). `deps.seq` is no stand-in: it
        /// is what the requester *observed*, which can run ahead of what
        /// it applied. A reply whose `base` this covers is installed there
        /// at once, never `AwaitingLog`, so its `own_chunks` would go
        /// unread and the holder skips working them out
        /// (`Core::own_chunks_for`).
        applied: Seq,
        /// Plan 30 §M14 phase 2: the op's fencing token (`Event::Submit`).
        tag: LockTag,
        /// Plan 43 C2 (§5.3 item 5): a *settle* of `rid`, sent once the op's
        /// own attempts reached their deadline. The executor routes and
        /// gates it exactly like the op it carries (it never waits for
        /// `deps`: a refusal has no effect to order) and, where the op
        /// would execute, answers the rid's outcome if it has one, or
        /// journals `Refused { rid, ABANDONED_CODE }` and answers
        /// `MutateOutcome::Abandoned` once that row is committed.
        settle: bool,
        /// ADR-47: the generation this send was routed by (`0`: to the
        /// lease holder). A node executes a forward under one of its
        /// generations `g` only if `routed_gen == g`, else it answers
        /// `MutateOutcome::Fenced`.
        routed_gen: u64,
        /// ADR-47: the highest non-zero generation this rid was ever sent
        /// under or offered to locally by its requester (`0`: never;
        /// `u64::MAX`: cannot know). The root refuses for good, under a
        /// non-stealable grant it cannot reach, only a rid with `0`.
        touched_gen: u64,
        /// ADR-47: the rid was ever put in the lease holder's inbox. Such a
        /// rid executes only through the lease holder (its drain or its own
        /// path): a designee answers `Fenced` and the root never redirects it.
        inbox_ever: bool,
        /// ADR-76: the requester's echo of the destination's latest stamp
        /// (`None`: it holds none, or the send is a settle, which the
        /// holder does not bound). A non-stealable holder runs a peer's
        /// forward only before the instant the echo allows.
        echo: Option<Echo>,
        /// ADR-88 (DF0, DF4): what else the forward says about its sender's
        /// rid.
        df: DoubtFence,
    },
    /// The holder's answer. `base` is the first form of plan 30 §M6's
    /// position on replies: the log position the requester must have
    /// applied for the reply's records to be installed ahead of the log
    /// (the holder's last shipped sequence when it evaluated the op), or
    /// `None` when the holder's unshipped journal had already touched one
    /// of the op's keys, so that only the log can deliver the records in
    /// their order. The simulation found the case this guards: a shadow
    /// installed on a stale base, then the segment carrying both the
    /// earlier record and the op applied on top (`rename` makes it
    /// visible; the model's create/unlink-only namespace cannot).
    ///
    /// Plan 30 §M6: `position` is the state the holder evaluated the op
    /// against — its shipped-through log sequence plus its unshipped
    /// journal position (`constellation_meta::Position`) — on every
    /// outcome. `base` stays the install precondition for `Accepted`
    /// (and the hint of `Exists`); `position` is what the requester's
    /// `observed` watermark rises to when the reply's effects are not
    /// installed there, and what installed speculation covers up to.
    /// `Position::ZERO` on `Busy`/`NotHolder` (nothing observed).
    MutateReply {
        req: OpId,
        outcome: MutateOutcome,
        base: Option<Seq>,
        position: Position,
        /// Plan 30 §M11: the delegation generation that executed the op
        /// (0: the root). A shadow or hint installed from the reply
        /// strands when the log recalls it.
        gen: u64,
        /// Chunk close-stall-metered: whether the op's records wait for
        /// the requester's own pending chunks (a `back` close forwarded
        /// with them still uploading there), and whether anything but its
        /// upload brings them back to it (`Core::own_chunks_for`). Set on
        /// `Accepted`, and on a `Held` only while the acknowledgement
        /// itself waits for durability; `None` on every other answer.
        own_chunks: OwnChunks,
        /// Chunk metered-own-rows: which of the unshipped transactions
        /// through `position` are the requester's own, and what the rest
        /// wait for of its chunks (`constellation_meta::OwnRows`), so it
        /// waits, and uploads, only for what it lacks
        /// (`Core::settle_own_rows`). `None`: not worked out (nothing of
        /// the requester's pending there, a `Held`, a delegate's answer):
        /// everything through the position is owed.
        own_rows: Option<constellation_meta::OwnRows>,
        /// Plan 43 C1-2: the answer waited for a group or the archive
        /// (`RowCommit::gated`): what it says is committed, so a shadow or
        /// hint the requester installs from it never rolls back at a
        /// takeover (C1-4). `false` on an answer that waited for nothing
        /// (a lone node's, or one released with the gate off) and on every
        /// non-answer (`Busy`, `NotHolder`, a `Held`).
        committed: bool,
        /// ADR-55 (M2): the sender is the holder of a non-stealable grant
        /// (a sticky holder, the root as its own included): its answer is
        /// final by design, whatever the requester's table lists of the
        /// generation yet. Only an answer of a stream row says it.
        non_stealable: bool,
        /// ADR-76: the sender's stamp. `Some` only from `Core::handle`'s
        /// exit (one place, so no reply site can forget it); `None` on
        /// every reply a driver builds for itself (a local error, a
        /// timeout), which a requester never takes a stamp from.
        stamp: Option<Stamp>,
    },
    /// "I want the lease" (`Payload::LeaseRequest`), sent to the holder.
    /// `epoch_applied`: `Some(applied)` asks for a continuation epoch's
    /// P2P-only hold transfer and carries the requester's applied
    /// sequence, which must be at the holder's head (nothing reaches S3
    /// during an epoch, so a successor behind the holder's log could
    /// never catch up before it executes: flex-crash seed 30702). `None`
    /// asks for the S3 handoff (flush, release, the requester claims).
    /// The holder declines a request for the other kind (seed 2236: an
    /// S3 release answered an epoch request, and the requester's local
    /// hold stood beside the next S3 holder).
    LeaseRequest {
        req: OpId,
        epoch_applied: Option<Seq>,
    },
    /// The holder's answer (`Payload::LeaseHandoff`, or
    /// `Payload::EpochHoldOffer` for a continuation epoch's hold): see
    /// [`HandoffAnswer`].
    LeaseHandoff {
        req: OpId,
        answer: HandoffAnswer,
    },
    /// FX-5: a node whose record says it gave the epoch hold of `key` as
    /// transfer `n` to the receiver, and which holds nothing, asks the
    /// receiver to ask for it again (the answer was lost). Carries no
    /// state: `n` is a filter for the receiver, which answers it with an
    /// ordinary epoch request aimed at the sender (`Core::on_epoch_hold_nudge`).
    EpochHoldNudge {
        key: Carrier,
        n: XferNo,
    },
    /// Gossip hint that a segment landed (`Payload::SegmentPublished`).
    /// Plan 30 §M7: a hint only — the log itself travels on direct
    /// streams ([`PeerMsg::LogStream`]) or through S3; gossip carries
    /// membership and digests.
    SegmentPublished {
        seq: Seq,
        epoch: Epoch,
    },
    /// M7: subscribe to the holder's log stream from `from` (the
    /// subscriber's next expected sequence). `req` names the subscription
    /// in every frame of it; the driver reports `Event::PeerFailed` with
    /// it when the stream cannot be opened or breaks.
    LogSubscribe {
        req: OpId,
        from: Seq,
        /// ADR-88 (stamps before the first forward): the sender's stamp,
        /// set only by `Core::stamp_sends` (every construction site builds
        /// `None`). The holder keeps it and relays it, so the node's first
        /// forward as a delegate or a backup carries an echo.
        stamp: Option<Stamp>,
    },
    /// M7: the subscriber lets subscription `req` go (it switched holders,
    /// took the lease itself, or found a gap).
    LogUnsubscribe {
        req: OpId,
    },
    /// M7: frame `n` (0, 1, 2, … per subscription) of subscription `req`:
    /// one segment the holder's cursor passed over — shipped by it, or
    /// read back from S3 — exactly the bytes of `log/<seq>` in S3, or a
    /// heartbeat (`segment: None`). `head` is the holder's highest
    /// applied-or-shipped sequence when it sent the frame, and `epoch` the
    /// epoch it holds. A subscriber applies segments through the tail
    /// path (`Core::apply_incoming`, fencing included) and never skips a
    /// sequence: a frame out of order breaks the stream, and a missing
    /// sequence is read from S3.
    LogStream {
        req: OpId,
        n: u64,
        epoch: Epoch,
        head: Seq,
        segment: Option<(Seq, Vec<u8>)>,
        /// ADR-88 (stamps before the first forward): the sender's own
        /// stamp, set only by `Core::stamp_sends` (every construction site
        /// builds `None`): the subscriber's first forward to the sender
        /// carries an echo.
        stamp: Option<Stamp>,
        /// The stamps the sender received directly, recently, from other
        /// nodes (its delegates, its backups, its subscribers), each still
        /// the minter's own reading: set only by `Core::stamp_sends`
        /// (`vec![]` at every construction site).
        relayed: Vec<Stamp>,
    },
    /// M7: the holder ends subscription `req`: it stopped holding
    /// (`refused: false`), or was never the holder (`refused: true`).
    LogStreamEnd {
        req: OpId,
        refused: bool,
    },
    /// Plan 30 §M8: a `cto=strict` open (`dir: false`) or lookup (`dir:
    /// true`, with the looked-up `name`) on a node that is not the
    /// sequencer asks it where the state it reads is: the answer's
    /// position covers every mutation of `ino` (its record; a
    /// directory's entries; the named entry and its target) acknowledged
    /// before the request arrived. The sequencer may grant a read
    /// delegation on `ino` with it.
    ReadIndex {
        req: OpId,
        ino: Ino,
        dir: bool,
        name: Option<String>,
        /// Read-ahead: a hint on this read, which only the sequencer
        /// answering for itself acts on.
        ahead: ReadAhead,
    },
    ReadIndexReply {
        req: OpId,
        outcome: ReadIndexOutcome,
    },
    /// Plan 30 §M8: the sequencer recalls read delegation `grant` on
    /// `ino` before acknowledging a mutation that touched it; the
    /// delegate stops honouring it, then acks.
    DelegationRecall {
        req: OpId,
        ino: Ino,
        grant: u64,
    },
    DelegationRecalled {
        req: OpId,
    },
    /// Plan 46 M1.3 step 13: the root abandons stream `gen`: the reader stops
    /// honouring every read delegation that stream's holder granted it
    /// (epoch `DELEG_READ_EPOCH_BASE + gen`), refuses any later one, then acks
    /// with `DelegationRecalled { req }`.
    ///
    /// `scope`: [`VoidScope::Restart`] when the sender is the stream's holder,
    /// restarted, which voids what its previous process granted (ADR-46).
    DelegReadVoid {
        req: OpId,
        gen: u64,
        scope: VoidScope,
    },
    /// Plan 30 §M9: the holder streams its journal to a backup: whole
    /// transactions from journal seq `from` (the seq after what the
    /// backup last acknowledged), or none (a heartbeat). `through` is the
    /// holder's shipped-through journal seq (the backup may trim below
    /// it). `config_version` is the lease's as the holder knows it, so a
    /// backup can tell a stale holder's appends from the current one's.
    /// `candidacy` names the holder's bring-up of this backup (unique per
    /// holder and growing; a backup dropped and re-added gets a new one):
    /// a dismissal (`HolderAlive { listed: false }`) applies only to the
    /// candidacy it names. `sent_ms`, `expires_ms` and `clock` are what a
    /// beat carries (`constellation_net::Beat`): the holder's wait clock
    /// when it built the append, the end of the lease it holds at `epoch` on
    /// that clock (0: none) and the clock's id. A backup whose heartbeat lane
    /// is broken learns from them when to read the lease (`Core::known_end`;
    /// plan 43 C7b, row 24).
    BackupAppend {
        req: OpId,
        epoch: Epoch,
        holder: NodeId,
        config_version: u64,
        candidacy: u64,
        from: u64,
        txs: Vec<BackupTx>,
        through: u64,
        sent_ms: i64,
        expires_ms: i64,
        clock: u64,
    },
    /// Plan 30 §M9: the backup holds every row through `acked`
    /// (durably), or has `sealed` the epoch and will never acknowledge
    /// it again (the holder must reconfigure it out before it can
    /// acknowledge anything further — or is being taken over).
    BackupAck {
        req: OpId,
        epoch: Epoch,
        acked: u64,
        sealed: bool,
        /// Plan 43 C1-1: the backup's hold for this `(holder, epoch)` was
        /// created by this very append (its earlier tail, if any, was
        /// discarded or never held): `acked` is all it has, whatever the
        /// holder counted before. The holder restarts its count from it.
        fresh: bool,
        /// ADR-88: the sender's stamp (`Core::stamp_sends` only).
        stamp: Option<Stamp>,
    },
    /// Plan 30 §M9: pre-S3 streaming. The holder's backups hold `txs`
    /// (journal transactions of its tenure at `epoch`), evaluated against
    /// the log through `base`; a subscriber that has applied `base` may
    /// install them ahead of the log as `Streamed` speculation, which the
    /// segment carrying their rows retires. One-way; the log itself
    /// still arrives on the stream (`LogStream`) or from S3.
    StreamAhead {
        epoch: Epoch,
        base: Seq,
        txs: Vec<BackupTx>,
        /// Plan 43 C1-4: the rows are held by the holder's group (or the
        /// archive) — a holder streams only what its backups acknowledged —
        /// except an epoch hold's, which streams to its tip; a subscriber
        /// installs them as committed entries (not stranded by a takeover of
        /// their epoch) iff set. Appended field: mixed versions unsupported.
        committed: Committed,
    },
    /// Plan 37 §8: the holder is about to be replaced by a successor on
    /// its own state dir (same node, lease and epoch): a backup of it at
    /// `epoch` counts no silence for `for_ms` (capped,
    /// `core::backup::BACKUP_HOLD_MAX_MS`). One-way.
    BackupHold {
        epoch: Epoch,
        for_ms: u64,
    },
    /// Plan 30 §M10: a would-be taker of the lease whose renewal key is
    /// `key` asks for a promise anchored to it ("I have watched that key
    /// run out; are you in no open epoch, and will you join none for a
    /// while?"; plan 43 C7b: sent only after the taker's own observation of
    /// the key ran out). The peer persists its gate, publishes a heartbeat
    /// naming the key (unless it is in an open epoch), and answers.
    PromiseRequest {
        req: OpId,
        key: replicix_objcas::RenewalKey,
    },
    /// Plan 30 §M10: whether the promise was given (`granted: false`:
    /// refused — this node is in an open epoch, retired, or runs with no
    /// slack), and the epoch slack it runs with.
    PromiseReply {
        req: OpId,
        granted: bool,
        epoch_slack: u32,
    },
    /// A node whose lease release is in doubt (the release CAS and the
    /// re-read after it both failed) asks a peer to read the lease object
    /// for it (`Core::release_unresolved`). The peer issues a fresh read
    /// after the request arrives, never one in flight or a cached body, and
    /// answers [`PeerMsg::LeaseProbeReply`].
    LeaseProbe {
        req: OpId,
    },
    /// What the probed peer's fresh lease read returned.
    LeaseProbeReply {
        req: OpId,
        read: ProbedLease,
    },
    /// Plan 30 §M11: a delegate streams its executed transactions of
    /// generation `gen` to the root, in stream order from index
    /// `from_idx` (`txs[0].idx`), one batch in flight per generation.
    /// Each carries the requester's `deps`. One way: the root answers
    /// with its own [`PeerMsg::DelegateStreamAck`] (the driver reports
    /// `PeerFailed` only for a send that did not reach the root).
    DelegateStream {
        req: OpId,
        gen: u64,
        /// The delegate's stream round (`DelegateState::stream_round`):
        /// echoed by every answer, which counts only in the round it
        /// answers.
        round: u64,
        txs: Vec<DelegateTx>,
        /// The delegate's live lock grants of `gen` on inodes no longer
        /// in its subtree (unlinked under their lock): the root installs
        /// them once it has applied the batch, which takes them out of
        /// the subtree in its replica too (`Core::deleg_leaving_grants`).
        leaving: Vec<constellation_meta::locks::GrantWire>,
        /// Plan 30 §M14: the delegate's outwait barriers on inodes no
        /// longer in its subtree, `(inode, as of)` on its clock: the root
        /// keeps them once it has applied the batch
        /// (`Core::deleg_leaving_barriers`).
        leaving_barriers: Vec<(Ino, i64)>,
        /// Plan 46 M1.2 step 10: the delegate's answer to a
        /// [`PeerMsg::ReleaseRequest`] (its lock grants of the released
        /// subtrees, or the cut a stream that cannot release by a row ends
        /// at), carried by every batch until the root has acknowledged the
        /// release row.
        released: Option<constellation_meta::locks::ReleaseNote>,
        /// ADR-88: the sender's stamp (`Core::stamp_sends` only).
        stamp: Option<Stamp>,
    },
    /// Plan 30 §M11: the root appended the stream through `through`
    /// (cumulative: the delegate re-sends from there, whichever batch
    /// `req` names), or `refused` the batch `req` (the generation is
    /// unknown, ended, or not this node's): the delegate backs off.
    /// `committed` (at most `through`) is how far the root's own tenure has
    /// committed its appends of the stream: the prefix a delegate without a
    /// recorded backup counts as the root's copy (plan 43 Q16, ADR-41); an
    /// ack that rises it is also sent unsolicited, as `through` stays.
    /// `archive_bound` (plan 46 M1.2): the root's commit of this stream moves
    /// only at its next ship (its configuration has no backup: the archive
    /// commits, and `committed` is below `through`). The delegate then does
    /// not ask again every tick: it waits for the root's push, with a
    /// fallback ask at the ship interval (a push can be lost).
    DelegateStreamAck {
        req: OpId,
        gen: u64,
        round: u64,
        through: u64,
        committed: u64,
        refused: bool,
        archive_bound: bool,
        /// ADR-87: the stream index the root's continuation epoch group of
        /// two or more members holds, through this index of the
        /// generation (0: none; the root is not in such an epoch). Like
        /// `committed`, an index of the generation's stream, never a journal
        /// seq.
        committed_on_group: u64,
    },
    /// ReleaseCut round 8, one way, root to delegate: the root took
    /// generation `gen` on (it inherited it from a predecessor tenure) and
    /// now takes the delegate's stream. The delegate, whose batches the
    /// root refused or never saw while it was not yet ready, starts a new
    /// stream round from its log cursor at once instead of waiting out a
    /// refusal back-off or its next peers tick. Sent once per generation
    /// taken on; a delegate that does not hold `gen` from this root
    /// ignores it.
    DelegateStreamResume {
        gen: u64,
    },
    /// Plan 30 §M11: a delegate renews its grant on `gen`; the root
    /// answers with the ttl (0: refused — the generation is ending or is
    /// not this delegate's). The delegate measures from its send. One
    /// way, as `DelegateStream`.
    DelegRenew {
        req: OpId,
        gen: u64,
        round: u64,
        /// Phase 2b: the delegate's backup peer, if it appends to one.
        backup: Option<NodeId>,
        /// Plan 30 §M14: the highest stream index the delegate executed
        /// under `gen` when it sent this (filled in after the event, see
        /// `Core::lock_fill_renew_heads`). A new root tenure floors its
        /// lock grants with every inherited generation's head: a release
        /// the previous tenure recorded may name a stream index the new
        /// root has not been re-streamed yet.
        stream_head: u64,
        /// A moment, on the *root's* clock, that precedes this renewal's
        /// send: when the root sent the latest answer
        /// ([`PeerMsg::DelegRenewed::sent_at`]) the delegate had received
        /// before it sent this (`i64::MIN`: none, or from another root).
        /// `stream_head` is at least everything the delegate executed before
        /// the send, so everything executed anywhere before this moment is
        /// under it. The root's lock cut is as of the earliest of these
        /// (`Core::lock_cut_here`). Never the delegate's own clock, which
        /// can run ahead of the root's, and never the moment the root heard
        /// the renewal, which follows the send.
        stream_head_at: i64,
        /// The delegate has no window on `gen`, because none was granted yet
        /// or because it ran out (it executes nothing until this is
        /// answered): a root that does not know whether its predecessor
        /// granted or ended the generation, and may still be honouring that
        /// predecessor's read delegations under the subtree, answers it only
        /// once those are outwaited (`Core::on_deleg_renew`).
        first: bool,
        /// ADR-88: the sender's stamp (`Core::stamp_sends` only).
        stamp: Option<Stamp>,
    },
    /// A delegate's off-core lane renews its grant on `gen` while its
    /// core is stuck in a step (`crate::deleg_lane`). The root answers with
    /// the same `DelegRenewed`. It carries no backup and no stream head
    /// (the lane has neither: the core's are not known to be current, and
    /// a head needs the core's `settle_tagged_writes`), so the root
    /// extends the grant and learns nothing about the delegate's stream
    /// or backup from it.
    DelegRenewOffCore {
        req: OpId,
        gen: u64,
        round: u64,
    },
    /// The root's P2P service answered a delegation renewal off its core
    /// while the core was stuck (plan 41 R2): the RPC reply of `req`, as
    /// `Payload::DelegRenewedOffCore`. A grant of `ttl_ms` on `gen`, stream
    /// round `round`, with no lock content: the delegate's core applies it
    /// only as an extension of a grant it already serves, honoured from the
    /// request's own send (`Core::on_deleg_renewed_off_core`); the root's
    /// core still answers `req` in full, with `DelegRenewed`.
    DelegRenewedOffCore {
        req: OpId,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        /// As [`PeerMsg::DelegRenewed::arrived`].
        arrived: Option<HonourMs>,
    },
    DelegRenewed {
        req: OpId,
        gen: u64,
        round: u64,
        ttl_ms: u64,
        /// Plan 30 §M14: the root's lock grants under the subtree, handed
        /// over with the first renewal (restamped by the delegate).
        locks: Vec<constellation_meta::locks::GrantWire>,
        /// Plan 30 §M14: how much longer the root refuses new lock grants
        /// on the subtree (a grace: after a takeover of a released lease,
        /// an outwaited delegate, a restart quarantine) — grants of an
        /// earlier tenure it cannot hand over may still be honoured. A
        /// delegate that starts serving with this renewal refuses new
        /// grants (and accepts reclaims) as long, plus the margin.
        lock_grace_ms: u64,
        /// Plan 30 §M14: the lock floor of the subtree at the move (what
        /// its holders released at, as the root knew it): the delegate
        /// joins it into every grant under the subtree, so the move does
        /// not lose "the next holder reads what the previous one wrote".
        lock_floor: constellation_meta::Position,
        /// Plan 30 §M14: the root's cut of everything acknowledged
        /// anywhere, as of `lock_cut_at` on the root's clock (0: none) —
        /// what settles the delegate's outwait barriers
        /// (`Core::lock_take_cut`).
        lock_cut_at: i64,
        lock_cut: Box<constellation_meta::Position>,
        /// Plan 30 §M14: the latest outwait barrier the root has left
        /// under the subtree (0: none): the delegate's grants there wait
        /// for a cut as of it too.
        lock_barrier: i64,
        /// What is left, in ms on the root's clock at this send, of the
        /// record of each grant of `locks`: the delegate records
        /// `now + left + margin` from the receipt, never later than a
        /// restamp (`Core::lock_install_moved`); a grant not listed it
        /// restamps. A duration: no clock's absolute crosses nodes.
        lock_carry: Vec<(constellation_meta::locks::GrantId, u64)>,
        /// Plan 46 M1.2 step 11: when the root sent this answer, on its
        /// clock (unix ms; 0: not said). The delegate echoes the latest it
        /// received in its next renewal (`DelegRenew::stream_head_at`): the
        /// root's lock cut is as of the earliest of those, a moment the
        /// root itself knows to precede the renewal's send.
        sent_at: i64,
        /// A refusal (`ttl_ms` 0) for good: the root is usable and says the
        /// generation is not served (ended, recalled, unknown), against one
        /// it gives only because it cannot grant now (no lease, a window
        /// closed). A non-stealable stream stops on the first only.
        ends: bool,
        /// When this answer reached the node, on its honour clock: stamped by
        /// the P2P service, not sent. It may wait for a core stuck in a step,
        /// and what the delegate's window says of the time before it is judged
        /// by its arrival (`Core::deleg_answer_arrived`), nothing else is.
        /// `None`: not known.
        arrived: Option<HonourMs>,
    },
    /// Plan 46 M1.2 step 10: the root asks the holder of stream `gen` to
    /// release the subtrees `dirs` (every one of the stream's: a recall of
    /// the generation). One way. The delegate stops executing under them,
    /// drains, and journals `SubtreeReleased { dir, at }` (or
    /// `StreamReleased` when its set empties) as the next row of its stream;
    /// the root sequences the subtree only after it has appended that row
    /// (the lock grants of the subtrees ride the batch that carries it,
    /// [`ReleaseNote`]), or outwaits the grant by its expiry.
    ReleaseRequest {
        req: OpId,
        gen: u64,
        dirs: Vec<Ino>,
        why: ReleaseWhy,
    },
    /// Phase 2b: a delegate appends its stream transactions to its
    /// backup before acknowledging them; the backup answers with what it
    /// holds contiguously, or `sealed`.
    DelegBackupAppend {
        req: OpId,
        gen: u64,
        txs: Vec<DelegateTx>,
    },
    DelegBackupAck {
        req: OpId,
        gen: u64,
        acked: u64,
        sealed: bool,
    },
    /// Phase 2b: the root asks a silent delegate's backup to seal the
    /// generation and hand over its tail.
    DelegSeal {
        req: OpId,
        gen: u64,
    },
    DelegSealed {
        req: OpId,
        gen: u64,
        /// Whether this node was the backup (else `txs` is empty).
        sealed: bool,
        txs: Vec<DelegateTx>,
        /// Plan 46 M1.2 step 7 (c3-spec D6): the previous roots the answering
        /// node still had to seal for `gen`; the root seals them too.
        prev_roots: Vec<NodeId>,
    },
    /// Plan 30 §M14: a node asks the owning sequencer of `ino` for a
    /// lock grant in `mode`; `blocking` parks at the owner until the
    /// conflicting grants are recalled or outwaited.
    LockRequest {
        req: OpId,
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
        blocking: bool,
        /// The requester's honour clock when it sent (plan 43 C7-H1):
        /// echoed in a `LockGranted` push, so the grant's window never
        /// starts later than the request it answers (a stale push after a
        /// pause found this). The owner never reads it as its own time.
        sent: HonourMs,
        /// The id of the clock `sent` is a reading of (the requester's
        /// `clock_id`: one per incarnation): a renewal's reading is
        /// compared with a parked request's only under the same id.
        clock: u64,
        /// The requester's incarnation: the owner drops what an earlier
        /// one left queued (`LockState::incarnations`).
        incarnation: u32,
        /// How long the application has been waiting for this lock, a
        /// duration (`Control::Lock::waited_ms`, plus time in this core).
        waited_ms: u64,
    },
    LockReply {
        req: OpId,
        outcome: LockOutcome,
    },
    /// Plan 30 §M14: a parked request answered `Waiting` gets its grant
    /// pushed; `sent` echoes the requester's honour clock at its last send
    /// (the grant's lifetime counts from there).
    LockGranted {
        ino: Ino,
        sent: HonourMs,
        outcome: LockOutcome,
        /// The clock id the request gave with `sent` (one per process of the
        /// requester).
        clock: u64,
    },
    /// The requester no longer waits for `ino` in the modes named: an ask
    /// to ask again found no op of it to re-send, or the op left without
    /// needing the owner (another op's grant covered it, it gave up). The
    /// owner drops its parked waiters of the node there, at once and
    /// without counting an unused turn.
    LockCancel {
        ino: Ino,
        exclusive: bool,
        shared: bool,
        /// The requester's honour clock when it decided: only waiters
        /// whose last request was sent before it (`LockRequest::sent`, a
        /// reading of the same clock) are dropped (a request of the node
        /// sent after the cancel, which a different stream may deliver
        /// first, stays). Opaque to the owner.
        upto: HonourMs,
    },
    /// Plan 30 §M14: the owner recalls `grant`; the holder acks receipt
    /// and releases (`LockReleased`) once no local lock is under it and
    /// its dirty data is flushed — or is outwaited by the grant's expiry.
    LockRecall {
        req: OpId,
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
    },
    LockRecalled {
        req: OpId,
        /// The holder has no such grant and has not released it: ask again.
        again: bool,
    },
    LockReleased {
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
        /// Everything the releasing node's clients had seen or been
        /// acknowledged when it released (`Replica::frontier`): the next
        /// grant of the file carries it, so what the previous holder
        /// wrote to *other* files under the lock is visible under the
        /// next one too (EC2 campaign 4 B-1: git's refs and objects
        /// under an `flock` turn file).
        position: constellation_meta::Position,
    },
    /// Plan 30 §M14: renew the grants this node holds at the owner.
    LockRenew {
        req: OpId,
        entries: Vec<LockRenewEntry>,
        /// The holder's honour reading when it sent this, and the id of that
        /// clock: what a sequencer that installed these grants as copies
        /// confirms them from (`Grant::confirmed`; plan 43 C7b, row 29).
        /// Readings of the holder's own clock, opaque to the owner.
        sent: HonourMs,
        clock: u64,
    },
    LockRenewed {
        req: OpId,
        results: Vec<(Ino, constellation_meta::locks::GrantId, LockRenewResult)>,
    },
    /// Plan 30 §M14: the holder's lock table, mirrored to a backup (one
    /// way, asynchronous; the successor installs the last one it saw).
    LockMirror {
        ver: u64,
        grants: Vec<constellation_meta::locks::GrantWire>,
        /// Every lock floor the holder knows, joined: a fast successor
        /// puts it under the whole namespace.
        floor: constellation_meta::Position,
        /// Plan 43 C7-F F-c: `Some(key)`: the **final** mirror of the lease
        /// `key` names — the whole table as of the moment its holder could
        /// no longer add a record under it (`Core::lock_final_step`).
        final_for: Option<LeaseKey>,
    },
    /// Plan 30 §M14: `getlk` — whether another node holds a conflicting
    /// grant.
    LockTest {
        req: OpId,
        ino: Ino,
        mode: constellation_meta::locks::LockMode,
    },
    LockTestReply {
        req: OpId,
        outcome: LockTestOutcome,
    },
    /// Plan 43 C1-3 (Q13): seal epoch `epoch` here and send what this node
    /// holds of it. The claimant of a lease by TTL asks every member of the
    /// old group (the holder and each listed backup, or the inherited
    /// group) before its CAS: the first member that answers `held` has,
    /// write-all, every committed row. `config_version`: the configuration
    /// of the lease the claimant read (a member accepts any version at or
    /// above the one it holds); `from`: the first journal seq wanted (0:
    /// the first batch).
    SealTail {
        req: OpId,
        epoch: Epoch,
        config_version: u64,
        from: u64,
        /// The lease's renewal key the claimant read (the one its claim
        /// CAS is conditioned on). A holder asked for its own epoch notes
        /// it (the claim of that read can still land) and refuses a
        /// seal whose key is older than its own landed renewal (that CAS
        /// can no longer land).
        key: replicix_objcas::RenewalKey,
        /// ADR-51: the claimant collects the committed rows this node kept
        /// of the hold streams of the tenure `tenure` (see
        /// `Core::seal_kept_hold`): the member seals those streams first and
        /// always answers `held`, unless it refuses (`SealRefusal`).
        kept: bool,
        /// ADR-51: the tenure `(holder, lease epoch)` a kept request is for
        /// (`(0, 0)` otherwise).
        tenure: (NodeId, Epoch),
        /// ADR-51: the claimant held the epoch's hold of the tenure and
        /// closed it (`Core::owner_closed`): no hold of it stands, so a
        /// member's own open epoch is no reason to refuse the seal.
        closed_hold: bool,
    },
    /// The answer, in batches of `backup_batch_rows` (`next`: ask again
    /// from there). `held: false`: this node holds no tail of `epoch` (it
    /// was not a member, or is not any more); `through`: the last journal
    /// seq of the contiguous hold. `empty` (with `held: false` only, plan
    /// 46 M0.3 G): the refusal is a fact, not a failure to answer — this
    /// node holds no row of `epoch` anywhere (no unshipped journal row of
    /// it, no backup role, tail or member copy of it) and holds no lease
    /// it could acknowledge more under. A claim whose every source says so
    /// has the whole tail: nothing.
    SealedTail {
        req: OpId,
        epoch: Epoch,
        held: bool,
        empty: bool,
        txs: Vec<BackupTx>,
        through: u64,
        next: Option<u64>,
        /// ADR-51 (a kept request's answer): the member sets of the epoch
        /// rows that carried the tenure exactly, the streams `(epoch,
        /// source)` this node sealed, and why it refused (then `held` is
        /// false and nothing was sealed).
        members: Vec<Vec<NodeId>>,
        sealed: Vec<(Epoch, NodeId)>,
        refused: Option<SealRefusal>,
        /// A kept request's answer, or a refusal: this node lost rows of the tail that
        /// it stored as the tenure's backup. Its answer ends below them, and is not all
        /// that the group acknowledged. The first number it lacks.
        short: Option<u64>,
        /// The first number of each of `txs` that this node stored above that one, and
        /// has in no other copy: they count only if another answer has what it lost.
        loose: Vec<u64>,
    },
    /// Plan 46 M1.4 step 1: an epoch member holds the hold owner's journal
    /// through `through` of `epoch` (its store transaction for the
    /// `StreamAhead` batch committed). Member to owner, one-way, cumulative
    /// (the highest `through` counts). The owner ignores one that is from a
    /// node outside the epoch, for another epoch, or while it holds no hold.
    StreamAheadAck {
        epoch: Epoch,
        through: u64,
    },
    /// ADR-51 (K4 per stream): the member sealed the hold owner's stream of
    /// `epoch` for a claimant's kept fetch (`sealed`): it installs nothing of
    /// it and acknowledges nothing. One-way. A hold owner that no member can
    /// acknowledge to ends its hold as deposed.
    StreamAheadRefused {
        epoch: Epoch,
        sealed: bool,
    },
}

/// What a peer's fresh read of the lease object returned
/// ([`PeerMsg::LeaseProbeReply`]). The lease body only: the read's
/// `LeaseTag` cannot be built outside the object store, so a requester
/// that adopts the answer keeps the tag it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProbedLease {
    /// The read failed: it says nothing.
    Failed,
    /// No lease object.
    Absent,
    /// The object read.
    Object(Lease),
}

/// ADR-51: why a member refused a kept `SealTail`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealRefusal {
    /// The member's own open epoch carries the tenure: a live hold.
    EpochOpen,
    /// The member saw a renewal newer than the claimant's key: the claim
    /// cannot land.
    StaleKey,
}

impl PeerMsg {
    /// The variant's name, for the driver's trace and slow-step lines.
    pub fn kind(&self) -> &'static str {
        match self {
            PeerMsg::MutateRequest { .. } => "MutateRequest",
            PeerMsg::MutateReply { .. } => "MutateReply",
            PeerMsg::LeaseRequest { .. } => "LeaseRequest",
            PeerMsg::LeaseHandoff { .. } => "LeaseHandoff",
            PeerMsg::EpochHoldNudge { .. } => "EpochHoldNudge",
            PeerMsg::SegmentPublished { .. } => "SegmentPublished",
            PeerMsg::LogSubscribe { .. } => "LogSubscribe",
            PeerMsg::LogUnsubscribe { .. } => "LogUnsubscribe",
            PeerMsg::LogStream { .. } => "LogStream",
            PeerMsg::LogStreamEnd { .. } => "LogStreamEnd",
            PeerMsg::ReadIndex { .. } => "ReadIndex",
            PeerMsg::ReadIndexReply { .. } => "ReadIndexReply",
            PeerMsg::DelegationRecall { .. } => "DelegationRecall",
            PeerMsg::DelegationRecalled { .. } => "DelegationRecalled",
            PeerMsg::DelegReadVoid { .. } => "DelegReadVoid",
            PeerMsg::BackupAppend { .. } => "BackupAppend",
            PeerMsg::BackupAck { .. } => "BackupAck",
            PeerMsg::StreamAhead { .. } => "StreamAhead",
            PeerMsg::BackupHold { .. } => "BackupHold",
            PeerMsg::PromiseRequest { .. } => "PromiseRequest",
            PeerMsg::PromiseReply { .. } => "PromiseReply",
            PeerMsg::LeaseProbe { .. } => "LeaseProbe",
            PeerMsg::LeaseProbeReply { .. } => "LeaseProbeReply",
            PeerMsg::DelegateStream { .. } => "DelegateStream",
            PeerMsg::DelegateStreamAck { .. } => "DelegateStreamAck",
            PeerMsg::DelegateStreamResume { .. } => "DelegateStreamResume",
            PeerMsg::DelegRenew { .. } => "DelegRenew",
            PeerMsg::DelegRenewOffCore { .. } => "DelegRenewOffCore",
            PeerMsg::DelegRenewedOffCore { .. } => "DelegRenewedOffCore",
            PeerMsg::DelegRenewed { .. } => "DelegRenewed",
            PeerMsg::ReleaseRequest { .. } => "ReleaseRequest",
            PeerMsg::DelegBackupAppend { .. } => "DelegBackupAppend",
            PeerMsg::DelegBackupAck { .. } => "DelegBackupAck",
            PeerMsg::DelegSeal { .. } => "DelegSeal",
            PeerMsg::DelegSealed { .. } => "DelegSealed",
            PeerMsg::LockRequest { .. } => "LockRequest",
            PeerMsg::LockReply { .. } => "LockReply",
            PeerMsg::LockGranted { .. } => "LockGranted",
            PeerMsg::LockCancel { .. } => "LockCancel",
            PeerMsg::LockRecall { .. } => "LockRecall",
            PeerMsg::LockRecalled { .. } => "LockRecalled",
            PeerMsg::LockReleased { .. } => "LockReleased",
            PeerMsg::LockRenew { .. } => "LockRenew",
            PeerMsg::LockRenewed { .. } => "LockRenewed",
            PeerMsg::LockMirror { .. } => "LockMirror",
            PeerMsg::LockTest { .. } => "LockTest",
            PeerMsg::LockTestReply { .. } => "LockTestReply",
            PeerMsg::SealTail { .. } => "SealTail",
            PeerMsg::SealedTail { .. } => "SealedTail",
            PeerMsg::StreamAheadAck { .. } => "StreamAheadAck",
            PeerMsg::StreamAheadRefused { .. } => "StreamAheadRefused",
        }
    }

    /// The correlation id this message *answers*, when it is a reply.
    pub fn answers(&self) -> Option<OpId> {
        match self {
            PeerMsg::MutateReply { req, .. }
            | PeerMsg::LeaseHandoff { req, .. }
            | PeerMsg::ReadIndexReply { req, .. }
            | PeerMsg::DelegationRecalled { req }
            | PeerMsg::BackupAck { req, .. }
            | PeerMsg::PromiseReply { req, .. }
            | PeerMsg::LeaseProbeReply { req, .. }
            | PeerMsg::DelegateStreamAck { req, .. }
            | PeerMsg::DelegRenewed { req, .. }
            | PeerMsg::DelegRenewedOffCore { req, .. }
            | PeerMsg::DelegBackupAck { req, .. }
            | PeerMsg::DelegSealed { req, .. }
            | PeerMsg::LockReply { req, .. }
            | PeerMsg::LockRecalled { req, .. }
            | PeerMsg::LockRenewed { req, .. }
            | PeerMsg::LockTestReply { req, .. }
            | PeerMsg::SealedTail { req, .. } => Some(*req),
            _ => None,
        }
    }

    /// Plan 46 M1.3 step 9 (ADR-55): a message of the delegate family: the
    /// stream, its acknowledgement, renewals and their answers, release
    /// requests, seals, recalls and read-grant voids. The root is the holder of
    /// its own stream, so these may be addressed to the sending node itself;
    /// the core delivers them in the step that makes them
    /// (`Core::handle`), and no driver ever carries one.
    pub fn is_delegate_family(&self) -> bool {
        matches!(
            self,
            PeerMsg::DelegateStream { .. }
                | PeerMsg::DelegateStreamAck { .. }
                | PeerMsg::DelegateStreamResume { .. }
                | PeerMsg::DelegRenew { .. }
                | PeerMsg::DelegRenewed { .. }
                | PeerMsg::ReleaseRequest { .. }
                | PeerMsg::DelegSeal { .. }
                | PeerMsg::DelegSealed { .. }
                | PeerMsg::DelegationRecall { .. }
                | PeerMsg::DelegationRecalled { .. }
                | PeerMsg::DelegReadVoid { .. }
        )
    }

    /// The correlation id this message carries as a *request*, when it
    /// expects a reply (the driver reports `Event::PeerFailed` for it).
    pub fn requests(&self) -> Option<OpId> {
        match self {
            PeerMsg::MutateRequest { req, .. }
            | PeerMsg::LeaseRequest { req, .. }
            | PeerMsg::LogSubscribe { req, .. }
            | PeerMsg::ReadIndex { req, .. }
            | PeerMsg::DelegationRecall { req, .. }
            | PeerMsg::DelegReadVoid { req, .. }
            | PeerMsg::BackupAppend { req, .. }
            | PeerMsg::PromiseRequest { req, .. }
            | PeerMsg::LeaseProbe { req }
            | PeerMsg::DelegateStream { req, .. }
            | PeerMsg::DelegRenew { req, .. }
            | PeerMsg::DelegRenewOffCore { req, .. }
            | PeerMsg::ReleaseRequest { req, .. }
            | PeerMsg::DelegBackupAppend { req, .. }
            | PeerMsg::DelegSeal { req, .. }
            | PeerMsg::LockRequest { req, .. }
            | PeerMsg::LockRecall { req, .. }
            | PeerMsg::LockRenew { req, .. }
            | PeerMsg::LockTest { req, .. }
            | PeerMsg::SealTail { req, .. } => Some(*req),
            _ => None,
        }
    }
}

/// Plan 30 §M8: the sequencer's answer to a `ReadIndex`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadIndexOutcome {
    /// Wait until the replica reaches `position`, then read; with a read
    /// delegation on the inode when `grant` is set.
    Ok {
        position: Position,
        grant: Option<ReadGrantMsg>,
        /// Delegations on children of the directory (read-ahead), when
        /// the request asked for them and the sequencer made any.
        ahead: Option<Box<AheadGrants>>,
    },
    /// Not the holder (`holder`: whom it believes holds, 0 unknown).
    /// `gen` is the generation of the delegation `holder` is the delegate
    /// of, when the answer is the root naming a delegate (0: the lease
    /// holder): that node is a route, never to be cached as the holder.
    NotHolder { holder: NodeId, gen: u64 },
    /// The holder, but fenced (its takeover gate, or a release in
    /// progress): ask again shortly.
    Busy,
}

/// What a `ReadIndex` asks for besides the read of its own inode: delegations
/// on children of a directory. A hint: only the sequencer answering for
/// itself acts on it (a delegate, or a node answering after a redirect,
/// ignores it), and everything else about the read, its redirects, grants,
/// position and the reader's install, is keyed on the request's `ino`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ReadAhead {
    #[default]
    None,
    /// The request is a directory's own read (a listing's first chunk):
    /// delegations on its first children.
    Listing,
    /// The request is a plain read of a child inode looked up by `name` in
    /// directory `dir`: delegations on `dir`'s next children from `name`
    /// (a scan will look them up one by one).
    Siblings { dir: Ino, name: String },
}

/// Read delegations on children of a directory, granted with one
/// `ReadIndex` answer: one lifetime and epoch for all (they were made
/// together), each its own grant id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AheadGrants {
    pub ttl_ms: u64,
    pub epoch: Epoch,
    /// `(ino, grant id)`.
    pub grants: Vec<(Ino, u64)>,
}

/// A read delegation as granted on the wire: `ttl_ms` counts from when
/// the requester *sent* its request (it measures from there, minus the
/// margin); `epoch` is the grant's lease epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadGrantMsg {
    pub id: u64,
    pub ttl_ms: u64,
    pub epoch: Epoch,
}

/// The result of one `S3Op` (see `crate::action::S3Op`). Each variant
/// mirrors its request; the driver picks the variant by the request it
/// ran, never by inspecting the core.
#[derive(Debug)]
pub enum S3Result {
    /// `S3Op::LeaseGet`: the object and its tag, or none yet.
    LeaseGet(Result<Option<(Lease, LeaseTag)>, S3Failure>),
    /// `S3Op::LeaseCreate` / `S3Op::LeaseSwap`: the new tag, or why not.
    LeasePut(Result<LeaseTag, CasFailure>),
    /// `S3Op::SegmentPut`.
    SegmentPut(Result<(), CasFailure>),
    /// `S3Op::SegmentRun`: the contiguous run present from `from`. `Ok` is
    /// a complete run (it ended at a missing segment or at the width); a
    /// run cut short by a failed GET is an `Err` that carries the segments
    /// that arrived, so nothing that reads "at head" or "S3 answered" from
    /// `Ok` can take it for a complete one.
    SegmentRun(Result<Vec<(Seq, Vec<u8>)>, SegmentRunFailure>),
    /// `S3Op::SegmentGap`: the lowest segment at or after `from`, if any.
    SegmentGap(Result<Option<Seq>, S3Failure>),
    /// `S3Op::InboxPut`: created (or found to be this very batch, already
    /// landed), or why not.
    InboxPut(Result<(), CasFailure>),
    /// `S3Op::InboxRun`: the contiguous run of one requester's batches.
    InboxRun(Result<Vec<InboxBatch>, S3Failure>),
    /// `S3Op::InboxDrain`: every batch below the epoch, in key order.
    InboxDrain(Result<Vec<InboxBatch>, S3Failure>),
    InboxDelete(Result<(), S3Failure>),
    /// `S3Op::InboxTombstone`: the batch now holds no ops.
    InboxTombstone(Result<(), S3Failure>),
    /// `S3Op::InboxLastN`: the highest batch number this node wrote
    /// under the epoch, if any (a previous incarnation's).
    InboxLastN(Result<Option<u64>, S3Failure>),
    /// Plan 30 §M10: `S3Op::HeartbeatRead` — every decodable heartbeat
    /// object, keyed by the node its key names.
    Heartbeats(Result<Vec<(NodeId, Promise)>, S3Failure>),
    /// Plan 30 §M10: `S3Op::HeartbeatPut`.
    HeartbeatPut(Result<(), S3Failure>),
}

/// Why a conditional PUT did not land. `Conflict` is a lost race (412,
/// or 409 on a create); M4's `cas::put_conditional` folds its 409 retries
/// and its own-write recognition in *before* the core sees a result, so
/// the core only ever distinguishes "lost" from "the store failed", and
/// from "the driver did not send it" (in an epoch the core may not have heard
/// of: `Core::withholds`; a release over a journal with rows). Only the last
/// proves that it never lands: a request may have been sent more than once, and
/// the race lost is the last one's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CasFailure {
    Conflict,
    Failed(String),
    NotSent,
}

/// A non-conditional request failed (timeout, 5xx, unreachable).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Failure(pub String);

/// A `SegmentRun` that failed: the contiguous segments from the cursor
/// that arrived before the first failed GET (possibly none), then why the
/// run stopped. The prefix is applied; the failure is handled as ever.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRunFailure {
    pub prefix: Vec<(Seq, Vec<u8>)>,
    pub error: S3Failure,
}

impl From<S3Failure> for SegmentRunFailure {
    fn from(error: S3Failure) -> Self {
        Self {
            prefix: Vec::new(),
            error,
        }
    }
}

/// Plan 30 §M14: the owner's answer to a `LockRequest`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockOutcome {
    /// Honour it until `sent + ttl − margin`; read `ino` only once the
    /// replica reaches `position`.
    Granted {
        id: constellation_meta::locks::GrantId,
        mode: constellation_meta::locks::LockMode,
        ttl_ms: u64,
        position: Position,
    },
    /// Parked (a blocking request): ask again in `retry_ms` (the grant
    /// may be pushed before that). `grace`: the owner may not grant yet
    /// but nothing conflicts (a grace, the tenure's floor, a barrier, a
    /// delegate's short authority; plan 43 F-b): a non-blocking request
    /// waits too, asking again at `retry_ms` without spending an
    /// attempt, instead of being refused.
    Waiting { retry_ms: u64, grace: bool },
    /// A conflicting grant is held elsewhere (recalled now); a
    /// non-blocking request.
    WouldBlock,
    /// Ask `owner` (0: unknown; read the lease). `gen`: the generation of
    /// the delegation `owner` is the delegate of, when the answer names a
    /// delegate (0: the lease holder): a route, never to be cached as the
    /// holder.
    NotOwner { owner: NodeId, gen: u64 },
    /// Try again shortly (the owner is between tenures, or probing).
    Busy,
}

/// The most entries one `LockRenew` carries (plan 41 item 7): a request
/// and its answer must fit a P2P frame (`constellation_net::message::MAX_FRAME`,
/// 64 KiB; the engine checks the bound against the wire's at compile time).
/// Sent whole, a renewal round of a node holding thousands of grants could
/// not be encoded: it failed, timed out (a lease read each), and the grants it
/// carried were due again, the next round larger still — 10,000 remote grants
/// lapsed.
pub const LOCK_RENEW_MAX_ENTRIES: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LockRenewEntry {
    pub ino: Ino,
    pub grant: constellation_meta::locks::GrantId,
    pub mode: constellation_meta::locks::LockMode,
    /// Plan 43 C7-F F-c: a **late** renewal, sent for a grant whose window
    /// its holder no longer honours (it pins local locks or unpublished
    /// writes and asks to have the same grant back). The owner admits it
    /// only where it can prove no conflicting grant was issued since
    /// (`LockTables::admit_late`), never as a reclaim.
    pub late: bool,
    /// ADR-86: a **rotation**: a tagged op of this node under the grant
    /// ended in doubt, and the owner is asked to re-affirm the grant under
    /// a new id (minted over its record, so the old id is dead at the owner
    /// from then on) and to answer with it; the node goes on under the new
    /// id as for any renewal answered under a newer one. An owner that
    /// cannot mint now (recalled, a grace, a tenure floor not ready)
    /// renews it as usual and the node asks again at its next tick.
    pub rotate: bool,
}

/// Plan 43 C7-F F-c: the identity of a lease body as a final mirror and a
/// fast takeover compare it: `(holder, holder_clock, holder_wait_ms,
/// epoch)`. Equal means the very lease the old root held at its end.
pub type LeaseKey = (u64, u64, i64, u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockRenewResult {
    /// Honoured until `sent + ttl − margin`; `recalled`: release it once
    /// free (a lost recall repaired by the renewal). `id`/`mode`: the
    /// grant the owner holds for this node on the inode — a newer one
    /// than asked about when its reply was lost (the node adopts it).
    Ok {
        ttl_ms: u64,
        recalled: bool,
        id: constellation_meta::locks::GrantId,
        mode: constellation_meta::locks::LockMode,
    },
    /// The owner does not know it (and no grace admits a reclaim): it is
    /// lost; I/O under it is fenced.
    Lost,
    /// `gen`: as [`LockOutcome::NotOwner`].
    NotOwner { owner: NodeId, gen: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockTestOutcome {
    Free,
    Held {
        node: NodeId,
        mode: constellation_meta::locks::LockMode,
    },
    NotOwner {
        owner: NodeId,
    },
}
