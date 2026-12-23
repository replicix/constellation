//! Everything the core can ask the IO driver to do: the output side of
//! `Core::handle`.
//!
//! The core never performs IO, never sleeps and never waits. Anything that
//! can block — an S3 round trip, a P2P send, the chunk upload pass, a
//! metadata publish, a delay — is an action the driver carries out
//! *after* `handle` returned, and whose outcome comes back as an
//! [`crate::event::Event`] with the same [`OpId`]. Replica writes (fjall)
//! are the one exception and are not actions at all: they are synchronous
//! local calls through [`crate::replica::Replica`], made from inside
//! `handle` with no await between the decision and the write — which is
//! the atomicity `node_runtime::dispatch_forward` relied on before the
//! extraction.
//!
//! That split is what makes plan 30 M2b's failure mode unrepresentable:
//! there is no lock a handler could await, and no in-flight round it could
//! wait on, because a round is just core state advanced by events.

use crate::event::PeerMsg;
use crate::ids::{Epoch, NodeId, OpId, Seq, TimerId, WaitMs};
use constellation_fs_core::Ino;
use constellation_meta::{MutateOp, MutateOutcome, Rid, RowCommit};
use constellation_store_s3::heartbeat::Promise;
use constellation_store_s3::inbox::{InboxBatch, InboxKey};
use replicix_objcas::{Lease, LeaseTag};

/// One thing for the driver to do.
#[derive(Debug)]
pub enum Action {
    /// Answer the local client that submitted `rid`. `source` says who
    /// decided an outcome (plan 43 C2a); the engine ignores it, the
    /// simulation's I1 oracle judges by it.
    Reply {
        rid: Rid,
        reply: ClientReply,
        source: AnswerSource,
    },
    /// Send a message to a peer. For a message whose `PeerMsg::requests`
    /// is `Some`, the driver reports `Event::PeerFailed` if it cannot be
    /// delivered; the core's own timers bound the wait for a reply.
    Send { to: NodeId, msg: PeerMsg },
    /// Run one S3 request and report `Event::S3 { op, .. }`.
    S3 { op: OpId, req: S3Op },
    /// Fire `Event::Timer { id }` `after_ms` from now (plan 43 C7-H1: a
    /// duration, so the driver sleeps it on the monotonic clock and a wall
    /// step moves nothing; the core computed it from the clock the
    /// deadline is on; plan 43 C7a: a duration of that clock, which runs
    /// slow by the node's rate budget, so the driver stretches the sleep by
    /// it and the handler re-checks anyway). Setting an id that is already
    /// pending moves it.
    SetTimer {
        id: TimerId,
        after_ms: u64,
        kind: TimerKind,
    },
    /// The core no longer wants this timer (a stale fire is ignored
    /// anyway; this only saves the wake-up).
    CancelTimer { id: TimerId },
    /// Run the chunk upload pass (`upload_dirty_chunks`) — for `ino` only,
    /// or everything pending — and report `Event::UploadsDone`. `round`
    /// says this is a sync round's opening pass (the driver runs its
    /// continuation-epoch pre-round checks before it), as opposed to a
    /// flush's.
    UploadDirtyChunks {
        op: OpId,
        ino: Option<Ino>,
        round: bool,
        /// Plan 30 §M7: a round's pass may report done before every
        /// pending chunk is up — the ship defers what still needs its
        /// chunks (`Meta::take_journal_grouped`) — unless `complete`: the
        /// round answers a barrier or a forced publish, which need the
        /// whole journal shipped.
        complete: bool,
    },
    /// Plan 31 C8 × write-back: this node's forwarded op waits for its
    /// own transaction, which the sequencer ships only once the chunks of
    /// `inos` this node forwarded as pending are up — its own `back`
    /// close's, or those of a close it depends on (a `chmod` right after
    /// one) — the sequencer said so (`OwnChunks::Upload`), or its stream
    /// did not bring the transaction within `own_record_wait_ms`
    /// (`Core::await_own_records`). Upload those inodes' chunks still
    /// pending here now, whatever the upload hold says, and report them to
    /// the nodes they were forwarded to; the core expects no event back.
    UploadAwaited { inos: Vec<Ino> },
    /// Publish a metadata commit from the replica's log-prefix state
    /// (`TreePublisher::publish` with `Meta::publish_basis_at`) and report
    /// `Event::PublishDone`. The core has already checked it is the
    /// holder and that no shadow or hint is outstanding.
    Publish { op: OpId, epoch: Epoch },
    /// M4: a follower's idle-cadence counterpart of `Publish` — clear the
    /// dirty keys the head commit already covers
    /// (`TreePublisher::follow_head`) — and report `Event::PublishDone`.
    FollowHead { op: OpId },
    /// Gossip a hint that segment `seq` landed (`Peers::announce_segment`;
    /// plan 30 §M7: the hint carries no payload — subscribers get the
    /// segment on their log stream, everyone else tails it), and run the
    /// offline-designation flush-ack check for the records `payload`
    /// carries. Best effort; peers converge by tailing regardless.
    Announce {
        seq: Seq,
        epoch: Epoch,
        payload: Vec<u8>,
    },
    /// A replay by rid was refused by the current namespace: materialize
    /// the stranded op as a `.constellation-conflict/` copy
    /// (`recovery::materialize_*`) and report `Event::ConflictCopyDone`.
    ConflictCopy {
        queue_seq: u64,
        rid: Rid,
        op: MutateOp,
        reason: String,
        /// Plan 30 §M14 phase 2: the op was issued under a cluster lock
        /// (it carried a fencing token): its copy goes under the mounted
        /// view's root, not beside its file, whose directory means
        /// something to the application the lock serves.
        locked: bool,
    },
    /// A deposition recovery found journal rows its strand by epoch left
    /// (rows of a delegation generation this node appended as the root,
    /// or journaled without before-images): rebuild the namespace from the
    /// shared log
    /// (`Meta::replace_ns_from_rebuilt` over a bootstrapped side replica)
    /// and report `Event::RebuildDone`.
    RebuildReplica { op: OpId },
    /// Plan 30 §M14: a recalled lock grant on `ino` is about to be
    /// released: flush the file's dirty data through (chunks, manifest
    /// mutation acknowledged), then report `Event::LockFlushed`. The next
    /// holder's grant carries a position past that mutation.
    LockFlush {
        ino: Ino,
        grant: constellation_meta::locks::GrantId,
    },
    /// Plan 30 §M14: persist the lock-grant restart horizon up to `until`
    /// (`Meta::note_lock_grant_horizon`, a durable write) off the core,
    /// then report `Event::LockHorizonPersisted`. The grant and renewal
    /// answers that need it are held until then; at most one is in
    /// flight. Plan 43 C7a: `until` is on this node's wait clock (the
    /// action is internal, never serialised); the store stamps it with the
    /// boot.
    PersistLockHorizon { until: WaitMs },
    /// A durable write of `local["lease_released"]`
    /// (`Replica::persist_lease_released`: the key, then a sync of the
    /// whole journal) off the core, then report
    /// `Event::ReleaseRecordPersisted`. `record` is the lease (epoch,
    /// expiry) whose release CAS is about to go out, or `None` for
    /// clearing a stale record. The release CAS waits for the event (the
    /// record is durable before the CAS goes out); at most one is in
    /// flight, and the writes of the key are serialised
    /// (`PromiseState::write_release_record`).
    PersistReleaseRecord { record: Option<(Epoch, i64)> },
    /// Persist a read-grant horizon (`Meta::persist_grant_horizon`, a
    /// durable write) off the core up to `until`, then report
    /// `Event::GrantHorizonPersisted`. The core grants only up to the
    /// horizon known durable and asks for this ahead of the grants that
    /// need it (`Core::grant_horizon_covers`); a read that finds it not
    /// covered is answered with its position and no grant. At most one is
    /// in flight per kind.
    PersistGrantHorizon {
        kind: constellation_meta::readdeleg::GrantHorizon,
        until: WaitMs,
    },
    /// A designee's stream sends a row only once its disk holds it: sync
    /// the store (`Meta::sync`) off the core, then report
    /// `Event::DelegStreamSynced`. Every row of `gen` through `through`
    /// was committed before the action was issued. At most one is in
    /// flight per generation.
    SyncDelegStream { gen: u64, through: u64 },
    /// An epoch's member is about to acknowledge its first rows streamed under
    /// lease `epoch`: note that on disk (`Meta::note_stream_acked`, a full sync)
    /// off the core, then report `Event::StreamAckNoted`. The acknowledgements
    /// wait for it. At most one is in flight.
    NoteStreamAcked { epoch: Epoch },
    /// A sync round finished (`failed` says how), for the driver's spool
    /// counters, pin refresh and continuation-epoch bookkeeping.
    RoundDone { failed: Option<String> },
    /// M13's holder started an inbox tenure: re-read the write-eligible
    /// roster now (`Event::Roster`) instead of at the driver's next
    /// periodic refresh, so requesters that mounted since the last read
    /// are polled at once rather than up to a refresh period later.
    RefreshRoster,
    /// S3 is back and this node may ship its continuation-epoch journal:
    /// close the epoch (`EpochManager::close`); the driver reports the
    /// new state with `Control::Epoch`. Only the epoch `epoch_id`, the one
    /// this was decided for. `unresolved`: this was decided while that epoch
    /// was merely promised, as the lease is held outside it (ADR-99).
    EpochClose {
        epoch_id: Option<String>,
        unresolved: bool,
    },
    /// The continuation epoch's journal is fully in S3 and the lease has
    /// been let go: the driver's epoch machine may stop flushing.
    EpochFlushed,
    /// Answer a control-plane request.
    ControlDone {
        op: OpId,
        result: Result<ControlOk, String>,
    },
}

/// Plan 43 C2a: who decided the outcome a client is answered with (the
/// simulation's I1 oracle judges the `Sequenced` answers and verifies the
/// `Relayed` ones; `Stats::ack_classes` counts the `Sequenced` ones per
/// rule).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnswerSource {
    /// This node decided it, as a sequencer — or read it from its applied
    /// log (an archive-bound group), as an inbox op's outcome is. The rule is
    /// the one the answer waited for, in its configuration's version.
    Sequenced(RowCommit),
    /// Another node's `MutateReply`, passed on: the sequencer's own
    /// emission was judged where it left. (An op that waited for the log
    /// to carry what the sequencer accepted is answered what the log
    /// carries: an archive-bound `Sequenced`, which can differ from it.)
    Relayed { from: NodeId },
    /// `InDoubt`, and every outcome no sequencer decided (an error of this
    /// node's own, such as a shadow that could not be installed).
    None,
}

/// The answer to `Event::Submit`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientReply {
    /// The op's outcome: accepted (with its records, or none when an
    /// earlier attempt already took effect and the log carries them), or
    /// a refusal with its errno.
    Outcome(MutateOutcome),
    /// The acquire deadline passed with the op neither executed here nor
    /// answered by a holder. It may still take effect (a forward that
    /// timed out, a batch in an inbox); the FUSE layer answers `EIO` and
    /// the op stays retryable by the same rid.
    InDoubt,
}

/// An S3 request the core wants run. Every variant is one portable S3
/// call: GET, conditional PUT (`If-None-Match: *` create or `If-Match`
/// swap), a GET-next run, or a LIST/DELETE for M13's inbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum S3Op {
    /// GET the lease object.
    LeaseGet,
    /// Create-if-absent the lease object.
    LeaseCreate { lease: Lease },
    /// Swap the lease object if it still has `tag`.
    LeaseSwap { lease: Lease, tag: LeaseTag },
    /// Create-if-absent segment `seq` with the encoded payload.
    SegmentPut { seq: Seq, payload: Vec<u8> },
    /// GET-next: the contiguous run of segments from `from`, `width` in
    /// flight.
    SegmentRun { from: Seq, width: usize },
    /// The lowest segment at or after `from` that exists (one LIST with
    /// offset, first key only): the retention gap check behind an empty
    /// `SegmentRun` (`Core::gap_check_due`). `None` says `from` is the
    /// head; `Some(from)` says a segment landed meanwhile; `Some(later)`
    /// says retention pruned `from..later` and the replica must be
    /// rebuilt from the head commit.
    SegmentGap { from: Seq },
    /// M13: CAS-create `inbox/<epoch>/<node>/<n>` (`InboxStore::put_batch`;
    /// a key already holding this very batch counts as landed).
    InboxPut { batch: InboxBatch },
    /// M13: GET-next a requester's batches from `from`.
    InboxRun {
        epoch: Epoch,
        node: NodeId,
        from: u64,
        width: usize,
    },
    /// M13: LIST and GET every batch below `epoch` (a takeover's drain).
    InboxDrain { below_epoch: Epoch },
    /// M13: DELETE one batch.
    InboxDelete { key: InboxKey },
    /// The requester's withdrawal of one of its own durable batches:
    /// overwrite it, unconditionally, with `batch` — the same key and no
    /// ops (`InboxBatch::tombstone`). A DELETE left a hole in the
    /// numbering that stopped the holder's GET-next for good; the
    /// holder reads a tombstone, executes nothing and moves on.
    InboxTombstone { batch: InboxBatch },
    /// M13: LIST-last this node's batch numbering under `epoch`.
    InboxLastN { epoch: Epoch, node: NodeId },
    /// Plan 30 §M10: LIST `heartbeat/` and GET every promise object.
    HeartbeatRead,
    /// Plan 30 §M10: PUT this node's promise object (the core persisted
    /// the promise through the replica first).
    HeartbeatPut { promise: Promise },
}

/// What a timer is for (for the driver's logs; the core keeps its own
/// record keyed by `TimerId`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerKind {
    /// The periodic sync round (with idle backoff).
    Poll,
    /// A forwarded op's reply deadline (`CONSTELLATION_FORWARD_TIMEOUT_MS`).
    ForwardTimeout,
    /// Backoff before the same-rid retry of a forward.
    ForwardBackoff,
    /// A settle's tombstone retry, or the end of its first window.
    WithdrawRetry,
    /// A forwarded op still waits for its own records past
    /// `own_record_wait_ms`: upload the chunks they wait for.
    OwnRecordWait,
    /// An observed position still waits for this node's pending chunks:
    /// upload them again (`Core::on_observed_upload`).
    ObservedUpload,
    /// Backoff before a client op re-asks for the lease.
    AcquireRetry,
    /// ADR-78: a settle on the lease path probes a reachable node.
    SettleAsk,
    /// A client op's overall deadline (`acquire_deadline`, 2×TTL).
    ClientDeadline,
    /// The stranded-op replay drain tick.
    ReplayDrain,
    /// A job's peer request (a `LeaseRequest`) went unanswered. Every
    /// request the core sends has a timer: a delivered request whose
    /// answerer died is the one loss the transport cannot report.
    JobRequestTimeout,
    /// M13: the holder's next inbox poll.
    InboxPoll,
    /// M13: a waiting requester's next lease re-read.
    InboxRecheck,
    /// Late-landing U1(a): the next background try of the tombstones a
    /// settle gave up on.
    InboxTombstoneBg,
    /// M13: backoff before the submitter retries a batch PUT.
    InboxSubmitRetry,
    /// M13 round 3b: the escalator's tick while demand is sustained.
    EscalateTick,
    /// M7: the holder's heartbeat to idle log-stream subscribers.
    StreamHeartbeat,
    /// M7: a subscriber's check that its log stream is still alive.
    StreamWatchdog,
    /// M8: a read delegation's holder-side expiry (a recall that was not
    /// acked is outwaited to here).
    GrantExpiry,
    /// M8: the restart quarantine ends.
    GrantQuarantine,
    /// Strict reads held for the root's grant horizon write have waited
    /// long enough: they are answered with their position alone
    /// (`Core::on_horizon_park_timer`).
    HorizonPark,
    /// Plan 43 C7-H2: a flush or shutdown that waits for the takeover gate
    /// and floor to end before it releases the lease looks again
    /// (`Core::on_flush_floor_timer`).
    FlushFloor,
    /// M8: a forwarded op's reply held for recalls answers `Held` before
    /// the requester's RPC times out.
    HeldReply,
    /// M8: a strict open's ReadIndex round trip, retry backoff, and
    /// overall budget.
    ReadIndexTimeout,
    ReadIndexRetry,
    ReadIndexDeadline,
    /// M14: lock requests, waiters, grants and renewals.
    LockRequestTimeout,
    LockRetry,
    LockHeldReply,
    LockGrantExpiry,
    LockRenewTick,
    /// A failed write of the lock restart horizon is tried again.
    LockHorizonRetry,
    LockWaiterTick,
    /// Plan 43 F-b: a lock grace ends; the parked waiters are served.
    LockGraceEnd,
    /// Plan 43 C7-F F-c: the old root's final lock mirror is due (its
    /// lease's usable end), or re-sent.
    LockFinal,
    LockRenewTimeout,
    LockTestTimeout,
    /// M14 phase 2: a recalled grant's release waits for the mutations
    /// tagged with it.
    LockReleaseWait,
    /// A grant released here is recalled by this node itself.
    LockReleaseAgain,
    LockRecallAgain,
    LockReleaseLost,
    /// M9: the holder's append/heartbeat tick to its backups.
    BackupTick,
    /// M9: a backup's check that its holder is still heard from (silence
    /// past `backup_takeover_ms` seals the epoch and takes the lease).
    BackupWatch,
    /// M10: a takeover's wait for promise replies.
    PromiseWait,
    /// M10: the idle promise watch (a lease re-read while P2P is
    /// unavailable).
    PromiseWatch,
    /// M11: the root outwaits a recalled (or unrenewed) generation.
    DelegExpiry,
    /// L3: the root sends an unanswered release request again.
    ReleaseResend,
    /// Plan 46 M1.2 step 14: a released recorded generation's wait for its
    /// group is retried.
    DelegReleaseSeal,
    /// M11: a delegate renews its grant.
    DelegRenew,
    /// M11: a delegate gives up a grant left unrenewed past the root's
    /// reclaim horizon.
    DelegLapse,
    /// M11: a delegate's stream tick (a batch to send, a lost ack).
    DelegStream,
    Placement,
    /// A release in doubt whose lease re-read failed too: look again, and
    /// ask the peers to read, until a read resolves it or the lease's
    /// honour ends (`Core::release_unresolved`).
    ReleaseReread,
}

/// Successful control-plane results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlOk {
    Done,
    /// `PublishNow`: the log position the published commit covers.
    Published {
        applied: Seq,
    },
    /// `Acquire` / `ClaimOffer`: whether this node holds the lease now
    /// and, when not, a best-effort snapshot of who does (0/0 unknown).
    Lease {
        acquired: bool,
        holder: NodeId,
        epoch: Epoch,
    },
    /// `Reintegrate`: what the recovery did.
    Text(String),
    /// `DropHeld`: what the drop did.
    DroppedHeld(constellation_meta::DroppedHeld),
    /// Plan 30 §M8: how a strict open or lookup may read.
    ReadIndex(ReadAnswer),
    /// Plan 30 §M14: `Control::Lock`'s answer.
    Lock(LockAnswer),
    /// Plan 30 §M14: `Control::LockTest`'s answer.
    LockTest(LockTestAnswer),
}

/// Plan 30 §M8: the answer to `Control::ReadIndex`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadAnswer {
    /// This node is the sequencer (a usable lease, view open): its replica
    /// is authoritative; read it.
    Holder,
    /// Wait until the replica reaches `position` (M6's wait with a
    /// per-read floor), then read. `delegated`: a read delegation on the
    /// inode was installed with it.
    Position {
        position: constellation_meta::Position,
        delegated: bool,
        /// Q-STRICT-READ-EIO: always set: a wait for `position` that times
        /// out ends the read `EIO`, never degraded. (Under a stream of this
        /// node's, live or ended with its rows still in this replica,
        /// Q-ABANDON-STALE-READ, no read delegation comes with it.)
        eio_on_timeout: bool,
    },
    /// No live sequencer (or no P2P path to ask one): the replica tailed
    /// the log to its head in S3; read it.
    Tailed,
    /// Q-ABANDON-STALE-READ: no answer was possible and none may be read
    /// from the replica: this node holds the keys' non-stealable stream, its
    /// read window has run out (no renewal granted lately) and the root did
    /// not answer within the budget. The read is refused (`EIO`): the
    /// replica may be older than what the root has completed, and unlike a
    /// reader cut from the sequencer, this node was the one that answered
    /// strict reads for the keys. The same for keys under a stream of this
    /// node's that the log ended while the node still holds its rows.
    Unserved,
}

/// Plan 30 §M14: the answer to `Control::Lock`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockAnswer {
    /// A grant covering the request is held now (installed in
    /// `Meta::locks()`); wait for `position` and invalidate the kernel's
    /// cache of the file before using it.
    Granted {
        position: constellation_meta::Position,
    },
    /// A conflicting grant is held by another node (`EAGAIN`).
    WouldBlock,
    /// A non-blocking request the owner may not grant yet, with nothing
    /// in conflict (a grace, the tenure's floor, a barrier, a delegate's
    /// short authority; plan 43 F-b): ask again after `retry_ms`. The
    /// retry and its bound belong to the engine (`ClusterLocks`), on a
    /// thread of its own; the core has forgotten the request.
    Wait { retry_ms: u64 },
    /// No sequencer reachable over P2P (`ENOLCK`).
    Unavailable,
}

/// Plan 30 §M14: the answer to `Control::LockTest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockTestAnswer {
    Free,
    Held {
        node: NodeId,
        mode: constellation_meta::locks::LockMode,
    },
}
