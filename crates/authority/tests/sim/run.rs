//! One simulated run: N nodes on a current-thread runtime with paused
//! time, a seeded workload, a seeded fault plan, then quiescence and the
//! checks.

use super::bus::{Bus, StreamFaults};
use super::check;
use super::chunks::{ChunkWorld, CHUNK_SIZE};
use super::clock::Clock;
use super::history::dir_of;
use super::history::{
    check_linearizable, check_linearizable_witnessed_costed, History, NsOp, NsRet,
};
use super::node::{read_lease, CommitRecord, NodeEnv, NodeHandle, PEERS_TICK_MS};
use super::oracle::S4_MARK;
use super::store::{Bucket, Fault, OpKind, Rule, When};
use constellation_authority::{ClientReply, Config, NodeId, Stats};
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{LogRecord, Meta, MutateOp, MutateOutcome, Rid};
use constellation_types::Code;
use rand::rngs::StdRng;
use rand::seq::IndexedRandom;
use rand::{Rng, SeedableRng};
use replicix_chunkfmt::ChunkHash;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Plan 46 M1.3 step 14, the leave driver's counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LeaveDriver {
    /// Admin leaves refused at once naming the abandon.
    pub refused: u64,
    /// Admin leaves refused while a claim waits for a lost group, saying what
    /// is lost if its nodes never come back ([`GROUP_LOSS`]).
    pub told_loss: u64,
    /// Abandons the operator ran for a leave.
    pub abandons: u64,
    /// Nodes retired by their own leave.
    pub own: u64,
    /// Nodes retired by the admin form.
    pub admin: u64,
    /// WP6.3: acquisitions a node's own leave queued (`Stats::leave_acquires`;
    /// filled from the cores at the end of the run).
    pub acquires: u64,
}

/// What the refused leave of a node says that a claim waits for: the operator
/// reads it before any abandon.
pub const GROUP_LOSS: &str = "if they never come back, the changes only they had are lost";

/// How the acknowledged ops of [`FaultKind::LateReplays`] come back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LateWay {
    /// A lone holder's, forwarded to the next one.
    Forward,
    /// A lone holder's, through the next one's inbox.
    Inbox,
}

/// A fault the plan schedules at a simulated time.
#[derive(Debug, Clone)]
pub enum FaultKind {
    /// Kill the current lease holder; restart it after `restart_ms`
    /// (`None`: never) with its journal (`keep_journal`) or fresh.
    CrashHolder {
        restart_ms: Option<u64>,
        keep_journal: bool,
    },
    /// Plan 30 §M14: shut the current lease holder down gracefully
    /// (`Control::Shutdown`: flush, then *release* the lease, live lock
    /// grants and delegations or not), stop it, and restart it with its
    /// journal after `restart_ms`. The next holder takes over a released,
    /// unexpired lease: a lock grace on the whole namespace.
    ShutdownHolder { restart_ms: u64 },
    /// Unmount node `node`, which need not hold the lease, and start it
    /// again on the same disk.
    ShutdownNode { node: NodeId, restart_ms: u64 },
    /// The current lease holder flushes and releases the lease, and runs on
    /// (`Control::Flush`: what it does before its host suspends).
    FlushHolder,
    /// Plan 30 §M14: delegate directory `dir` (by name under the root)
    /// to the lowest live node that is not the lease holder, through the
    /// holder, retrying until it answers (up to `within_ms`). `sticky`:
    /// the operator's sticky grant (`constellation delegate --sticky`).
    DelegateDir {
        dir: String,
        within_ms: u64,
        sticky: bool,
    },
    /// Plan 46 M1.3 step 4: the operator's `undelegate` of directory `dir`
    /// (by name under the root), through the lease holder, retried for
    /// `within_ms`. A sticky grant ends by it: the holder releases.
    UndelegateDir { dir: String, within_ms: u64 },
    /// Plan 46 M1.3 step 13: the operator's `repair abandon --node N
    /// [--force]` on the root, retried for `within_ms`. `force`: the
    /// operator has confirmed that `node` is down (the fault stops with a
    /// failure when it is not).
    ///
    /// ADR-87: `live`: the operator forces the abandon of a node that is
    /// alive, cut from the root and still answering the nodes it reaches (it
    /// has "confirmed" the node down by what it could reach, wrongly): the
    /// generation ends at the root, and the holder learns of it only through
    /// the log or a renewal.
    AbandonNode {
        node: NodeId,
        force: bool,
        within_ms: u64,
        live: bool,
    },
    /// Plan 46 M1.3 step 14 ("Leave ends grants first"): the operator
    /// retires `node` from the roster, retried for `within_ms`. `admin`:
    /// `constellation leave --node-id` on the root (the node is down): the
    /// root's `EndGrantsOf`, then, when it refuses naming `repair abandon`,
    /// the operator's forced abandon (it has confirmed the node is down) and
    /// the leave again. Else the node's own leave: `ReleaseGrants`, the flush,
    /// the stop. The retirement is judged at that moment, and again at the end
    /// of the run: `no_live_grant_off_roster`.
    LeaveNode {
        node: NodeId,
        admin: bool,
        within_ms: u64,
    },
    /// Directed: an acknowledged op of a tenure that is over is run
    /// again by its rid after somebody made a new file at its name. With
    /// files `f1` and `f2` in the log, a singleton (ADR-50) answers its client's
    /// `op` with `Ok` and crashes before the row ships. A new node joins, takes
    /// the lease, removes `f1` and `f2` and makes them anew, and the first one
    /// returns with its disk: its replay is forwarded to the new holder, or
    /// with `inbox` (it reaches nobody by P2P) left in that one's inbox. The
    /// new files must stay.
    LateReplay {
        op: super::history::NsOp,
        inbox: bool,
    },
    /// [`FaultKind::LateReplay`] with random ops on four names on both
    /// sides of the takeover, judged by `check::no_op_reaches_a_later_one`.
    LateReplays(LateWay),
    CrashNode {
        node: NodeId,
        restart_ms: Option<u64>,
        keep_journal: bool,
    },
    /// Q-INCARNATION-REUSE: a copy of `node`'s state directory as it is now,
    /// aside (a backup, or a volume snapshot, taken now). Nothing stops.
    SnapshotState { node: NodeId },
    /// Q-INCARNATION-REUSE: crash `node` and, after `restart_ms`, start it
    /// over the copy [`FaultKind::SnapshotState`] took: the state directory
    /// restored from an older backup, under the same node id, while the
    /// process that ran after the copy was taken is gone with what it minted.
    RestoreState { node: NodeId, restart_ms: u64 },
    /// Cut P2P between two nodes for `for_ms`.
    Partition { a: NodeId, b: NodeId, for_ms: u64 },
    /// Cut one node's path to S3 for `for_ms`.
    CutS3 { node: NodeId, for_ms: u64 },
    /// Stop a node for `for_ms` while its timers keep running.
    Pause { node: NodeId, for_ms: u64 },
    /// F1 (`cst-load-review` §5.2): the next event `node` handles (0: the
    /// lease holder) takes its `now`, then waits `for_ms` before the core
    /// decides with it — a step that waited for the store's writer lock,
    /// or a process stopped between its clock read and its writes. The
    /// node's other events queue meanwhile.
    ///
    /// Plan 46 M0.3: with `after_event`, the stall starts right after the
    /// node handles the first event of that kind from now on (the root,
    /// after it applied a delegate's rows and before its own backup stream:
    /// `tloss-two-node`).
    StallStep {
        node: NodeId,
        for_ms: u64,
        after_event: Option<super::node::EventKind>,
    },
    /// F1: on `node` (0: the lease holder), the next fast-path write that
    /// carries a fencing token passes its check and then waits for the
    /// store's writer lock behind a slow writer for `core_ms + after_ms`;
    /// the core's next step waits `core_ms` behind the same writer and
    /// goes first after it (priority writes): it handles its backlog —
    /// grant expiries, the next holder's request and writes — before the
    /// held write's transaction runs.
    WriterLockHold {
        node: NodeId,
        core_ms: u64,
        after_ms: u64,
    },
    /// F1, the executor that did not mint the grant: delegate `node`'s
    /// next tagged write on its own fast path (under a lock its root
    /// minted) passes its check at the write and stays in its transaction,
    /// pinned, for `after_ms` — a slow commit holding the writer lock;
    /// the first other writer on the node lets it commit first, as it
    /// would wait for it. Once it is held the node is cut from its root
    /// for `partition_ms`: the grant lapses and the root outwaits it, and
    /// the delegate's stream head must cover the held write before the
    /// root can grant on (the settle on its renewal).
    DelegateWriteHold {
        node: NodeId,
        partition_ms: u64,
        after_ms: u64,
    },
    /// ADR-47 (S7): `node` is cut from `peer` for `for_ms` at the moment it
    /// answers one of `peer`'s forwards from a generation of its own with
    /// the op executed and changed state (`Accepted`): the answer is lost,
    /// the op ran. Armed from the fault's time, on the first such answer.
    ///
    /// Fence C9: with `inbox_ever_only`, only the answer to a forward of a
    /// rid that was ever in an inbox arms the cut.
    CutOnAnswer {
        node: NodeId,
        peer: NodeId,
        for_ms: u64,
        inbox_ever_only: bool,
    },
    /// R2: from the fault's time, `node`'s step that sends `peer` the
    /// `Accepted` answer of one of its non-settle forwards (the op ran) is
    /// taken with probability `permille`/1000 per answer (a draw from the
    /// seed and the rid); then `node` is cut from every other node for a
    /// length drawn from `ms` before the step's sends leave: the answer and
    /// the step's stream frames are lost. With `suspend`, its host is also
    /// suspended for that length. Once. The fault's task records the rid's
    /// in-doubt answer at `peer` and when each node's store holds the rid
    /// (`Oracles::r2`).
    ///
    /// The R2X controls (ADR-75): `spare` are nodes it is not cut from;
    /// `blip: (n, after, len)` heals its link to `n` for `len` ms, `after`
    /// ms into the darkness; `leak_ms` delivers the lost answer anyway, that
    /// much later than a normal delay (it ran, and its answer reached the
    /// requester after the requester gave the request up).
    DarkOnAnswer {
        node: NodeId,
        peer: NodeId,
        ms: (u64, u64),
        permille: u64,
        suspend: bool,
        spare: Vec<NodeId>,
        blip: Option<(NodeId, u64, u64)>,
        leak_ms: Option<u64>,
        /// The requester's later op changes the root directory's attributes
        /// (above every name) instead of creating a file in it.
        later_above: bool,
    },
    /// Fence C9: `node` is cut from S3 for `for_ms` at the moment the lease
    /// object first names it as holder (its claim lands; what it does next,
    /// such as the journal work of a takeover gate, cannot reach S3). Armed
    /// from the fault's time.
    CutS3OnClaim { node: NodeId, for_ms: u64 },
    /// `node` crashes at the moment the lease object first names it as holder, before its
    /// takeover gate, and restarts with its journal after `restart_ms`. Armed from the fault's
    /// time.
    CrashOnClaim { node: NodeId, restart_ms: u64 },
    /// Plan 30 M0's fault knob: delay the holder's forward replies by
    /// `delay_ms` for `for_ms` (bug A's trigger).
    SlowReplies { delay_ms: u64, for_ms: u64 },
    /// A brand-new node (fresh id, no durable state, no clients) joins
    /// and bootstraps from the log: the "freshly bootstrapped replica" of
    /// M4's convergence check.
    JoinFresh,
    /// Scripted S3 error codes from now on (M4's `faulty.rs` idea).
    S3Rule(Rule),
    /// Scripted S3 error codes for `for_ms`: then every rule on the same
    /// node, operation and pattern is dropped (`Bucket::unscript`).
    S3RuleFor { rule: Rule, for_ms: u64 },
    /// Plan 30 §M9: kill the holder's first listed backup (as the lease
    /// object names it); restart it after `restart_ms`.
    CrashBackup { restart_ms: Option<u64> },
    /// Plan 30 §M9: cut P2P between the holder and its first listed
    /// backup (S3 stays reachable to both) for `for_ms`.
    PartitionBackup { for_ms: u64 },
    /// Plan 43 C7-F F-a (review F3): cut P2P between `node` (a reader, with
    /// a strict read delegation from the holder: `SimConfig::reader_nodes`)
    /// and every other node for `for_ms`: it learns nothing of a seal and
    /// keeps serving from its delegation until it lapses, so the
    /// successor's floor is all that keeps it from acknowledging a write
    /// the reader then misses.
    IsolateReader { node: NodeId, for_ms: u64 },
    /// Fix "capture under an epoch hold": once a continuation epoch is
    /// active, kill a member that is not the hold owner — preferably one
    /// whose epoch write's chunk the owner awaits (`chunks.rs`), so the
    /// owner's transaction stays deferred at the close. Restart it with
    /// its disk after `restart_ms` (its chunks then upload and the write
    /// ships), or never (`None`: the run's end applies the operator
    /// procedure, `repair drop-held --remote`).
    CrashEpochMember { restart_ms: Option<u64> },
    /// Plan 46 M0.2 (`drop-held-chain`): `node` (0: the lease holder)
    /// loses the chunks only its disk holds (`ChunkWorld::lose_dirty`): the
    /// manifests naming them are held back by the next upload pass, and the
    /// operator (`SimConfig::drop_held_after_ms`) drops them with whatever
    /// depends on them.
    /// The nodes of such a run check at a ship that S3 has the chunks, as the daemon's do.
    LoseDirtyChunks { node: NodeId },
    /// For `for_ms`, no node but the `uploader`, which put them there,
    /// can tell whether S3 still has the chunks that its unshipped rows name;
    /// `None`: S3 has lost them (bucket GC, while no log row named them). A
    /// run with this fault asks at every ship (`store::ship_gate`). `then`
    /// happens, all at once, `after_ms` after a row began to wait for its chunk
    /// elsewhere (within 10 s).
    ChunksUnproven {
        uploader: NodeId,
        for_ms: Option<u64>,
        after_ms: u64,
        then: Vec<FaultKind>,
    },
    /// The holder crashes, its last rows not uploaded, and another node takes over; then
    /// that one crashes, and a third (`last`, if it is free) takes over. The first
    /// holder's backup gets nothing of the log between the two, so its copy of the first
    /// tenure's rows stays as it was. The second crash waits (at most 15 s) until the
    /// third node has trimmed the outcome of one of these rows. The first holder is back
    /// after `restart_ms`. Counted in `Report::trimmed_rows_behind`.
    TakeoversPastATrim { last: NodeId, restart_ms: u64 },
    /// Plan 46 M0.2 (`drop-held-chain-requester-dies`): kill the highest
    /// live node that is not the lease holder (a requester of the
    /// holder's), and restart it with its disk after `restart_ms` (`None`:
    /// never).
    CrashNonHolder { restart_ms: Option<u64> },
    /// Plan 30 §M9: cut the current holder's path to S3 for `for_ms` (it
    /// keeps acknowledging through its backup; what it journals meanwhile
    /// is the backup's tail).
    CutS3Holder { for_ms: u64 },
    /// Plan 30 §M14: once a node other than the lease holder is inside a
    /// lock's critical section (waiting up to 5 s for one), cut it from
    /// every other node over P2P for `for_ms`: its renewals fail, its
    /// grant lapses under the section (I/O fenced) and the owner outwaits
    /// it before granting anyone else.
    PartitionLocker { for_ms: u64 },
    /// Plan 30 §M14: once a node other than the lease holder is inside a
    /// critical section, kill the lease holder (the grants' owner).
    CrashHolderWhileLocked { restart_ms: Option<u64> },
    /// Plan 30 §M14: kill a node other than the lease holder while it is
    /// inside a critical section (its grant is outwaited).
    CrashLocker { restart_ms: Option<u64> },
    /// Plan 43 C1-3 (`backup-chain-ttl`): kill `node` the moment it holds a
    /// lease whose tenure took a predecessor's tail over (a seal) and has
    /// that tail journaled but unshipped (waiting up to `within_ms` for it);
    /// restart it after `restart_ms`. The tail then rests on its disk and
    /// in the old group's copies only (D2).
    CrashWhenTailUnshipped {
        node: NodeId,
        within_ms: u64,
        restart_ms: Option<u64>,
    },
    /// Kill the lease holder that ran `repair drop-held` for good, once another node has the drop
    /// from the log (waiting up to `within_ms`): what it took out may not have run again yet. It
    /// is started again only if nobody can take over without it.
    CrashDropper { within_ms: u64 },
    /// Once the holder `node` has sealed its own epoch for a claimant (waiting up to
    /// `within_ms`): crash every other node, back after `restart_ms`, so that no claim
    /// uses the rows it gave and `node` can take its lease again.
    CrashPeersWhenSealed {
        node: NodeId,
        within_ms: u64,
        restart_ms: u64,
    },
    /// Q-STALE-ROOT-ANSWER (directed): once `node` holds the lease and its
    /// takeover gate has settled a peer's rid as the root
    /// (`Stats::gate_settles_answered`: a root row of its unshipped journal),
    /// waiting up to `within_ms`: cut it from S3 for `s3_cut_ms` (nothing
    /// ships, its lease lapses, a peer claims by TTL) and lose every
    /// `SealedTail` it sends meanwhile (it seals for the claimant and is
    /// deposed, but its rows never reach the claim, which completes without
    /// them: ADR-51 R2). Its peers' retries routed by its own stream then
    /// reach a node with no tenure and the row still in its journal; its
    /// recovery strands the row once S3 is back.
    CutWhenGateSettled {
        node: NodeId,
        within_ms: u64,
        s3_cut_ms: u64,
    },
    /// Plan 46 M1.3 step 15b (ADR-64, S4): once a release of `node` is held
    /// on read recalls or cut and waiting for them (`NodeShared::release_open`),
    /// `after_ms` later (the cut row has left: at least twice the peers'
    /// round trip), suspend the node for `ms` (above the sim's settle cap).
    /// Today the held release cannot end while the holder is suspended, and the
    /// settles on its subtrees outlast their cap; with the cut the root
    /// answers them at the cut row.
    SuspendWhenReleaseHeld {
        node: NodeId,
        after_ms: u64,
        ms: u64,
    },
    /// Plan 46 M1.3 step 15b: the operator's `sticky.release` of `dirs`
    /// (names under the root; empty: all) on `node` at the fault's time:
    /// `Control::StickyRelease`. With `wait` it is answered once the release
    /// row is journaled.
    StickyRelease {
        node: NodeId,
        dirs: Vec<String>,
        wait: bool,
    },
    /// Plan 30 §M10: an S3 outage for the current holder and `members −
    /// 1` other nodes (the lowest ids), which are also cut from every
    /// other node over P2P; the others keep S3. The sim's epoch
    /// coordinator (`epochs.rs`) forms a continuation epoch among the cut
    /// nodes when the flexible-quorum rule allows. Healed after `for_ms`.
    EpochOutage { members: usize, for_ms: u64 },
    /// Only the current holder loses S3 (P2P stays up) for `for_ms`; it
    /// proposes a continuation epoch to every peer, and each joins by the
    /// member rule (`decline`: a member that reaches S3 declines; false:
    /// the rule's absence, every live peer joins). See
    /// `epochs::holder_cut_epoch`.
    HolderCutEpoch { for_ms: u64, decline: bool },
    /// ADR-98: a bucket outage for every node. The epoch it forms meets
    /// another proposal at one member (`other`). The other nodes get S3
    /// back after `for_ms`, the holder `holder_ms` later; in the middle
    /// third of that the member cannot reach the holder. See
    /// `epochs::late_proposal`.
    LateProposal {
        other: super::epochs::OtherProposal,
        for_ms: u64,
        holder_ms: u64,
    },
    /// `who`'s runtime is held up for a seeded `for_ms` (a busy host, or
    /// every worker inside a slow blocking call) while its clock, its
    /// other threads and everyone else run on: its core handles nothing,
    /// its timers fire late and are handled before what peers sent it
    /// meanwhile, which is stamped (handed to its core) a seeded
    /// `stamp_lag_ms` later still — the daemon's P2P receive path runs on
    /// the same runtime, several tasks deep. Its driver tells its core
    /// once it runs again (`Event::OwnLag`, the daemon's lag probe). Its
    /// off-core heartbeat keeps beating unless `SimConfig::holder_beats`
    /// puts it on the runtime. Nothing is lost or stopped: a run under
    /// `SimConfig::live_holder` must see no seal and no fast takeover.
    RuntimeLag {
        who: LagOf,
        for_ms: (u64, u64),
        stamp_lag_ms: (u64, u64),
    },
    /// Plan 43 C7-H1: step one node's wall clock by `ms` (an NTP or
    /// operator step, a VM restore). Only its WALL reading moves: its
    /// honour clock follows a forward step once and ignores a backward
    /// one, its wait clock never moves (`sim/clock.rs`; `types::clock`'s
    /// P4). The step is the node's, so it survives the node's restarts.
    /// Not in `gen_faults`: the default mix is C7a's.
    ClockStep { who: StepOf, ms: i64 },
    /// Plan 43 C7-H1: once a node other than the lease holder is inside a
    /// lock's critical section, step its wall clock by `step_ms` and then
    /// cut it from every other node over P2P for `dur_ms`: the step makes
    /// it honour its grant on (backward) or lapse it early (forward), and
    /// the partition stops it renewing. `PartitionLocker` and
    /// `ClockStep { Locker }` would each pick a locker, possibly
    /// different ones; this picks one.
    PartitionLockerStepped { step_ms: i64, dur_ms: u64 },
    /// Plan 43 C7a: set `who`'s oscillator rate (ppm, signed) from now on: its
    /// boot, raw and monotonic clocks run at `1 + ppm/1e6` of true time; its
    /// wall clock does not (an NTP-disciplined host) unless
    /// `SimConfig::wall_follows_rate`. The rate is the host's, so it
    /// survives the node's restarts (`sim/clock.rs`).
    RateSkew { who: StepOf, ppm: i64 },
    /// Plan 43 C7a: `who`'s host suspends for `ms`: its core, its beat loop
    /// and its delegation lane loop handle nothing (they stand as for
    /// `Pause`, which models a stopped process whose clocks run on), its
    /// timers fire only after it resumes, and its raw and monotonic clocks
    /// stop while its boot clock and its wall run on: HONOUR counts the
    /// suspend (through `S`), WAIT does not.
    Suspend { who: StepOf, ms: u64 },
    /// Plan 43 C7a: kill `node` (0: the lease holder) and restart it after
    /// `restart_ms` on a new boot, with its disk: the elapsed clocks start
    /// again from 0, the boot id changes, and its wall is stepped by
    /// `step_ms` meanwhile.
    RebootNode {
        node: NodeId,
        restart_ms: u64,
        step_ms: i64,
    },
    /// Plan 43 C7a: kill the lease holder, step its wall by `step_ms` while it
    /// is down, and restart it after `restart_ms` on the same boot, with
    /// its disk (what a persisted wall deadline does not survive).
    CrashHolderStepped { restart_ms: u64, step_ms: i64 },
    /// The harness's `lock-failover` under `clock:step:+3000:6000,
    /// clock:step:-3000:12000`: once a node other than the lease holder is
    /// inside a lock's critical section, kill the lease holder (restart it
    /// after `restart_ms`), `after_ms` later step the wall clock of every
    /// other node by `step_ms`, and `back_after_ms` after that step them
    /// back. A forward step ends the windows the survivors honour early
    /// (their honour clock follows it): the locker has that much less time
    /// to find the successor and renew there.
    CrashHolderWhileLockedStepped {
        restart_ms: Option<u64>,
        after_ms: u64,
        step_ms: i64,
        back_after_ms: u64,
    },
    /// Plan 43 C7a (Appendix B row 14's floor note): kill the first node
    /// (within 10 s) that is a fast successor inside its takeover floor
    /// (`after_marker`: its marker has landed, the floor is armed) or that
    /// has claimed the lease and not yet finished its gate (the marker, the
    /// tail, the quarantine), and restart it after `restart_ms` with its
    /// disk, on the same boot.
    CrashSuccessorInFloor { restart_ms: u64, after_marker: bool },
    /// ADR-87: from the fault's time, the first step of `node` that runs a
    /// non-settle forward of `peer` (the op ran, its row journaled) is let
    /// finish: its sends leave, except the frames of its delegation
    /// streams (the row never reaches the root). Then `node` is lost. On
    /// main the step's sends include the `Final` answer; on the fix it is
    /// parked and nothing of the op leaves. `keep` is what the restart finds
    /// (`restart_ms`: `None` leaves the node down for good).
    LoseAfterPeerExec {
        node: NodeId,
        peer: NodeId,
        restart_ms: Option<u64>,
        keep: Keep,
    },
    /// ADR-87: P2P between `holder` and the lease holder only is cut for
    /// `for_ms`: `Partition`, with the lease holder read at the fault's
    /// time. S3 and every other link stay up.
    CutHolderFromRoot { holder: NodeId, for_ms: u64 },
    /// ADR-87: `node`'s `--fsync-mode s3` barrier (`Control::Barrier` with
    /// `forwarded`), asked at the fault's time and waited for (up to 30 s).
    /// At its `ControlDone` every write the node was answered for by another
    /// sequencer before the ask must be in the bucket's applied log.
    BarrierForwarded { node: NodeId },
    /// ADR-87: the operator's forced `repair abandon --node` of `node` once the
    /// node is down (a `LoseAfterPeerExec` of it has fired; up to `within_ms`
    /// of the run's clock from the fault's time), retried for `within_ms`
    /// after that as `AbandonNode` is. A node that never goes down is not
    /// abandoned: the operator forces only a node it has confirmed down.
    AbandonAfterLoss { node: NodeId, within_ms: u64 },
}

/// What [`FaultKind::LoseAfterPeerExec`]'s restart finds of the node's store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// Machine loss: a fresh store.
    Nothing,
    /// Power loss: the journal as it was at the last sync of the node's own
    /// streams (`Meta::truncate_unsynced_journal`).
    Synced,
}

/// Whose wall clock a [`FaultKind::ClockStep`] steps, resolved at the
/// fault's time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// `Backup` and `NonHolder` are there for the configurations of the later
// commits of plan 43 C7-H1; the present ones use `Node`, `Holder` and
// `Locker`.
#[allow(dead_code)]
pub enum StepOf {
    Node(NodeId),
    /// The lease holder (the lock owner, the root).
    Holder,
    /// The first listed backup.
    Backup,
    /// A node other than the holder that is inside a lock's critical
    /// section (waiting up to 5 s for one: `wait_for_locker`).
    Locker,
    /// The lowest live node that is not the holder.
    NonHolder,
}

/// Whose runtime a [`FaultKind::RuntimeLag`] holds up, as the lease
/// object names them at the fault's time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LagOf {
    Holder,
    /// The first listed backup.
    Backup,
    /// The lowest live node that is not the holder (under `ack=s3`, a
    /// subscriber of its log stream).
    NonHolder,
}

/// How the lock lane's task waits ([`SimConfig::lane_loop`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneLoopKind {
    /// The daemon's loop: `constellation_authority::lane::LaneLoop`'s
    /// decisions, sleeping until a grant may be due or a wake.
    Sleeping,
    /// A tick every `forward_timeout / 4` (50..250 ms), as before plan 41
    /// item 7.
    Fixed,
}

/// Plan 41 D3 non-vacuity: a probe that does not do what the design says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeMutant {
    /// The design.
    None,
    /// Whatever the read shows counts as a proof (a takeover racing the
    /// read, or already done, is not noticed).
    IgnoresVerdict,
    /// The proof is dated at the read's return, not at its send (a read
    /// served before a takeover and returned long after it would justify a
    /// window that outlasts the successor's quarantine).
    DatedAtReturn,
}

/// Where a node's off-core heartbeat runs (the daemon's
/// `holder_alive_loop`), in the simulation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HolderBeats {
    /// Not modelled: a holder's liveness is its core's appends and
    /// stream frames (every configuration before the runtime-lag ones).
    /// Their seal watches never learn a lease expiry from a beat, so
    /// they are always in the unknown-expiry arm of `Core::lag_discount`;
    /// with no `RuntimeLag` in them, no lapse is ever handed over and
    /// the arm is inert.
    #[default]
    Off,
    /// On a thread of its own, sending on the liveness lane: a
    /// [`FaultKind::RuntimeLag`] of the node does not hold it up (a
    /// `Pause`, the whole process stopped, does).
    Thread,
    /// A task of the node's runtime, as it was: held up by a
    /// [`FaultKind::RuntimeLag`] with everything else.
    Runtime,
}

#[derive(Debug, Clone)]
pub struct ScheduledFault {
    pub at_ms: u64,
    pub kind: FaultKind,
}

/// See `SimConfig::join_from_commit`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinFrom {
    /// The newest commit, as a mount does.
    Commit,
    /// Negative control: its namespace only, as before ADR-97
    /// (`AUTHORITY_SIM_JOIN_NAMESPACE_ONLY=1`).
    NamespaceOnly,
}

#[derive(Clone)]
pub struct SimConfig {
    /// The `Deadlines::check` warnings (`"D3"`, ...) this configuration
    /// knowingly runs with, each with its reason where it is set. A warning
    /// not listed fails `every_sim_configuration_passes_deadline_check`.
    pub deadline_waivers: &'static [&'static str],
    pub nodes: u64,
    pub clients_per_node: u64,
    pub ops_per_client: u64,
    pub names: usize,
    pub s3_latency: (u64, u64),
    /// Plan 41 D3 review: how much slower the root probe's lease GETs are
    /// than the bucket's `s3_latency`, before being served and on their way
    /// back (`Bucket::probe_handle`). All of `s3_latency` lies before the
    /// request is served; the reply half of a slow read is what makes the
    /// time a proof is dated at matter.
    pub probe_reads: super::store::SlowReads,
    /// How much slower than `s3_latency` the lease GETs of every node's
    /// handle are, before being served and on their way back
    /// (`Bucket::set_lease_reads`).
    pub lease_reads: super::store::SlowReads,
    /// Plan 41 D3 review: fail a run in which a lane answered on the root's own
    /// proof of liveness a freshness window or more after the tenure was
    /// taken over (`Bucket::probe_late`).
    pub check_probe_dating: bool,
    pub p2p_delay: (u64, u64),
    pub p2p_drop: f64,
    /// Plan 43 C7-F F-c: the probability that a lock mirror (any, the old
    /// root's final one included) is lost, whatever the link: the
    /// successor then often holds an older table than the old root's last.
    pub lock_mirror_drop: f64,
    /// ... from this many ms into the run on (the mirrors before arrive).
    pub lock_mirror_drop_from_ms: u64,
    /// FX-5: the first answer that hands an epoch hold over is lost in
    /// flight (`Bus::set_hold_answer_loss`): the lost answer of class S, the
    /// giver recorded the give and the requester never hears of it.
    pub epoch_hold_answer_lost: bool,
    /// Random faults drawn from the seed, in addition to `faults`.
    pub random_faults: usize,
    pub faults: Vec<ScheduledFault>,
    /// Simulated time to wait for quiescence after the workload.
    pub settle_ms: u64,
    pub core: Arc<dyn Fn(NodeId, u32) -> Config + Send + Sync>,
    /// Test-only: node 1's driver panics after handling this many
    /// events, to pin that a panic fails the seed instead of hanging it.
    pub panic_after_events: Option<u64>,
    /// Plan 30 §M6: after each op, a client reads the name it touched
    /// with this probability (and a random name with a quarter of it).
    pub read_ratio: f64,
    /// Plan 30 §M6: reads go through the session wait
    /// (`Meta::session_ready`, polled), bounded by `session_wait_ms`.
    /// `false` is the non-vacuity knob: reads never wait.
    pub session_wait: bool,
    pub session_wait_ms: u64,
    /// Plan 30 §M7: faults on log-stream frames (loss, reorder, the
    /// holder dropping a subscriber).
    pub stream_faults: StreamFaults,
    /// Plan 30 §M8: reads are `cto=strict` (a delegation, or a ReadIndex
    /// through the core, then the wait at its position), and the
    /// close-to-open check is enforced.
    pub strict: bool,
    /// Plan 30 §M8: each node's clock is off by a seeded constant within
    /// `±clock_skew_ms` (leases and delegations are judged on it).
    pub clock_skew_ms: i64,
    /// Plan 43 C7-H2: nodes whose clock is off by exactly this many ms
    /// (on top of any `clock_skew_ms` draw): a node ahead of its
    /// predecessor by more than the lease it takes over has left.
    pub clock_offsets: Vec<(NodeId, i64)>,
    /// Plan 43 C7a: the bound on every node's oscillator rate error that its
    /// protocol clock budgets, ppm (`Config::clock_rate_budget_ppm`): the
    /// production default, 1 000. The rate configurations set the budget they
    /// are fixed with (and fail on a tree that does not read it); 0 is the
    /// unbudgeted clock of before C7a.
    pub rate_budget_ppm: u32,
    /// Plan 43 C7a (commit 6, D7), C7b (commit 9): the default clock-fault
    /// mix, drawn from the seed on streams of their own (so the existing
    /// draws of a seed do not move): per node a constant oscillator rate
    /// within `min(rate_budget_ppm, 1000)` and a constant wall offset in
    /// `[-2 TTL, +2 TTL]` (`gen_clock_offsets`); 0 to 2 wall steps (each at
    /// most 10 s, at most 10 s in sum per node: no cross-node compare assumes
    /// an offset bound since C7b); at most one suspend of 0.3 to 3 s (several
    /// nodes only) and at most one reboot of a node (restart in 0.3 to 3 s on
    /// a new boot, its wall stepped within the same bound meanwhile). Where
    /// directories are delegated and locks taken, the lock cut and barriers
    /// across a delegation still compare walls (rows 9 and 30, C7b's commit
    /// 8 after C4): no offsets there, steps at most 150 ms and 200 ms in sum
    /// per node (`mix_step_bound_ms`). A configuration
    /// that injects clock faults, skew, offsets or rates of its own, or sets
    /// `live_holder` (no seal allowed), is left as it is, whatever this says;
    /// one that asserts exact timing sets `false`.
    pub clock_faults: bool,
    /// Plan 43 C7b (commit 9): the default mix's constant per-node wall
    /// offsets (`gen_clock_offsets`); `false` leaves them out (a tuning
    /// knob: `AUTHORITY_SIM_MIX_OFFSETS=0` on `sweep_config`).
    pub clock_mix_offsets: bool,
    /// Plan 43 C7b (commit 9): the most a wall step of the default mix
    /// takes, and the most a node's steps add up to, in ms
    /// (`AUTHORITY_SIM_MIX_STEP_MS` on `sweep_config`).
    pub clock_mix_step_ms: i64,
    /// Plan 43 C7a: `(node, ppm)`: that node's oscillator runs at
    /// `1 + ppm/1e6` of true time from the start (its wall does not).
    pub node_rates: Vec<(NodeId, i64)>,
    /// Plan 43 C7a: every node's wall follows its oscillator too (a host
    /// with no time service). Offsets then grow with the rate, which the
    /// cross-node compares (C7b) cannot take: not for sweeps.
    pub wall_follows_rate: bool,
    /// Plan 43 C7b (commit 7's evidence): each suspend of a node
    /// (`FaultKind::Suspend`) is counted short by this much (ms, at most
    /// the suspend's length) by the node's boot clock, which then counts a
    /// suspend only once the host resumes: the x86 RTC path, where no
    /// clocksource runs through suspend and the kernel times the sleep in
    /// whole seconds. HONOUR's `S` then under-reports the suspend by up to
    /// this. 0: the boot clock counts a suspend as it runs (every other
    /// configuration).
    pub suspend_accounting_short_ms: u64,
    /// Plan 30 §M9: the run's acknowledgements are durable (a backup
    /// within budget, or `ack=s3`): an acknowledged op is never
    /// tentative — its rollback is a failure, not an exemption — and a
    /// refusal explained only by a tentative effect is a failure.
    pub strict_durability: bool,
    /// Plan 30 §M9: pairs whose reported RTT is `ms` (out of budget when
    /// above it).
    pub rtts: Vec<((NodeId, NodeId), u64)>,
    /// Plan 30 §M10: the slack the sim's epoch coordinator forms epochs
    /// under (the cores' `Config::epoch_slack` must agree).
    pub epoch_slack: u32,
    /// Plan 30 §M11: directories under `/` created before the clients
    /// start; a client's names live in its node's home directory
    /// (`dirs[(node − 1) % dirs.len()]`, `""` when empty) with
    /// `cross_ratio` of its renames crossing into another one.
    pub dirs: Vec<String>,
    /// Plan 30 §M11: `(dir, node)` delegated by the initial holder
    /// (node 1) before the clients start.
    pub delegations: Vec<(String, NodeId)>,
    /// Plan 46 M1.2 step 9: the setup waits, after each delegation, until its
    /// delegate has installed and renewed it before it makes the next, so a
    /// later grant to the same node grows a stream the delegate is already
    /// honouring (otherwise the delegate learns both in its first install).
    pub serial_delegations: bool,
    /// Plan 30 §M11 phase 2b: offline designations `(dir, designee)`,
    /// synced into the table by the root at setup.
    pub designations: Vec<(String, NodeId)>,
    /// Plan 46 M1.3 step 4: sticky grants `(dir, holder)`, made through the
    /// root's control (`constellation delegate --sticky`) after the setup's
    /// ordinary delegations.
    pub sticky_delegations: Vec<(String, NodeId)>,
    /// Negative control (`Config::ttl_reclaims_sticky`): the product path
    /// TTL-ends sticky grants. `AUTHORITY_SIM_TTL_RECLAIMS_STICKY=1` sets it
    /// on every configuration; `sticky_ends_only_by_holder_or_operator` must
    /// then fail the run.
    pub ttl_reclaims_sticky: bool,
    /// Negative control (`Config::placement_recalls_sticky`): the placement
    /// recalls sticky grants as it does placed ones.
    /// `AUTHORITY_SIM_PLACEMENT_RECALLS_STICKY=1` sets it on every
    /// configuration; `sticky_ends_only_by_holder_or_operator` must then fail
    /// the run.
    pub placement_recalls_sticky: bool,
    /// Negative control (`Config::root_sticky_on_slash`, ADR-55): R-I1: the placement may grant `/`; `no_grant_on_root_dir` must then fail the run.
    /// `AUTHORITY_SIM_ROOT_STICKY_ON_SLASH=1` sets it on every configuration.
    pub root_sticky_on_slash: bool,
    /// Negative control (`Config::deposed_root_strands_own_stream`, ADR-55): R-I5: a deposed root's takeover strands the rows of its own stream; I5 / `acked_at_or_below_cut` must then fail the run.
    /// `AUTHORITY_SIM_DEPOSED_ROOT_STRANDS_OWN_STREAM=1` sets it on every configuration.
    pub deposed_root_strands_own_stream: bool,
    /// Negative control (`Config::root_executes_under_own_grant`, ADR-55): R-I4: the root's own path executes a key of its live own grant in its own journal; I2 / the per-key order must then fail the run.
    /// `AUTHORITY_SIM_ROOT_EXECUTES_UNDER_OWN_GRANT=1` sets it on every configuration.
    pub root_executes_under_own_grant: bool,
    /// Negative control (`Config::own_stream_honours_on_record`, ADR-55): R-H without its second half: the root's own stream is honoured when the archive carries its record, whatever root rows of its keys are unshipped; a deposition then rolls such a row back after the stream's rows and I5 / the per-key order must fail the run.
    /// `AUTHORITY_SIM_OWN_STREAM_HONOURS_ON_RECORD=1` sets it on every configuration.
    pub own_stream_honours_on_record: bool,
    /// Negative control (`Config::echo_scope_before_adr88`, ADR-88 DF4): the echo binds only a peer's forward under a non-stealable designation of a node without an unexpired lease, as before ADR-88; the ADR-55 controls set it with their own knob.
    /// `AUTHORITY_SIM_ECHO_SCOPE_BEFORE_ADR88=1` sets it on every configuration.
    pub echo_scope_before_adr88: bool,
    /// Negative control (`Config::handover_ends_sticky`, ADR-56): the root recalls a sticky stream instead of asking its holder to hand a subtree over; sticky_ends_only_by_holder_or_operator must fail the run.
    /// `AUTHORITY_SIM_HANDOVER_ENDS_STICKY=1` sets it on every configuration.
    pub handover_ends_sticky: bool,
    /// Negative control (`Config::handover_ignores_tenure`, ADR-56): the root asks for a handover inside the grant's minimum tenure; handover_tenure must fail the run.
    /// `AUTHORITY_SIM_HANDOVER_IGNORES_TENURE=1` sets it on every configuration.
    pub handover_ignores_tenure: bool,
    /// Negative control (`Config::handover_grants_before_release`, ADR-56): the root grants the requester in the request's event, over the holder's live subtree; I2 / the per-key order must fail the run.
    /// `AUTHORITY_SIM_HANDOVER_GRANTS_BEFORE_RELEASE=1` sets it on every configuration.
    pub handover_grants_before_release: bool,
    /// Negative control (`Config::kept_fetch_skipped`, ADR-51): a takeover
    /// never collects the kept rows of the tenure it ends.
    /// `AUTHORITY_SIM_KEPT_FETCH_SKIPPED=1` sets it on every configuration;
    /// the identity oracle must then fail `flex-tight+identity` seeds 809 and
    /// 1489.
    pub kept_fetch_skipped: bool,
    /// Negative control (`Meta::set_parent_taint_conservative`, ADR-59): the
    /// ship rule orders a directory's merged attributes as exclusive writes
    /// again and `repair drop-held` rolls back everything that depends on
    /// a seed, as before the ADR. `AUTHORITY_SIM_PARENT_TAINT_CONSERVATIVE=1`
    /// (or the `+parent-taint-conservative` variant) sets it; the
    /// `flex-crash+durability` seeds 26, 283, 860, 1258 and 1751 must then
    /// fail.
    pub parent_taint_conservative: bool,
    /// Negative control (`Config::restart_skips_write_quarantine`): a
    /// restarted holder executes writes and grants read delegations at once.
    /// `AUTHORITY_SIM_RESTART_SKIPS_WRITE_QUARANTINE=1` sets it on every
    /// configuration; the close-to-open oracle must then fail the run.
    pub restart_skips_write_quarantine: bool,
    /// A node's first start does not record that it has granted nothing
    /// (the daemon does, for a node id it has just claimed): the delegate
    /// read-grant horizon is absent, which is a full span (ADR-46).
    /// `AUTHORITY_SIM_FIRST_START_UNSETTLED=1` sets it on every
    /// configuration.
    pub first_start_unsettled: bool,
    /// Negative control (`Config::holder_releases_before_drain`): a holder's
    /// release journals its row at once, without the drain.
    /// `AUTHORITY_SIM_HOLDER_RELEASES_BEFORE_DRAIN=1` sets it on every
    /// configuration; a run that released before the drain fails.
    pub holder_releases_before_drain: bool,
    /// Fault injection: the chance, in parts per million per event a node
    /// handles, that its next journal emptiness read fails once (a transient
    /// read error; the core must fail closed, ADR-65).
    /// `AUTHORITY_SIM_JOURNAL_READ_FAULT=<p>` (a probability, `0.001`) sets it
    /// on every configuration.
    pub journal_read_fault_ppm: u32,
    /// Negative control (`Config::claim_ends_silently`): a holder's claim of
    /// the lease ends its stream with no release row.
    /// `AUTHORITY_SIM_CLAIM_ENDS_SILENTLY=1` sets it on every configuration.
    pub claim_ends_silently: bool,
    /// Control (plan 46 M1.3 step 15b, ADR-64; `Config::release_cut` off): a
    /// holder's release that must wait for read delegations is the held
    /// release, its row and everything after it held back, not a cut first.
    /// `AUTHORITY_SIM_NO_RELEASE_CUT=1` sets it on every configuration.
    pub no_release_cut: bool,
    /// Negative control (round 6, ADR-64; `Config::cut_row_withheld`): the
    /// holder's cut row stays off its stream until the reads clear.
    /// `AUTHORITY_SIM_CUT_ROW_WITHHELD=1` sets it on every configuration.
    pub cut_row_withheld: bool,
    /// Negative control (round 6, ADR-64; `Config::root_ignores_cut`): the
    /// root ignores the cut mark when it answers a settle.
    /// `AUTHORITY_SIM_ROOT_IGNORES_CUT=1` sets it on every configuration.
    pub root_ignores_cut: bool,
    /// Negative control (plan 46 M1.3 step 14): the operator's leave retires
    /// the node without ending its grants first (the driver skips
    /// `ReleaseGrants` / `EndGrantsOf`), so a live grant stays off the
    /// roster. `AUTHORITY_SIM_LEAVE_KEEPS_GRANTS=1` sets it on every
    /// configuration; a run that retires a node holding a grant fails
    /// `no_live_grant_off_roster`.
    pub leave_keeps_grants: bool,
    /// WP6.3: a node that left by its own leave (`ReleaseGrants`, then `Flush`)
    /// is retired this many ms (simulated clock) after the leave was answered
    /// and flushed, not in the same step. It stays up meanwhile, sending its
    /// notes and running its clients, so a successor root may take the lease
    /// and grant in the window: the windows a root's acknowledgement from
    /// memory (or a leave-acquired lease released by the flush) leaves open
    /// without the `NodeLeaving` log row. `AUTHORITY_SIM_RETIRE_DELAY_MS=<ms>`
    /// sets it on every configuration (0: retire at once).
    pub retire_delay_ms: u64,
    /// WP6.3 (M-1): the node that runs its own leave is suspended this many ms
    /// (simulated clock) 400 ms after the leave started, as by
    /// `FaultKind::Suspend`: it sends no note for longer than
    /// `leave_note_lapse`, and its first message after the suspension may be
    /// no note, which lapses the root's mark of it. Opens the window a
    /// lapse-made stale note leaves (the retire delay of at most 1.5 s is
    /// below the lapse). `AUTHORITY_SIM_LEAVE_SUSPEND_MS=<ms>` sets it on
    /// every configuration (0: none).
    pub leave_suspend_ms: u64,
    /// The operator's leave of a dead node goes to any node when none holds
    /// the lease (`AUTHORITY_SIM_LEAVE_ASKS_ANY=1`): a follower that is not
    /// the root must refuse a dead root's retirement (ADR-61).
    pub leave_asks_any: bool,
    /// Negative control (`Config::fence_accepts_unrouted`): a node runs a
    /// forward under its generation whatever generation it was routed by (no
    /// delegate fence). `AUTHORITY_SIM_FENCE_ACCEPTS_UNROUTED=1` sets it on
    /// every configuration.
    pub fence_accepts_unrouted: bool,
    /// Negative control (`Config::holder_runs_inbox_ever`): the lease holder
    /// runs an inbox-ever forward under its own non-stealable generation
    /// while its lease honour is current (no refusal in the stream).
    /// `AUTHORITY_SIM_HOLDER_RUNS_INBOX_EVER=1` sets it on every
    /// configuration.
    pub holder_runs_inbox_ever: bool,
    /// Negative control (`Config::root_ignores_touched`): the root and the
    /// inbox drain refuse an op under an unreachable non-stealable grant for
    /// good whatever it touched (main before ADR-47's root rule).
    /// `AUTHORITY_SIM_ROOT_IGNORES_TOUCHED=1` sets it on every configuration.
    pub root_ignores_touched: bool,
    /// `Config::inbox_ignores_touched`: no requester hold for an inbox op
    /// (the drain alone carries safety). `AUTHORITY_SIM_INBOX_IGNORES_TOUCHED=1`
    /// sets it on every configuration; the sweeps then expect no violation
    /// and `inbox_touched_halts > 0`.
    pub inbox_ignores_touched: bool,
    /// `Config::readopt_off`: a restarted holder never re-adopts the lease
    /// that still names it, so the leave meets a root whose own stream
    /// released every subtree unappended (seed 1578 of `sticky-s4-leave`).
    /// `AUTHORITY_SIM_READOPT_OFF=1` sets it on every configuration.
    pub readopt_off: bool,
    /// Slow inbox GETs (the holder's polls and the takeover re-reads), as
    /// `lease_reads`: a read served before a requester's tombstone and
    /// processed after it. `AUTHORITY_SIM_INBOX_READS=lo:hi:lo:hi` sets it.
    pub inbox_reads: super::store::SlowReads,
    /// Negative control (`Config::partial_release_ends_stream`): the root
    /// ends a sticky stream at the holder's release of some of its
    /// subtrees (MUST-1). `AUTHORITY_SIM_PARTIAL_RELEASE_ENDS_STREAM=1` sets
    /// it on every configuration; `sticky_ends_only_by_holder_or_operator`
    /// must fail the run.
    pub partial_release_ends_stream: bool,
    /// Plan 46 M1.3 step 5 and 6: the core's idle release
    /// (`Config::sticky_idle_release_ms`): a sticky holder whose own ops
    /// have not touched a sticky subtree for this many ms releases it; when
    /// the node writes there again the operator makes the grant anew. A
    /// holder with several subtrees releases them one by one: a partial
    /// release. `None`: the idle release is off in the simulation.
    pub sticky_idle_ms: Option<u64>,
    /// Plan 46 M1.3 step 5: clients pause now and then (`Step::Delay`), so
    /// that subtrees go idle.
    pub idle_gaps: bool,
    /// ADR-52: `(start_ms, ops)`: a client on the node `JoinFresh` adds
    /// (`nodes + 1`) starts after `start_ms` with `ops` operations, so that
    /// the fresh peer has a reason to claim a lease nobody renews. Its own
    /// generator: no other configuration's schedule moves.
    pub joiner_client: Option<(u64, usize)>,
    /// Negative control (`Config::abandon_skips_read_recall`): the operator's
    /// abandon of a sticky stream ends it without recalling or waiting out
    /// the read delegations its holder granted.
    /// `AUTHORITY_SIM_ABANDON_SKIPS_READ_RECALL=1` sets it on every
    /// configuration; `no_read_under_an_abandoned_stream` must then fail the
    /// run.
    pub abandon_skips_read_recall: bool,
    /// Negative control (`Config::holder_reads_unbounded`): the code before
    /// ADR-90, a non-stealable holder's reads and the abandon's end are not
    /// bounded by its last renewal's window. `AUTHORITY_SIM_HOLDER_READS_UNBOUNDED=1`
    /// sets it on every configuration.
    pub holder_reads_unbounded: bool,
    /// ADR-50: the registry reads the driver hands a core go wrong, in
    /// percent per read: `(partial, late)`. A partial read drops one member
    /// and says it is incomplete (a record that vanished or did not parse);
    /// a late one is held back and delivered after the next (numbered
    /// before it). `AUTHORITY_SIM_ROSTER_FAULTS=<partial>:<late>`.
    pub roster_faults: (u64, u64),
    /// Negative control (`Config::roster_installs_partial`):
    /// `AUTHORITY_SIM_PLANT_ROSTER_SHRINK=1`.
    pub plant_roster_shrink: bool,
    /// Plan 30 §M12: every client writes in `dirs[0]` with names of its
    /// own (`<dir>/n<node>-f<i>`): a hot shared directory with no
    /// colliding names.
    pub shared_dir: bool,
    pub cross_ratio: f64,
    /// Plan 30 §M11: a writer per node writes data in its home
    /// directory then a marker in another; watchers on every node must
    /// never see a marker without its data (`marker_order`).
    pub marker_pairs: u64,
    /// Random faults may include `JoinFresh`. Off for the M10 configs: a
    /// node enrolled during an epoch is plan 30 §M10's documented gap
    /// (`flex_node_enrolled_during_an_epoch_is_the_known_gap`).
    pub join_fresh: bool,
    /// What a node that joins (`JoinFresh`) starts from, once there is a
    /// commit; `None`: from the log's first segment.
    pub join_from_commit: Option<JoinFrom>,
    /// Fix "capture under an epoch hold": after a `Create`, with this
    /// probability the client writes the file — one fresh chunk, dirty on
    /// its node until its upload pass (`chunks.rs`).
    pub chunk_writes: f64,
    /// The nodes whose clients write (`chunk_writes`); empty: every node's.
    pub chunk_write_nodes: Vec<NodeId>,
    /// Every store trims, that often (ms), each outcome ADR-88 lets it trim, with no
    /// retention left to hide a late replay. `AUTHORITY_SIM_TRIM_MS` sets it for any
    /// configuration.
    pub trim_every_ms: Option<u64>,
    /// Plan 46 M0.3 (`tloss-two-node`, the 2026-10-16 trace): the clients'
    /// workload is `Create`s of the node's names only, and after each, with
    /// this probability, the client overwrites the file as an `O_TRUNC`
    /// open and a close do (`Step::TruncCommit`: a size-only `Setattr`,
    /// then a `SetManifest`, two ops in sequence). The run ends with
    /// `history::check_trunc_commits`: each file's final size and manifest
    /// are those of its last acknowledged commit, or of an op attempted
    /// after it.
    pub trunc_commit_ratio: f64,
    /// Plan 46 M0.2: how long the simulated operator lets a hopeless held
    /// write show in `status` before `repair drop-held` (simulated ms);
    /// 20 s in every configuration but `drop-held-chain`'s.
    pub drop_held_after_ms: u64,
    /// Plan 45 follow-up: after an op, with this probability the client
    /// also links one of its names to another (`NsOp::Link`) or exchanges
    /// two (`NsOp::Exchange`), in the op's directory: hard links under
    /// every fault the configuration has (`+links`, `config_variant`).
    /// From its own generator, so a configuration without links replays
    /// exactly the schedules it had.
    pub link_ratio: f64,
    /// Plan 45 §12 O2: of the ops `link_ratio` adds, this share goes
    /// across directories: a `Link`, `Rename` or `Exchange` (a third
    /// each) between one of the client's names and a name of another
    /// directory of the workload (`/`, `dirs`, `link_dirs`), hence across
    /// a delegation boundary where one is configured. 0 (`+links-local`)
    /// keeps `+links`' schedules from before cross-directory links.
    pub cross_links: f64,
    /// Plan 45 §12 O2: directories under `/` created at setup only as the
    /// far side of cross-directory links (`cross_links`): nobody's home,
    /// never delegated. `+links` adds one to a configuration with no
    /// `dirs`, which otherwise has the root directory alone.
    pub link_dirs: Vec<String>,
    /// Chunk metered-own-rows: the metered upload hold, in ms
    /// (`ChunkWorld::hold_ms`; 0: none). A non-owner's write stays
    /// deferred on the sequencer while its chunk is held, across the
    /// other nodes' ops on the same names.
    pub upload_hold_ms: u64,
    /// How long the proof of a chunk lasts (`ChunkWorld::proof_ms`).
    pub proof_ms: u64,
    /// How long a look for it takes then (`ChunkWorld::look_ms`).
    pub look_ms: u64,
    /// M12 round 2: model the daemon's FUSE fast path — a node holding a
    /// usable lease executes its own client ops outside the core
    /// (`view::View::mutate_op_rebasable_with_rid`), asking
    /// `Meta::root_fast_path` first (`Checked`). `Off`: every op goes
    /// through the core.
    pub fast_path: FastPath,
    /// Plan 30 §M14: files `lk<i>` (in `lock_dir`, else the root)
    /// created at setup; after each op a client takes a whole-file lock on
    /// one of them with probability `lock_ratio` (`lock_shared_ratio` of
    /// them shared, `lock_nonblocking_ratio` non-blocking), performs
    /// `lock_ios` I/O steps `lock_io_ms` apart and unlocks (see
    /// `locks.rs`). Off with `lock_files: 0`.
    pub lock_files: usize,
    pub lock_ratio: f64,
    pub lock_shared_ratio: f64,
    pub lock_nonblocking_ratio: f64,
    /// Of the blocking shared lock steps of the first client of
    /// `lock_upgrader`, the share that convert their lock to exclusive in
    /// place before unlocking (`LockStep::upgrade`). One upgrading owner in
    /// the cluster: two owners that each hold a read lock and each ask for
    /// the write lock deadlock on a local file system too. 0: no draw is
    /// made, so the other configurations' schedules are unchanged.
    pub lock_upgrade_ratio: f64,
    pub lock_upgrader: Option<NodeId>,
    pub lock_ios: (u32, u32),
    /// Below twice the expiry margin, so a lapse between two I/O steps is
    /// seen before any other node can be granted.
    pub lock_io_ms: (u64, u64),
    pub lock_dir: Option<String>,
    /// overload-cascade-2: after a lock step, a client unlinks that lock
    /// file with this probability (`stress-ng`'s lock stressors unlink
    /// their files while other processes hold them open and locked).
    /// Every lock client keeps locking the inode the file had
    /// ([`super::locks::LockGhost::inos`]), as a process with the file
    /// open would; with `lock_dir` delegated, the grants on it move from
    /// the delegate to the root with the unlink.
    pub lock_unlink_ratio: f64,
    /// Plan 30 §M14's non-vacuity knob: clients perform I/O even when
    /// `fenced` says the grant lapsed (the checker must catch it).
    pub lock_ignore_fence: bool,
    /// Plan 30 §M14 (lock-to-unlock coherence): an exclusive holder
    /// writes a turn number into the lock file's mtime under its lock,
    /// and a later holder on another node, once its grant's session wait
    /// is over, must read that turn or a later one. Gaps fail the seed.
    pub lock_writes: bool,
    /// `lock_writes`: where the turn is written — a data file per lock
    /// file (`dk<i>`) in this directory (`""`: the root), a different
    /// owner's than the lock files' puts the write where only the grant's
    /// floor (the releaser's frontier) orders it before the next holder
    /// (git's refs under its `flock` turn file). `None`: the lock file.
    pub lock_data_dir: Option<String>,
    /// delegate-stream-acks: extra delay, drawn per message in this range
    /// (ms), on every `DelegateStreamAck` and `DelegRenewed` — a root
    /// whose core answers a delegate's batches and renewals late, past
    /// the delegate's request timeout (`stress-ng-fs-nodes`). `(0, 0)`:
    /// none.
    pub deleg_answer_delay: (u64, u64),
    /// A delegate's answer to the root's request to release its subtrees (the
    /// batch that hands the lock grants back) takes this much longer: a recall
    /// is in flight for at least that long. 0: none.
    pub release_answer_delay_ms: u64,
    /// The seal gap's witness: every `SealTail` a claimant sends is held
    /// back this long, so a renewal of the holder that lands after the
    /// claimant's lease read lands before the seal. (Test only; the
    /// environment's `AUTHORITY_SIM_SEAL_AFTER_READ_MS` sets it when this is
    /// 0.)
    pub seal_after_read_ms: u64,
    /// Plan 43 C7b: every forwarded op (`MutateRequest`) that carries a lock
    /// token and is sent to this node is delayed by an extra seeded `(lo,
    /// hi)` ms: an op that leaves its sender inside the window of the lock
    /// grants it carries and reaches its executor after the owner's outwait.
    pub request_delay_to: Option<(NodeId, (u64, u64))>,
    /// F1's non-vacuity knob: `false` switches the fencing-token check at
    /// the write off on every node (`LockTables::set_tag_check_at_write_for_tests`),
    /// which is the code before it — a write that waited for the writer
    /// lock past its grant's end lands.
    pub tag_check_at_write: bool,
    /// F1: a turn whose write was *acknowledged* (`Accepted`) is never
    /// excused as an unacknowledged late landing when a later holder reads
    /// an older turn than the newest acknowledged one — the application
    /// was told its write under the lock succeeded (the lock's lost
    /// update). The client counts its turn acknowledged only while its
    /// grant was honoured, which a write held past its grant's end is
    /// not.
    pub strict_lock_turns: bool,
    /// F1's other non-vacuity knob: `false` makes every node's
    /// `Meta::settle_tagged_writes` wait for nothing (the code before it):
    /// a position is reported while a tagged write that passed its check
    /// is still committing.
    pub settle_tagged_writes: bool,
    /// `false` makes a delegate's release cut wait for nothing
    /// (`Meta::settle_tagged_writes_at_release`), whatever
    /// `settle_tagged_writes` says: a must-fail control only.
    pub settle_tagged_writes_at_release: bool,
    /// How long a lock client waits for its turn write's answer before it
    /// leaves it in doubt (`None`: 3 s, 30 s under `strict_lock_turns`).
    pub lock_write_wait_ms: Option<u64>,
    /// A lock client asks again, under the same rid and token, for a turn write
    /// that ended in doubt.
    pub lock_ask_again: bool,
    /// Where the holder's off-core heartbeat runs ([`HolderBeats`]).
    pub holder_beats: HolderBeats,
    /// Plan 43 C7-F F-a (review F3): nodes whose clients only read (the
    /// names their ops would have touched), so a node cut off from the
    /// others (`FaultKind::IsolateReader`) goes on reading from its
    /// delegation instead of blocking on a write.
    pub reader_nodes: Vec<NodeId>,
    /// Plan 43 C7-F F-a (review F3): `(node, start_ms, ops)`: that node's
    /// clients start after `start_ms` and run only the first `ops` of the
    /// `ops_per_client` they would have (the draws stay the same), so one
    /// node can write early and another late.
    pub client_plan: Vec<(NodeId, u64, usize)>,
    /// Plan 46 M1.3 step 8 (ADR-56): `(node, start_ms, end_ms)`: that node's
    /// clients write only inside these windows of the run (they sleep until a
    /// window opens and skip what is left of it once it closes), at a
    /// steady pace; with `shared_dir` the writers of different windows
    /// alternate in one subtree. A node with no window writes as before.
    pub writer_phases: Vec<(NodeId, u64, u64)>,
    /// ADR-56 (`one_off_no_handover`): nodes whose writes in the shared
    /// subtree are one-offs; the root must never ask for a handover to one.
    pub one_off_nodes: Vec<NodeId>,
    /// ADR-56 (`sticky-handover-busy`): `(node, start_ms, end_ms, pace_ms)`:
    /// that node's clients write in the window at their own pace, a trickle
    /// beside the other writers (as `writer_phases`, with a pace of its own).
    pub trickle: Vec<(NodeId, u64, u64, u64)>,
    /// ADR-56 (`Config::emulated_inflight_ms`): an own op of a holder counts as
    /// in flight in its subtree for this many ms after it ran, as the engine's
    /// fast-path sample would report; `handover_inflight` judges a handover
    /// release made inside it. `0`: none.
    pub fast_inflight_ms: u64,
    /// Negative control (`Config::handover_ignores_inflight`, ADR-56): the holder
    /// releases without looking at its ops in flight; `handover_inflight` must
    /// fail the run. `AUTHORITY_SIM_HANDOVER_IGNORES_INFLIGHT=1` sets it on every
    /// configuration.
    pub handover_ignores_inflight: bool,
    /// Plan 43 C7-F F-a0 L3: only the clients of these nodes take locks
    /// (`lock_ratio`); empty: every node's do. A node whose clients take
    /// none sends its tenure no lock request, which would mark its lease
    /// (`ensure_granting_marked`) whatever the grace says.
    pub lock_nodes: Vec<NodeId>,
    /// Every holder stays alive: a seal, a backup takeover or an
    /// `ack=s3` fast takeover fails the seed (the runtime-lag
    /// configurations: lag is latency, not death).
    pub live_holder: bool,
    /// Every beat of the off-core heartbeat is lost on the bus (its lane
    /// broken while appends get through): a backup never learns the
    /// holder's lease expiry from a beat.
    pub beats_lost: bool,
    /// After a runtime lag, the timers go to the core before what the
    /// node's P2P handlers stamped meanwhile (the order a driver that
    /// wakes for its timer before the handlers run would see). Off, the
    /// daemon's usual order: the handlers' stamps first
    /// (`Driver::hand_heard`), as unnumbered beats.
    pub timers_first_after_lag: bool,
    /// The driver before it handed the core its own pauses and stuck steps
    /// as lapses (`Event::OwnLag`, the daemon's lag probe and long-step
    /// hand-off): a holder that wakes from one takes its backups' queued
    /// acknowledgements for silence and removes them. For a pin whose
    /// scenario is such a removal.
    pub own_lapses_unreported: bool,
    /// Plan 43 C7-F F-a's negative control: every numbered beat's arrival
    /// stamp is replaced by its credit, `min(at, sent + M)` (what the seal
    /// watch counts: an instant of the *holder's* clock), before the core
    /// sees it, so the cap of a fast takeover's floor is computed from the
    /// credit. A holder whose clock is behind the successor's by more than
    /// M then ends the successor's floor early: this must fail
    /// `fast-takeover-skewed-successor`.
    pub beats_credited: bool,
    /// The numbered beats sent to a node while its runtime lags are lost
    /// (the daemon's shape when the holder's beat runtime closes the
    /// liveness lane to a frozen peer and re-dials it: what it sent
    /// meanwhile never arrives, and the backup's lapse is followed by
    /// silence, not by a backlog of beats). Appends, which the sync lane
    /// carries, are queued and stamped at the lapse's end as before.
    pub beats_lost_in_lag: bool,
    /// Negative control of the I1 oracle's RootGroup-by-epoch arm (plan 43
    /// §4, maintainer 2026-11-14; variant `+acks-unpersisted`): a backup
    /// acknowledged rows it never persisted, and finds out when a claimant
    /// seals it: a member other than the epoch's holder answers the seal
    /// with nothing and loses its tail and member copy of the epoch, so the
    /// successor re-ships none of them. Never on in a configuration: the
    /// oracle must refuse the answers that rest on those acks once the lease
    /// moved past the epoch.
    pub backup_acks_unpersisted: bool,
    /// Negative control of that arm's end-of-run obligation (variant
    /// `+copies-lost-after-judged`): once the arm judged an answer committed
    /// by epoch `e`'s group, the answerer and every backup of that group lose
    /// their tails and member copies through `e`, as a disk loss after the
    /// judgement would. Never on in a configuration: a row not yet re-shipped
    /// then never reaches the archive, and the obligation must say so.
    pub copies_lost_after_judged: bool,
    /// No holder drops a backup for want of acknowledgements
    /// (`backup_ack_timeouts`): lag costs no reconfiguration either. A
    /// candidate that has answered counts as a backup here; one that had
    /// answered nothing yet is only reported
    /// (`backup_candidates_unanswered`): nothing was lost with it. Nor
    /// does a holder stay without a listed backup, while a peer could be
    /// one, for longer than a bring-up that lag spoils once
    /// ([`backup_gap_bound_ms`]).
    pub keeps_backups: bool,
    /// Negative control of that bound: the acknowledgements of a node not
    /// listed as a backup never reach the holder, so no candidate is ever
    /// listed.
    pub lose_candidate_acks: bool,
    /// The off-core delegation renewal lane is modelled (a delegate's
    /// driver stuck in a step has its renewals sent for it,
    /// `deleg_lane_loop`). `false` is the code before it, the non-vacuity
    /// knob of the core-stall configurations.
    pub deleg_lane: bool,
    /// The daemon's roster refresh period (5 s there), and it fails while
    /// the node's S3 is cut. 0 (the default): the roster is re-read with
    /// every directory snapshot, so it never lags the links. Otherwise it
    /// is read at start and then only every `roster_refresh_ms` while S3
    /// is reachable: a node that joins in between is linked and not on the
    /// holder's roster (`epoch-holder-retired`).
    pub roster_refresh_ms: u64,
    /// Plan 41 R2: the root's P2P service answers a delegation renewal off
    /// its stuck core (`deleg_lane::answer_root`, in the bus tap of
    /// `node.rs`). `false` is the code before it, the non-vacuity knob of
    /// the root-stall configurations (`delegated-core-stall-root-unlaned`).
    pub deleg_root_lane: bool,
    /// Plan 41 D3: a root refused for stale liveness reads its lease object
    /// off the core (`root_probe`, the bus tap of `node.rs`). `false` is the
    /// code before it: the fail-before of the backed-root configurations
    /// (`delegated-core-stall-root-backup-unprobed`).
    pub deleg_root_probe: bool,
    /// Test-only non-vacuity of the probe (never set by the daemon).
    pub root_probe_mutant: ProbeMutant,
    /// Plan 41 L2: the lock renewal lane (`lock_lane_loop`) renews each
    /// node's grants beside its core, from the certificate the core
    /// publishes. `false` is the code before it: the fail-before of the
    /// core-stall configurations (`locks-core-stall`).
    pub lock_lane: bool,
    /// How the lock lane's task waits (plan 41 item 7): the daemon's
    /// sleeping loop (`Sleeping`, the default), or the fixed tick it had
    /// before (`Fixed`, `forward_timeout / 4` clamped to 50..250 ms), which
    /// the control tests whose seeds were tuned to that schedule pin.
    /// `AUTHORITY_SIM_LANE_LOOP=fixed` flips the default.
    pub lane_loop: LaneLoopKind,
    /// Test-only non-vacuity: the lock lane ignores a fast tenure's
    /// freshness rule (`locks-core-stall-backup-unfresh` must find a
    /// violation).
    pub lock_lane_ignores_freshness: bool,
    /// Test-only non-vacuity: the node never answers `Control::LockIdle`
    /// (the oracle's bound on it must still find that on a running node).
    pub swallow_lock_idle: bool,
    /// Test-only non-vacuity: the lock client does not re-check its fence
    /// after the watermark wait before it enters.
    pub skip_fence_recheck: bool,
    /// Test-only forced schedule: a lock client's read-only turn waits this
    /// long (sim ms) after its grant before it reads, as a watermark wait
    /// that outlasts its grant does (counted as a position wait that timed
    /// out), so the grant lapses meanwhile and another node's critical
    /// section runs. 0: off.
    pub lock_turn_delay_ms: u64,
    /// Test-only non-vacuity: a recall does not close the slot of its
    /// generation (the transition R1's rule 2 requires), so a renewal
    /// answered off the core after the recall began extends the window
    /// the recall outwaits (`delegated-core-stall-root-recall`).
    pub skip_close_on_recall: bool,
    /// Plan 43 C0, I1 `acked_implies_committed`: an answer that no class
    /// of the plan's §4 covers (judged at its emission, `oracle.rs`) fails
    /// the run. Always counted (`Report::uncommitted_acks`); the flag only
    /// decides failure. Default off until C2 makes it hold everywhere.
    pub strict_commit: bool,
    /// Plan 46 M1.1 step 7: a delegated configuration runs `strict_commit`
    /// by default ([`SimConfig::is_delegated`]); this is the documented
    /// exception ([`SimConfig::strict_commit_exemption`]). The reason names the plan item that closes the
    /// configuration's I1 (the release suite stays at 0 failed while it
    /// stands); the exception is removed with that item. A sweep's
    /// `+commit` still makes the configuration strict.
    pub strict_commit_exempt: Option<&'static str>,
    /// I2 `one_identity_per_op`: a rid queued for execution on two nodes at
    /// once (b), or answered under a group class yet not completed
    /// verbatim in the log (c), fails the run.
    pub strict_identity: bool,
    /// Plan 46 M1.2 step 3: I2c (verbatim) and `member_copies_drained` fail
    /// the run, as under `strict_durability`, without the rest of it. On by
    /// default since step 16.
    pub strict_verbatim: bool,
    /// Plan 46 M1.2 step 3: whether a row acknowledged past its stream's cut
    /// fails the run (`cut.rs`). `Strict` by default since step 16.
    pub cut_mode: super::cut::CutMode,
    /// I4 `unacked_fails_never_lands_late`: an op answered in doubt that
    /// lands in the log after an op its node invoked later fails the run.
    pub strict_settle: bool,
    /// Plan 46 M0.3, I4 strict: an unsettled `EIO` (the client was told in
    /// doubt after its settle went unanswered) is allowed only for an
    /// isolated requester, one that could reach no sequencer for the op
    /// during its whole settle window (`reach.rs` classifies each from the
    /// run's network and fault history). Every other one fails the run.
    /// Always counted (`Report::unsettled_isolated`, `unsettled_violations`).
    pub strict_unsettled: bool,
    /// I5 `speculation_only_lone`: an answered op rolled back whose answer
    /// was not of class Lone fails the run (`strict_durability` turns it
    /// on from C1).
    pub strict_lone: bool,
    /// I6 `no_ttl_claim_of_a_live_lease` (plan 43 C7b): a lease CAS that
    /// takes another node's unreleased, unfenced lease without a permit
    /// while the old holder's own process still honours it (its
    /// `holder_expires_ms` less its margin, on its honour clock) fails the
    /// run. Always counted (`Report::lease_ttl_claims`,
    /// `lease_live_claims`); the flag only decides failure. On (the default)
    /// since the observation rule (plan 43 C7b, commit 3).
    pub strict_lease_claims: bool,
    /// Negative control: the stub that answered every `RebuildReplica`
    /// with `ok: false` (the sim's rebuild before plan 43 C0).
    pub rebuild_stub: bool,
    /// Test-only (`c0_i1_catches_a_planted_ungated_fast_path`): the sim's
    /// fast path ignores `Core::ack_gated`, so a holder answers its own op
    /// from its local disk while a backup is committed.
    pub plant_ungated_fast_path: bool,
    /// Test-only (`a_lost_chunk_is_named_by_no_segment`,
    /// `drop_held_chain_backed_regression_seeds`): no node checks at a ship that S3 has the
    /// chunks.
    pub plant_no_ship_gate: bool,
    /// Check every change of a node's refusal set against a read of the
    /// whole journal (costs that read per change; on in debug builds).
    pub refusal_crosscheck: bool,
    /// Test-only: nodes publish `admits` without the release fence
    /// (`NodeEnv::plant_release_admits`).
    pub plant_release_admits: bool,
    /// Negative control for the causal-cut oracle: delegates do not wait for
    /// an op's deps (`Config::skip_deleg_dep_wait`), so one executes ahead
    /// of its cause and the root that is current refuses its batch.
    pub skip_deleg_dep_wait: bool,
    /// Negative control for ADR-55's append rule: a stream op runs on a row
    /// its node only appended (`Meta::set_append_rule_off_for_tests`).
    pub ignore_unshipped_appends: bool,
    /// ADR-69: the number of delegation streams past which a position's
    /// table overflows (`constellation_meta::set_deps_cap_for_sim`; 8, the
    /// production cap, unless a sim lowers it so its two or three
    /// delegates reach the nine-generation case).
    pub deps_cap: usize,
    /// Negative control for the deps overflow hold
    /// (`Config::skip_deps_overflow_hold`): with a lowered `deps_cap` the
    /// causal-cut oracle must fail.
    pub skip_deps_overflow_hold: bool,
    /// Plan 43 C1-3 (§5.8, Q1): the operator abandons the group a claim has
    /// waited for this long (simulated ms), as `constellation repair
    /// abandon --epoch E` does (`Control::Abandon` on the node
    /// that waits); C2e: and the group of a delegation generation the root
    /// cannot end (`--gen G`, on the root). `None`: nobody does; a claim or a
    /// generation whose group is gone for good then ends the run
    /// `waiting_for_group`.
    pub abandon_after_ms: Option<u64>,
    /// Plan 43 C2e: the run is not quiescent while the root has a generation
    /// whose delegate is dead and which has neither ended nor been found
    /// waiting for its group (`delegation.gens[].waiting_for_group`; with an
    /// operator, `abandon_after_ms`, until it has ended): the settle lasts
    /// until the root has decided.
    pub await_dead_delegates: bool,
    /// Test-only (`c1_the_claim_check_catches_a_planted_commit_claim`): the
    /// sim's fast path claims `RootGroup` for a row that waited for nothing
    /// (a lone one).
    pub plant_claim_root_group_on_lone: bool,
    /// ADR-87: the oracles of what another node is told is final
    /// (`I1r`, `acked_in_log`, `acked_never_replayed`, `positions_name_log_rows`)
    /// are counted, not strict: the `barrier-forwarded` variant that runs a
    /// sticky holder under the negative control `ns_remote_final` (which
    /// answers a peer from its journal on purpose) judges the barrier alone.
    pub peer_answer_oracles_report_only: bool,
}

/// See `SimConfig::fast_path`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FastPath {
    #[default]
    Off,
    Checked,
    /// The admission skipped: the negative control.
    Unchecked,
}

/// Core tunables scaled down for simulation (seconds, not minutes).
/// How long (simulated) the operator tries an abandon the root answers "cannot
/// end now" / "try again" before the seed fails with the last answer.
pub const OPERATOR_RETRY_CAP_MS: u64 = 30_000;

/// Whether the operator tries again: the first refusal was less than the cap ago.
pub fn operator_retries(first_refusal_ms: u64, now_ms: u64) -> bool {
    now_ms.saturating_sub(first_refusal_ms) < OPERATOR_RETRY_CAP_MS
}

pub fn sim_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = Config::defaults(node_id, incarnation);
    // ADR-58 C3's negative control.
    c.lost_chunk_label_always = std::env::var_os("AUTHORITY_SIM_LOST_CHUNK_LABEL_ALWAYS").is_some();
    c.ttl_ms = 6_000;
    c.expiry_margin_ms = 500;
    c.idle_release_ms = 3_000;
    c.dwell_ms = 1_500;
    c.wanted_grace_ms = 1_500;
    c.handoff_pause_ms = 800;
    c.forward_timeout_ms = 400;
    c.forward_retries = 3;
    c.forward_backoff_ms = 150;
    // (The client deadline is twice the lease TTL and the settle window a
    // quarter of it, as production's: `Deadlines`. 12 s and 3 s here.)
    c.acquire_retry_min_ms = 50;
    c.acquire_retry_max_ms = 1_000;
    c.handoff_request_timeout_ms = 2_000;
    c.sync_interval_ms = 150;
    c.idle_max_ms = 2_000;
    c.tail_width = 8;
    c.publish_every = 4;
    c.publish_idle_ms = 5_000;
    c.replay_drain_ms = 200;
    c.replay_lease_fallback_ms = 5_000;
    c.held_tail_staleness_ms = 2_000;
    c.atime_ship_max_delay_ms = 60_000;
    c.inbox_warm_max_ms = 1_000;
    c.inbox_cold_max_ms = 2_000;
    c.inbox_hot_ms = 20;
    c.inbox_recheck_ms = 300;
    c.inbox_deadline_ms = 8_000;
    c.inbox_p2p_grace_ms = 600;
    c.escalate_window_ms = 4_000;
    // (`escalate_ops` / `escalate_wait_ms`: the production defaults,
    // `Config::defaults`, one source of truth.)
    c.escalate_retry_ms = 800;
    c.stream_heartbeat_ms = 300;
    c.stream_timeout_ms = 1_000;
    c.stream_backstop_ms = 2_000;
    c.stream_ring_segments = 16;
    c.stream_buffer_segments = 32;
    c.stream_retry_min_ms = 150;
    c.stream_retry_max_ms = 2_000;
    // Plan 30 §M14: a lock grant lives 1.5 s (renewed every 750 ms); the
    // expiry margin (500 ms) stays below half of it.
    c.lock_ttl_ms = 1_500;
    // s4fence: a non-stealable holder runs a peer's forward for `w - m`
    // (2.5 s here) after a renewal the root answered, so it renews at least
    // every second.
    c.ns_renew_period_ms = 1_000;
    c.lock_cache_idle_ms = 15_000;
    // Plan 30 §M11 phase 2b: the placement is opted into per configuration
    // (`placement_core_config`); the 2a configurations are what they were.
    c.placement = false;
    c
}

/// The M13 configuration: P2P off, every non-holder write through the
/// holder's S3 inbox, escalation on sustained demand.
pub fn inbox_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = sim_core_config(node_id, incarnation);
    c.p2p = false;
    c
}

/// Plan 30 §M9: the backup configuration. The bus's default RTT (twice
/// the max delay: 30 ms) is within the budget, so a LAN backup is chosen;
/// the seal/takeover, ack-timeout and heartbeat clocks are scaled like
/// the rest (the lease TTL is 6 s here).
pub fn backup_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = sim_core_config(node_id, incarnation);
    c.backup_rtt_budget_ms = 50;
    c.backup_takeover_ms = 1_000;
    c.backup_ack_timeout_ms = 600;
    c.backup_heartbeat_ms = 200;
    c.backup_stable_ms = 200;
    c.backup_reconfig_min_ms = 500;
    c
}

/// `chaos-soak-4` seed 42 (`wf293`): the backup configuration with a
/// longer pre-S3 stream hold-off, so a forward's reply (sent the moment
/// its row is backup-acknowledged) often overtakes the stream frame that
/// carries the rows before it (held for the hold-off): streamed
/// transactions then arrive under live shadows and hints.
pub fn backup_hot_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = backup_core_config(node_id, incarnation);
    c.stream_ahead_holdoff_ms = 30;
    c
}

/// The placement on over the backup configuration (the root and every
/// delegate stream ahead of S3), with the `backup-hot` hold-off.
pub fn placement_backup_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = placement_core_config(node_id, incarnation);
    let b = backup_hot_core_config(node_id, incarnation);
    c.backup_rtt_budget_ms = b.backup_rtt_budget_ms;
    c.backup_takeover_ms = b.backup_takeover_ms;
    c.backup_ack_timeout_ms = b.backup_ack_timeout_ms;
    c.backup_heartbeat_ms = b.backup_heartbeat_ms;
    c.backup_stable_ms = b.backup_stable_ms;
    c.backup_reconfig_min_ms = b.backup_reconfig_min_ms;
    c.stream_ahead_holdoff_ms = b.stream_ahead_holdoff_ms;
    c
}

/// Plan 30 §M11 phase 2b: the placement on, with thresholds a short
/// workload reaches (a 2 s window, 6 ops, a 1.5 s dwell, a 1 s
/// cool-down).
pub fn placement_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = sim_core_config(node_id, incarnation);
    c.placement = true;
    c.placement_window_ms = 2_000;
    c.placement_min_ops = 6;
    c.placement_dwell_ms = 6_000;
    c.placement_cooldown_ms = 1_000;
    // Plan 46 M1.3 step 7: the far test scaled to the short workload.
    c.placement_sticky = true;
    // ADR-55: the root takes its own sticky grants (`AUTHORITY_SIM_ROOT_STICKY=off`
    // is the comparison run of a failing seed against the parent's behaviour).
    c.placement_root_sticky = std::env::var("AUTHORITY_SIM_ROOT_STICKY").as_deref() != Ok("off");
    c.placement_far_rtt_ms = 20;
    c.placement_far_dwell_ms = 1_000;
    // Plan 46 M1.3 step 8 (ADR-56): the handover's tenure and grace scaled to
    // the short workload (production: 30 s and 5 s).
    c.handover_min_tenure_ms = 3_000;
    c.handover_grace_ms = 500;
    c
}

/// Plan 30 §M11 phase 2b: delegates with backups (M9's backup
/// configuration: the bus RTT is in budget, so every delegate picks one).
pub fn deleg_backup_core_config(node_id: NodeId, incarnation: u32) -> Config {
    backup_core_config(node_id, incarnation)
}

/// The backup configuration with at most one backed generation per node
/// (`delegation_backed_gens_max`): `delegated-two-dirs-one-backed`.
pub fn deleg_one_backed_gen_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = deleg_backup_core_config(node_id, incarnation);
    c.delegation_backed_gens_max = 1;
    c
}

/// Plan 30 §M9: `ack=s3` — no backups, every acknowledgement waits for
/// the segment, fast takeover on holder silence.
pub fn ack_s3_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = backup_core_config(node_id, incarnation);
    c.ack_s3 = true;
    c
}

/// Plan 30 §M10: flexible-quorum continuation epochs with `f = 1`
/// (the promise TTL a quarter of the 6 s lease; P2P requests for
/// promises answered within 400 ms).
pub fn flex_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = sim_core_config(node_id, incarnation);
    c.epoch_slack = 1;
    c.promise_ttl_ms = c.ttl_ms / 4;
    c.promise_wait_ms = 400;
    c.promise_watch_ms = 1_000;
    c
}

/// Plan 30 §M10 with M9's backups in budget: the claim rule decides
/// whether the epoch carries the holder's `Backup` lease (its backup a
/// member), and an epoch hold acknowledges locally.
pub fn flex_backup_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let b = backup_core_config(node_id, incarnation);
    let mut c = flex_core_config(node_id, incarnation);
    c.backup_rtt_budget_ms = b.backup_rtt_budget_ms;
    c.backup_takeover_ms = b.backup_takeover_ms;
    c.backup_ack_timeout_ms = b.backup_ack_timeout_ms;
    c.backup_heartbeat_ms = b.backup_heartbeat_ms;
    c.backup_stable_ms = b.backup_stable_ms;
    c.backup_reconfig_min_ms = b.backup_reconfig_min_ms;
    c
}

/// The same with the takeover's promise check off (the non-vacuity knob).
pub fn flex_unchecked_core_config(node_id: NodeId, incarnation: u32) -> Config {
    let mut c = flex_core_config(node_id, incarnation);
    c.takeover_promise_check = false;
    c
}

impl SimConfig {
    /// A configuration with delegations: scheduled ones, or the placement engine
    /// that makes them.
    pub fn is_delegated(&self) -> bool {
        !self.delegations.is_empty()
            || !self.sticky_delegations.is_empty()
            || (self.core)(1, 0).placement
    }

    /// The documented reason this configuration does not run `strict_commit`
    /// by default, or `None`.
    pub fn strict_commit_exemption(&self) -> Option<&'static str> {
        self.strict_commit_exempt
    }
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            deadline_waivers: &[],
            nodes: 3,
            clients_per_node: 2,
            ops_per_client: 6,
            names: 4,
            s3_latency: (5, 40),
            probe_reads: super::store::SlowReads::default(),
            lease_reads: super::store::SlowReads::default(),
            check_probe_dating: false,
            p2p_delay: (1, 15),
            p2p_drop: 0.0,
            lock_mirror_drop: 0.0,
            lock_mirror_drop_from_ms: 0,
            epoch_hold_answer_lost: false,
            random_faults: 2,
            faults: Vec::new(),
            settle_ms: 90_000,
            core: Arc::new(sim_core_config),
            panic_after_events: None,
            fast_path: FastPath::Off,
            read_ratio: 0.0,
            session_wait: true,
            session_wait_ms: 2_000,
            stream_faults: StreamFaults::default(),
            strict: false,
            clock_skew_ms: 0,
            clock_offsets: Vec::new(),
            rate_budget_ppm: 1_000,
            clock_faults: true,
            clock_mix_offsets: true,
            clock_mix_step_ms: 10_000,
            node_rates: Vec::new(),
            wall_follows_rate: false,
            suspend_accounting_short_ms: 0,
            strict_durability: false,
            rtts: Vec::new(),
            epoch_slack: 0,
            join_fresh: true,
            chunk_writes: 0.0,
            chunk_write_nodes: Vec::new(),
            trim_every_ms: None,
            trunc_commit_ratio: 0.0,
            drop_held_after_ms: 20_000,
            link_ratio: 0.0,
            cross_links: 0.0,
            link_dirs: Vec::new(),
            upload_hold_ms: 0,
            proof_ms: 0,
            look_ms: 0,
            dirs: Vec::new(),
            delegations: Vec::new(),
            serial_delegations: false,
            designations: Vec::new(),
            sticky_delegations: Vec::new(),
            ttl_reclaims_sticky: std::env::var_os("AUTHORITY_SIM_TTL_RECLAIMS_STICKY")
                .is_some_and(|v| v == "1"),
            placement_recalls_sticky: std::env::var_os("AUTHORITY_SIM_PLACEMENT_RECALLS_STICKY")
                .is_some_and(|v| v == "1"),
            root_sticky_on_slash: std::env::var_os("AUTHORITY_SIM_ROOT_STICKY_ON_SLASH")
                .is_some_and(|v| v == "1"),
            deposed_root_strands_own_stream: std::env::var_os(
                "AUTHORITY_SIM_DEPOSED_ROOT_STRANDS_OWN_STREAM",
            )
            .is_some_and(|v| v == "1"),
            root_executes_under_own_grant: std::env::var_os(
                "AUTHORITY_SIM_ROOT_EXECUTES_UNDER_OWN_GRANT",
            )
            .is_some_and(|v| v == "1"),
            own_stream_honours_on_record: std::env::var_os(
                "AUTHORITY_SIM_OWN_STREAM_HONOURS_ON_RECORD",
            )
            .is_some_and(|v| v == "1"),
            echo_scope_before_adr88: std::env::var_os("AUTHORITY_SIM_ECHO_SCOPE_BEFORE_ADR88")
                .is_some_and(|v| v == "1"),
            handover_ends_sticky: std::env::var_os("AUTHORITY_SIM_HANDOVER_ENDS_STICKY")
                .is_some_and(|v| v == "1"),
            handover_ignores_tenure: std::env::var_os("AUTHORITY_SIM_HANDOVER_IGNORES_TENURE")
                .is_some_and(|v| v == "1"),
            handover_grants_before_release: std::env::var_os(
                "AUTHORITY_SIM_HANDOVER_GRANTS_BEFORE_RELEASE",
            )
            .is_some_and(|v| v == "1"),
            kept_fetch_skipped: std::env::var_os("AUTHORITY_SIM_KEPT_FETCH_SKIPPED")
                .is_some_and(|v| v == "1"),
            parent_taint_conservative: std::env::var_os("AUTHORITY_SIM_PARENT_TAINT_CONSERVATIVE")
                .is_some_and(|v| v == "1"),
            restart_skips_write_quarantine: std::env::var_os(
                "AUTHORITY_SIM_RESTART_SKIPS_WRITE_QUARANTINE",
            )
            .is_some_and(|v| v == "1"),
            first_start_unsettled: std::env::var_os("AUTHORITY_SIM_FIRST_START_UNSETTLED")
                .is_some_and(|v| v == "1"),
            holder_releases_before_drain: std::env::var_os(
                "AUTHORITY_SIM_HOLDER_RELEASES_BEFORE_DRAIN",
            )
            .is_some_and(|v| v == "1"),
            journal_read_fault_ppm: std::env::var("AUTHORITY_SIM_JOURNAL_READ_FAULT")
                .ok()
                .and_then(|v| v.parse::<f64>().ok())
                .map_or(0, |p| (p.clamp(0.0, 1.0) * 1_000_000.0) as u32),
            // `AUTHORITY_SIM_REFUSAL_CROSSCHECK=1`: check every change of a node's
            // refusal set against a read of the whole journal (release sweeps).
            refusal_crosscheck: cfg!(debug_assertions)
                || std::env::var_os("AUTHORITY_SIM_REFUSAL_CROSSCHECK").is_some_and(|v| v == "1"),
            claim_ends_silently: std::env::var_os("AUTHORITY_SIM_CLAIM_ENDS_SILENTLY")
                .is_some_and(|v| v == "1"),
            no_release_cut: std::env::var_os("AUTHORITY_SIM_NO_RELEASE_CUT")
                .is_some_and(|v| v == "1"),
            cut_row_withheld: std::env::var_os("AUTHORITY_SIM_CUT_ROW_WITHHELD")
                .is_some_and(|v| v == "1"),
            root_ignores_cut: std::env::var_os("AUTHORITY_SIM_ROOT_IGNORES_CUT")
                .is_some_and(|v| v == "1"),
            leave_keeps_grants: std::env::var_os("AUTHORITY_SIM_LEAVE_KEEPS_GRANTS")
                .is_some_and(|v| v == "1"),
            retire_delay_ms: std::env::var("AUTHORITY_SIM_RETIRE_DELAY_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            leave_suspend_ms: std::env::var("AUTHORITY_SIM_LEAVE_SUSPEND_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            leave_asks_any: std::env::var_os("AUTHORITY_SIM_LEAVE_ASKS_ANY")
                .is_some_and(|v| v == "1"),
            fence_accepts_unrouted: std::env::var_os("AUTHORITY_SIM_FENCE_ACCEPTS_UNROUTED")
                .is_some_and(|v| v == "1"),
            holder_runs_inbox_ever: std::env::var_os("AUTHORITY_SIM_HOLDER_RUNS_INBOX_EVER")
                .is_some_and(|v| v == "1"),
            root_ignores_touched: std::env::var_os("AUTHORITY_SIM_ROOT_IGNORES_TOUCHED")
                .is_some_and(|v| v == "1"),
            inbox_ignores_touched: std::env::var_os("AUTHORITY_SIM_INBOX_IGNORES_TOUCHED")
                .is_some_and(|v| v == "1"),
            readopt_off: std::env::var_os("AUTHORITY_SIM_READOPT_OFF").is_some_and(|v| v == "1"),
            inbox_reads: super::store::SlowReads::default(),
            partial_release_ends_stream: std::env::var_os(
                "AUTHORITY_SIM_PARTIAL_RELEASE_ENDS_STREAM",
            )
            .is_some_and(|v| v == "1"),
            // `AUTHORITY_SIM_STICKY_IDLE_MS=<ms>` turns the core's idle release on in
            // any configuration (plan 46 M1.3 step 6; about 1200 in sim time).
            sticky_idle_ms: std::env::var("AUTHORITY_SIM_STICKY_IDLE_MS")
                .ok()
                .and_then(|v| v.parse().ok()),
            idle_gaps: false,
            joiner_client: None,
            abandon_skips_read_recall: std::env::var_os("AUTHORITY_SIM_ABANDON_SKIPS_READ_RECALL")
                .is_some_and(|v| v == "1"),
            holder_reads_unbounded: std::env::var_os("AUTHORITY_SIM_HOLDER_READS_UNBOUNDED")
                .is_some_and(|v| v == "1"),
            roster_faults: std::env::var("AUTHORITY_SIM_ROSTER_FAULTS")
                .ok()
                .and_then(|v| {
                    let (a, b) = v.split_once(':')?;
                    Some((a.parse().ok()?, b.parse().ok()?))
                })
                .unwrap_or((0, 0)),
            plant_roster_shrink: std::env::var_os("AUTHORITY_SIM_PLANT_ROSTER_SHRINK")
                .is_some_and(|v| v == "1"),
            shared_dir: false,
            cross_ratio: 0.0,
            marker_pairs: 0,
            lock_files: 0,
            lock_ratio: 0.0,
            lock_shared_ratio: 0.25,
            lock_nonblocking_ratio: 0.1,
            lock_upgrade_ratio: 0.0,
            lock_upgrader: None,
            lock_ios: (2, 6),
            lock_io_ms: (5, 60),
            lock_dir: None,
            lock_unlink_ratio: 0.0,
            lock_ignore_fence: false,
            lock_writes: false,
            lock_data_dir: None,
            deleg_answer_delay: (0, 0),
            release_answer_delay_ms: 0,
            seal_after_read_ms: 0,
            request_delay_to: None,
            tag_check_at_write: true,
            strict_lock_turns: false,
            settle_tagged_writes: true,
            settle_tagged_writes_at_release: true,
            lock_write_wait_ms: None,
            lock_ask_again: false,
            holder_beats: HolderBeats::Off,
            reader_nodes: Vec::new(),
            client_plan: Vec::new(),
            writer_phases: Vec::new(),
            one_off_nodes: Vec::new(),
            trickle: Vec::new(),
            fast_inflight_ms: 0,
            handover_ignores_inflight: std::env::var_os("AUTHORITY_SIM_HANDOVER_IGNORES_INFLIGHT")
                .is_some_and(|v| v == "1"),
            lock_nodes: Vec::new(),
            live_holder: false,
            beats_lost: false,
            timers_first_after_lag: false,
            own_lapses_unreported: false,
            beats_credited: false,
            beats_lost_in_lag: false,
            backup_acks_unpersisted: false,
            copies_lost_after_judged: false,
            keeps_backups: false,
            lose_candidate_acks: false,
            deleg_lane: true,
            roster_refresh_ms: 0,
            deleg_root_lane: true,
            deleg_root_probe: true,
            root_probe_mutant: ProbeMutant::None,
            // `AUTHORITY_SIM_NO_LOCK_LANE=1`: the code without the lock lane.
            lock_lane: std::env::var_os("AUTHORITY_SIM_NO_LOCK_LANE").is_none(),
            lane_loop: if std::env::var("AUTHORITY_SIM_LANE_LOOP").as_deref() == Ok("fixed") {
                LaneLoopKind::Fixed
            } else {
                LaneLoopKind::Sleeping
            },
            lock_lane_ignores_freshness: false,
            swallow_lock_idle: false,
            skip_fence_recheck: false,
            lock_turn_delay_ms: 0,
            skip_close_on_recall: false,
            strict_commit: false,
            strict_commit_exempt: None,
            strict_identity: false,
            strict_verbatim: true,
            cut_mode: super::cut::CutMode::default(),
            strict_settle: false,
            strict_unsettled: false,
            strict_lone: false,
            strict_lease_claims: true,
            rebuild_stub: false,
            join_from_commit: None,
            plant_ungated_fast_path: false,
            plant_no_ship_gate: false,
            plant_release_admits: false,
            skip_deleg_dep_wait: false,
            ignore_unshipped_appends: false,
            deps_cap: constellation_meta::STREAMS_CAP,
            skip_deps_overflow_hold: false,
            plant_claim_root_group_on_lone: false,
            peer_answer_oracles_report_only: false,
            abandon_after_ms: None,
            await_dead_delegates: false,
        }
    }
}

#[derive(Debug, Default)]
pub struct Report {
    pub seed: u64,
    /// Plan 30 §M9: faults that exceeded the one-failure durability
    /// budget (`Cluster::note_takedown`): classified and printed
    /// (`SWEEP-BUDGET`), never waived since plan 43 C1-3 (the claim of a
    /// lease whose group may hold acknowledged rows carries a member's
    /// sealed tail or waits for one).
    pub double_faults: Vec<String>,
    /// Plan 43 C1-3: the run ended with a claim still waiting for the tail
    /// of a group none of whose members answers (after the end-of-run heal
    /// and settle): the convergence checks are skipped and every
    /// acknowledged rid must be held somewhere instead
    /// (`acked_held_somewhere`).
    pub waiting_for_group: bool,
    /// The changes `lost_with_the_root` judged in a run whose dead root's
    /// lease another node took over.
    pub gone_root_judged: usize,
    /// The rows that a member still had in its copy of an older tail when a node took
    /// over that had trimmed their outcomes (`FaultKind::TakeoversPastATrim`).
    pub trimmed_rows_behind: u64,
    /// Plan 43 C2e: acknowledged rows missing from the log in a run where
    /// the operator abandoned a delegation's group (`abandon_after_ms`).
    pub operator_lost: usize,
    pub ops_invoked: usize,
    pub ops_returned: usize,
    /// Calls answered `EROFS` (`NsRet::Erofs`): refused, no effect.
    pub erofs_returned: usize,
    /// Calls settled `Abandoned` (the client hears `EIO`).
    pub abandoned_returned: usize,
    /// The simulated milliseconds the run took (throughput reports).
    pub sim_ms: u64,
    /// Plan 45 follow-up (`SimConfig::link_ratio`): links and exchanges
    /// that returned `Ok`.
    pub links_ok: usize,
    pub exchanges_ok: usize,
    /// Plan 45 §12 O2: links, renames and exchanges between two
    /// directories that returned `Ok`.
    pub cross_dir_ok: usize,
    pub tentative: usize,
    pub segments: usize,
    pub fenced: usize,
    pub commits: usize,
    pub s3_puts: u64,
    /// Plan 41 D3 review: lane answers decided on the root's own proof of
    /// liveness after the lease object named a successor (the race the
    /// send-time dating of the proof exists for).
    pub probe_races: u64,
    pub s3_gets: u64,
    pub p2p_sent: u64,
    /// FX-5: epoch-hold answers the bus lost (`SimConfig::epoch_hold_answer_lost`).
    pub hold_answers_lost: u64,
    pub converged_checked: bool,
    /// M12 round 2: ops the modelled FUSE fast path executed
    /// (`SimConfig::fast_path`).
    pub fast_path_executed: u64,
    /// F1 (`WriterLockHold`): fast-path writes held behind the slow
    /// writer, and those then refused at the write or executed.
    pub held_writes: u64,
    pub held_refused: u64,
    pub held_accepted: u64,
    /// F1 (`DelegateWriteHold`): delegate writes a writer let commit before
    /// their time, and delegate writes whose outcome was processed in a
    /// later driver step than the one their commit returned in (the run
    /// fails if any: the engine processes it as its commit returns).
    pub held_forced: u64,
    pub held_processed_late: u64,
    /// Plan 43 C2d: delegate fast-path writes that waited for their group,
    /// and those answered once it held the row.
    pub fast_waited: u64,
    pub fast_answered: u64,
    /// F1: tagged writes refused only by the check at the write, and
    /// positions that waited for a tagged write in its transaction
    /// (`LockStats`, summed over the nodes' last incarnations).
    pub token_rejections_at_write: u64,
    /// ADR-86 (reporting): `LockStats::doubt_hold_lapsed_turns`
    /// summed over the nodes alive at the end.
    pub doubt_hold_lapsed_turns: u64,
    /// ADR-86: meta lock counters summed over the nodes alive at the end:
    /// new owners gated by a doubt, ops of fenced owners, lapse parks
    /// refused (a taint), doubts evicted from the bounded memory.
    pub doubt_gate_waits: u64,
    pub coholder_gate_waits: u64,
    pub coholder_gate_wait_ms_max: u64,
    pub owner_fenced_ops: u64,
    pub lapse_parks_refused: u64,
    pub doubts_evicted: u64,
    pub settle_waits: u64,
    /// Plan 43 C7b: tokens judged exactly (the grant's record live here) and
    /// by their window alone, by path (`TokenPath`: p2p, local, inbox,
    /// replay), summed over the nodes' last incarnations.
    pub tokens_judged_exact: [u64; 4],
    pub tokens_judged_window: [u64; 4],
    /// Plan 43 C7b, I6: claims of another node's unreleased, unfenced lease
    /// without a permit, those inside the old holder's honour window (the
    /// violations), permitted claims of a `Backup` lease whose holder still
    /// honoured it (seals of a live holder), and all permitted claims.
    pub lease_ttl_claims: u64,
    pub lease_live_claims: u64,
    /// ADR-88 `echo_bound_true_time`: forwards audited, bound forwards with
    /// no promise to judge, and the least slack (ms; `i64::MAX`: none).
    pub echo_bounds_checked: u64,
    pub echo_bounds_unmatched: u64,
    pub echo_min_slack_ms: i64,
    pub seals_of_a_live_holder: u64,
    /// The longest time a holder had no backup listed though a peer could be
    /// one, ms (`SimConfig::keeps_backups` only).
    pub backup_gap_ms: i64,
    pub permitted_claims: u64,
    /// The generic tester ran too (few tentative ops).
    pub stateright_checked: bool,
    /// Refusals explained only by an acked-then-rolled-back effect (L2).
    pub observed_tentative: usize,
    /// ADR-55 R-H: `Final` answers of the root's own stream that only a rolled-back effect explains (`own_stream_observed_rolled_back`).
    pub own_stream_observed_rolled_back: usize,
    /// ADR-55 D3: refusals of the root's own stream that only the operator's `repair abandon --force` explains (excused, counted).
    pub own_observed_operator_cost: usize,
    /// Plan 30 §M6: the per-node session checks.
    pub sessions: super::session::SessionReport,
    /// Plan 30 §M8: close-to-open (enforced under `strict`).
    pub cto: super::cto::CtoReport,
    pub stats: BTreeMap<NodeId, Stats>,
    /// ADR-69: stream entries the sessions' floors (`frontier`, a stranded
    /// op's rows) and the joins of two floors left out for want of room
    /// after what the applied log carries was.
    pub floor_truncated: u64,
    pub floor_join_truncated: u64,
    /// Plan 41 L2: what each node's lock lane did (`RenewLane::stats`).
    pub lane: BTreeMap<NodeId, constellation_authority::lane::LaneStats>,
    pub faults: Vec<String>,
    /// ADR-43: how many generation numbers the run's roots minted (the
    /// uniqueness oracle fails the seed when two are equal).
    pub gens_minted: usize,
    /// The log segments that landed in the run, their decompressed bytes and
    /// their bytes as stored.
    pub segments_landed: (u64, u64, u64),
    pub simulated_ms: u64,
    /// Plan 30 §M9: acknowledged ops that were rolled back at some point
    /// (exempted as tentative unless `strict_durability`).
    pub acked_rolled_back: usize,
    /// Plan 46 M1.3 step 0: of the acknowledged rids a node rolled back, the
    /// ones the oracle judged `Lone` at the answer (the singleton's, which a
    /// TTL takeover may roll back and D3 removes for a root with peers).
    pub lone_rolled_back: usize,
    /// ADR-50: of those, the rids whose answer was given while another node
    /// was registered that the root's core had not yet been told of (the
    /// singleton's death-then-join window, accepted and counted), and the
    /// rest (rows that no registration explains: must be 0).
    pub singleton_unseen_rolled_back: usize,
    pub singleton_seen_rolled_back: usize,
    /// ADR-50 `singleton_lag`: `Singleton` answers given while another node
    /// was registered, and the longest such lag (ms since that node
    /// registered).
    pub singleton_lag_answers: usize,
    pub singleton_lag_max_ms: i64,
    /// Plan 30 §M9: per holder crash, simulated ms from the crash to the
    /// first mutation any node acknowledged afterwards.
    pub failover_ms: Vec<u64>,
    /// Plan 43 C7-F: the length of every takeover floor armed in the run
    /// (simulated ms from the marker's landing), over all nodes and
    /// incarnations.
    pub floor_ms: Vec<u64>,
    /// Plan 43 C7-F: times a beat guard that had been published as a
    /// finite non-zero value rose later in its epoch (see
    /// `Shared::guard_seen`).
    pub guard_rises: u64,
    /// Of those, rises of the guard's base (its floor and quarantines),
    /// not a subtree grace or a hold-era grant: asserted 0.
    pub guard_base_rises: u64,
    /// The longest a client's single submit waited (simulated ms).
    pub longest_submit_ms: u64,
    /// Plan 30 §M10: continuation epochs formed (and with a roster node
    /// missing), and the authority samples taken.
    pub epochs_formed: usize,
    pub epochs_missing_node: usize,
    /// Outages that found a member's previous epoch still open, so no
    /// epoch formed and that one went on (`epochs::try_form`), or, once
    /// its carrier had closed, the carrier's fresh epoch replaced it.
    pub epochs_continued: usize,
    /// Of those, the open epochs replaced by their closed carrier's fresh
    /// epoch (`epochs::try_form`, chunk epoch-liveness-gap).
    pub epochs_superseded: usize,
    pub authority_samples: u64,
    /// Samples in which a node's usable S3 lease was left out of the
    /// authority count because its release CAS was out and it was fenced
    /// (`epochs::s3_authority`).
    pub fenced_release_samples: u64,
    /// Plan 30 §M11: marker pairs checked and violations seen.
    pub marker_checks: u64,
    pub marker_violations: u64,
    /// Plan 30 §M11: per-directory checks run.
    pub dirs_checked: usize,
    /// `InDoubt` answers sent (every one checked against the log by
    /// `check::check_in_doubt_answers`).
    pub in_doubt_answers: usize,
    /// Plan 46 M0.3: files whose final overwrite state was checked
    /// (`SimConfig::trunc_commit_ratio`).
    pub trunc_files_checked: usize,
    /// Plan 30 §M14: what the lock clients saw.
    pub locks: super::locks::LockCounters,
    /// Every lock section done, in the order they began: when, and until when
    /// (`None`: never left).
    pub lock_sections: Vec<(u64, Option<u64>)>,
    /// Fix "capture under an epoch hold": the chunk model's counters
    /// (`chunks.rs`): writes, chunks uploaded, remote rows enrolled and
    /// acked, ship plans seen deferring, transactions dropped by the
    /// end-of-run operator procedure, and whether a member died for good.
    pub chunk_writes: u64,
    pub chunks_uploaded: u64,
    pub remote_enrolled: u64,
    pub remote_acked: u64,
    pub deferred_seen: u64,
    /// `ChunkWorld::proofs_expired` and `grants_kept_seen`.
    pub proofs_expired: u64,
    pub grants_kept_seen: u64,
    pub remote_dropped: u64,
    /// ADR-59: see `ChunkWorld::drop_counts`.
    pub drop_counts: super::chunks::DropCounts,
    /// The rids the run's operator drops rolled back (for `SWEEP-DROPS`).
    pub drop_rolled_back: Vec<Rid>,
    /// ADR-59 part B: the rids the log's `DropHeld` records name that the log
    /// ends with neither a `Refused` nor a `Completed` of: decisions whose
    /// effect no one applied (`drop_decided_unapplied`, printed with the
    /// rids; reported, not a failure).
    pub drop_decided_unapplied: Vec<Rid>,
    /// Of the I5 rollbacks, those an unfenced `DropHeld` of the log names
    /// (accepted: the operator's decision).
    pub i5_drop_named: usize,
    pub member_gone: bool,
    /// Chunk metered-own-rows: own chunks a round's pass left held, and
    /// those `Action::UploadAwaited` put up past the hold.
    pub held_back: u64,
    pub awaited_uploaded: u64,
    /// Plan 43 C0: the commit-rule oracles' counters (`oracle.rs`); each is
    /// always counted, and fails the run only under its strict flag.
    ///
    /// I1: non-relay answers by the class that held at their emission
    /// (`"none"`: none did), the answers no class covered by
    /// `"{expected class}/{answer}"`, and refusals that journaled no
    /// `Refused` by code (D6: nothing executed, so not an I1 violation).
    pub acks_by_class: BTreeMap<String, usize>,
    pub uncommitted_acks: BTreeMap<String, usize>,
    pub unjournaled_refusals: BTreeMap<String, usize>,
    /// Plan 43 C2a, I1: judged answers whose rid a transaction carries with
    /// another outcome (by answer kind); relays with no judged answer of
    /// the sequencer they name behind them; outcomes no sequencer decided
    /// (a node's own error, not judged); and unjournaled refusals whose rid
    /// the log completes (D6 of C0: fails under `strict_settle`).
    pub mismatched_acks: BTreeMap<String, usize>,
    pub unverified_relays: usize,
    /// Plan 43 §4 (maintainer, 2026-11-14): answers RootGroup committed by
    /// the answerer's epoch's configuration after the lease moved past it,
    /// and those the archive did not carry by the end of the run.
    pub root_group_by_epoch_config: usize,
    /// Of those answers' backups, how many were judged by their member copy
    /// alone (the member-copy arm of the rule).
    pub root_group_by_epoch_member_copy: usize,
    /// See [`super::oracle::older_rows`]: counted, never a failure.
    pub older_rows: super::oracle::OlderRows,
    pub root_group_by_epoch_unarchived: usize,
    /// Plan 43 C1-2: answers that claim a commit no class bears out, or
    /// whose row is tagged with another class than the answer names
    /// (fails under `strict_commit`).
    pub class_claim_mismatch: usize,
    /// Plan 46 M1.1 step 3: rows whose version is not their configuration's
    /// (`row_version_matches_config`), and how many rows were judged.
    pub row_version_mismatch: usize,
    pub row_versions_checked: usize,
    /// Re-tags the row-version oracle judged (a row seen under another rule).
    pub row_versions_retags: usize,
    pub acks_unsourced: usize,
    pub unjournaled_landed: usize,
    /// Answers with no recorded request (must be 0).
    pub acks_unmapped: usize,
    /// Per node: `(journal rows the refusal bookkeeping read, journal rows
    /// appended)`.
    pub journal_scan: BTreeMap<NodeId, (u64, u64)>,
    /// I2 (b): rids queued on two nodes at once; (c): answered under a
    /// group class but not completed verbatim in the log.
    pub identity_copies: usize,
    /// Plan 43 C1-4: rids queued on two nodes where no copy stands for a
    /// committed answer (the lone branch's, the delegations': C2/C3).
    pub identity_copies_ungated: usize,
    /// L2: rids of another node queued with a gated class (counted, not
    /// judged; a deposed root's rebuild must not queue its appends of a
    /// delegate's rows).
    pub identity_foreign_gated: usize,
    /// Plan 43 C1-4: nodes holding member-copy rows at convergence (must be
    /// 0; fails a `strict_durability` run).
    pub member_copy_rows_left: usize,
    /// ADR-57: nodes holding reads of a pending acknowledged row at
    /// convergence (must be 0: a hold nothing releases is a leak).
    pub read_holds_left: usize,
    /// Review round 2 (SHOULD-3): read holds released because their row was
    /// given up (an operator's abandon, or a gated row a claim without a
    /// tail dropped), summed over the live nodes at convergence. Zero where
    /// no claim is lossy (`ttl_claims_without_tail == 0`).
    pub read_holds_abandoned: u64,
    /// The longest stretch (ms, in `SETTLE_POLL_MS` steps) the settle held
    /// quiescence back only because a usable root's table listed a delegation
    /// stream with no subtree (every other term was met). The release that
    /// emptied it ends it within the read TTL.
    pub empty_stream_wait_max_ms: u64,
    /// ADR-57 P5: delegate rows a recall dropped, and of those the ones the
    /// history shows acknowledged and the log never carried (must be 0).
    pub recall_dropped: usize,
    pub recall_dropped_acked: usize,
    /// ADR-57: the age in ms (strand to release) of each read hold released
    /// in the run.
    pub hold_lifetimes_ms: Vec<u64>,
    pub non_verbatim: usize,
    /// Rids the operator's abandon gave up that the dead requester's inbox
    /// re-ran by rid as a root row (exempt from `non_verbatim`).
    pub i2c_abandon_rerun: usize,
    /// Plan 46 M1.2 step 3, `acked_at_or_below_cut`: rows answered past their
    /// stream's cut, the answered rows of cut streams judged, and those an
    /// operator's abandon excuses.
    pub acked_past_cut: usize,
    pub cut_rows_judged: usize,
    pub cut_abandoned: usize,
    /// Plan 46 M1.3 step 4, `sticky_ends_only_by_holder_or_operator`: sticky
    /// streams in the log, those ended by the holder's release and by an
    /// operator's abandon, and those that ended otherwise (a violation).
    pub sticky_granted: usize,
    pub sticky_ended_released: usize,
    pub sticky_ended_abandoned: usize,
    pub sticky_ended_unexcused: usize,
    /// Core counters, summed over the nodes: sticky grants made, and sticky
    /// streams ended by reason (released, abandoned, other).
    pub sticky_core: [u64; 16],
    /// Plan 46 M1.3 step 12 (claim = release), core counters summed over the
    /// nodes: claims that journaled the release row, claims with no row to
    /// journal, claim ends that waited for the stream's rows, and ends that
    /// went ahead of rows still held when `drop_held_await` ran out (a lost
    /// chunk's row: counted, not a violation).
    pub claim_core: [u64; 7],
    /// ADR-55 coverage: the root's own grants made, answers in its own
    /// stream, holds by its root path, the longest commit wait of a grant
    /// (ms), self-delivered messages, candidates the walk skipped for the
    /// root, the root's own long-dwell releases, deliveries cut off.
    pub root_own_core: [u64; 16],
    /// Late-landing cores' counters, summed over the nodes (`SWEEP-LL-STATS`):
    /// settles withdrawn first, ops resubmitted by a tombstone, stale reads
    /// discarded, stale relists, stale parks dropped, unacked replay settles,
    /// foreign settles deferred, settles whose tombstone failed, background
    /// tombstones dropped, multi-batch withdrawals, ops withdrawn, ADR-80's
    /// takeovers of a tombstone in flight and settles begun in a withdrawal
    /// with nothing in flight.
    pub ll_core: [u64; 13],
    /// FX-5, the epoch hold's transfer numbers, summed over the nodes
    /// (`SWEEP-HOLD-STATS`): gives, re-offers, transfers taken, re-offers
    /// taken, answers dropped (class S's signature), offers refused (every
    /// cause), nudges sent, nudges ignored (every cause), record writes
    /// that failed (give, take, end, adoption), unreadable records,
    /// declined gives and re-offers (every cause).
    pub hold_core: [u64; 12],
    /// Core counters, summed over the nodes, of the restart write
    /// quarantine (ADR-46): generations quarantined, own writes parked,
    /// forwards answered `Held`, quarantines waited out, read grants
    /// withheld, quarantines ended early by the void round.
    pub quarantine_core: [u64; 6],
    /// The shadows and the hints refused because their records skipped on
    /// the requester's replica, and the shadows and hints installed on a
    /// base the requester had not applied (uncovered), summed over the
    /// nodes (`SWEEP-UNAPPLIED`): only the stale-base knob may have any.
    pub unapplied_core: [u64; 3],
    /// The release in doubt's wait (`release_doubt.rs`), summed over the nodes:
    /// entered, peer reads that showed the lease standing, given up, inconclusive
    /// peer reads, forwards answered `Held`, renewal CASes, probes answered,
    /// releases that waited for their record.
    pub release_wait_core: [u64; 9],
    /// Plan 46 M1.3 step 5, the idle tracker's releases: requested, answered
    /// (`wait`), unanswered or refused (`wait`), granted again.
    pub sticky_driver: [u64; 4],
    /// Plan 46 M1.3 step 14, the leave driver: refused at once naming the
    /// abandon, abandons run for a leave, retired by their own leave,
    /// retired by the admin form.
    pub leave_driver: LeaveDriver,
    /// ADR-56, the core's counters summed over the nodes: handover requests
    /// sent, grants after a release row, requests dropped unanswered,
    /// candidates held back by the tenure, by eligibility, grants dropped,
    /// the holder's waits, releases, ignored requests, expired waits, releases
    /// that gave up; and, last, the handovers the oracle judged (grants by
    /// handover in the run's record).
    pub handover_core: [u64; 12],
    /// Unmounts that left rows of the node's own on its disk.
    pub unmounts_with_rows: u64,
    /// How long each unmount took, up to the stop of its core (simulated ms).
    pub unmount_ms: Vec<u64>,
    /// Unmounts that found something not in the log that this disk has a copy
    /// of, and those that still did after the wait: `[an operation another node
    /// answered, a row held for another node]` each.
    pub unmount_copies: [[u64; 2]; 2],
    /// Chunks a `LoseDirtyChunks` took.
    pub chunks_lost: u64,
    /// Handover requests that met a held row at the holder.
    pub handovers_over_held: u64,
    /// `handover_tenure`: the shortest time between a grant of a directory and
    /// the handover grant that followed it (ms; `0`: no handover).
    pub handover_min_gap_ms: u64,
    /// Release rows of holders the drain oracle judged against the root's
    /// appended index (`Oracles::note_release_rows`).
    pub sticky_release_rows_judged: u64,
    /// Of `acked_past_cut`, answers that were refusals.
    pub acked_past_cut_refusals: usize,
    /// I4: in-doubt rids that landed after an op invoked later.
    pub late_landings: usize,
    /// `Findings::i4_no_overtake`.
    pub no_overtake: Vec<String>,
    /// Requests still mapped to a client op when the run is quiet, over the nodes.
    pub by_req_at_quiesce: usize,
    /// R2X (ADR-75): landings classified `r2-dark-holder`, counted apart
    /// from `late_landings`; of them the F tail (the holder back within one
    /// ask cycle before the `EIO`); and the miss of each unclassified rid
    /// whose `EIO` was the non-stealable-holder class.
    pub landings_r2_dark_holder: usize,
    /// ADR-87: the oracles of what another node is told is final
    /// (`sim/ackfix.rs`): the violations of `I1r peer_answer_in_bucket`,
    /// `acked_in_log`, `acked_never_replayed`, `no_eio_ran_nowhere`,
    /// `positions_name_log_rows`, the barrier's and `abandon_ends_waits`, and the floors: the final answers to
    /// another node the first judged, the positions recorded.
    pub ackfix_violations: [usize; 7],
    /// Ops that ended in doubt after a node answered them `AwaitingArchive`.
    pub eio_after_awaiting: usize,
    /// ADR-87 (the first renewal window, handed to doubtfence): ops told an
    /// unsettled `EIO` whose row did land in the final log (the C3 late
    /// landing class), counted apart; no ceiling raised.
    pub unsettled_eio_landed: usize,
    /// ADR-87: acknowledged writes of a node's own clients that a `Keep::Synced`
    /// power loss took from its journal (`ack=local`'s accepted loss),
    /// excused by `check_exactly_once` and counted here.
    pub power_loss_excused: usize,
    /// The answered changes neither in the log nor stored.
    pub dropped: check::Dropped,
    pub peer_answers_checked: u64,
    pub held_archive_answers: u64,
    /// ADR-87: the stream indexes a power loss (`Keep::Synced`) gave back that
    /// the restarted node journaled over.
    pub indexes_reused: u64,
    pub positions_recorded: u64,
    pub landings_r2_f_tail: usize,
    pub r2_misses: BTreeMap<Rid, String>,
    /// R2 (`FaultKind::DarkOnAnswer`): the probe's record.
    pub r2: super::oracle::R2Probe,
    /// Plan 43 C2: of those, a settled `EIO`'s rid the log completes
    /// (`check::no_settled_landing`); the rest are unsettled ones landing
    /// late (I4's isolated-requester exception when it is one).
    pub settled_landings: usize,
    /// Late-landing U1(a): landings after an `isolated-from-s3` `EIO` (a
    /// failed tombstone with S3 cut at the requester): allowed, counted apart.
    pub landings_isolated_from_s3: usize,
    /// ADR-81: runs after an unsettled `EIO` excused only by a copy of an
    /// earlier run (`Findings::i4_runs_behind_copy`).
    pub runs_behind_copy: usize,
    /// And those unsettled `EIO`s themselves (a verdict that would have been
    /// a violation, labelled instead).
    pub unsettled_isolated_from_s3: usize,
    /// Plan 46 M0.3: unsettled `EIO`s told by an isolated requester (allowed)
    /// and by one that could reach a sequencer (I4 violations: the settle
    /// failed although a sequencer was there); the violations described
    /// (first five), and the isolated ones' causes by kind.
    pub unsettled_isolated: usize,
    /// Of the allowed ones, those whose only way to a sequencer was one that
    /// could not be had inside the window by design (`no_sequencer_in_time`: a
    /// lease claim that cannot finish, a root's outwait of a generation that
    /// does not live).
    pub unsettled_no_sequencer_in_time: usize,
    /// And those whose root was reachable and due to end the op's generation
    /// but could reach no holder of its tail (`generation_tail_unreachable`).
    pub unsettled_generation_tail_unreachable: usize,
    pub unsettled_violations: usize,
    /// Unsettled `EIO`s of ops a non-stealable holder's refusal was held back
    /// for (the holder may have run them): I4's exception for an unreachable
    /// non-stealable holder, allowed and counted apart from the classes above.
    pub unsettled_nonstealable_holder: usize,
    /// ADR-58 C3: unsettled `EIO`s whose settle was told the op's row is
    /// held behind a lost chunk, with global truth agreeing (the ship plan
    /// held it; the row lands only after an operator's drop, or never):
    /// `held-behind-lost-chunk`, allowed and counted apart.
    pub unsettled_held_lost_chunk: usize,
    /// Plan 46 M1.3 step 15a, S4 (diagnostic): the classified unsettled
    /// `EIO`s whose owning stream's release waited on read recalls during
    /// their window (`Unsettled::release_read_recall`), all and the I4
    /// violations among them.
    pub unsettled_s4: usize,
    pub unsettled_s4_violations: usize,
    /// The tagged ones among the excused (`designation_held`,
    /// `isolated_from_s3`, held behind a lost chunk), which `unsettled_s4`
    /// does not count.
    pub unsettled_s4_excused: usize,
    /// The held-release spans the run saw (`HeldReleases::spans`).
    pub held_release_spans: usize,
    /// The settles sent, and those sent while a release waited on read
    /// recalls (`HeldReleases::settle_counts`).
    pub settles_sent_all: u64,
    pub settles_sent_in_hold: u64,
    /// The longest closed held-release span (ms).
    pub held_span_max_ms: u64,
    /// Plan 46 M1.3 step 15b (ADR-64): the unsettled `EIO`s, excused ones
    /// included, whose owning stream's release waited on read recalls during
    /// their window: the strict class `s4_release_read_recall` (a violation
    /// in every configuration), described.
    pub s4_strict: Vec<String>,
    /// Round 6 (review MUST-1), the one predicate on both arms over every
    /// unsettled `EIO` (excused ones included) that overlapped a span:
    /// `[held-release spans, of them the root judged for the requester over
    /// the span was blocked, cut spans, of them root-blocked, then over both
    /// kinds of span the EIOs whose row was unshippable (round 9: no root
    /// appended the span's row and the holder had no root for one round
    /// trip), of them root-blocked]`.
    pub s4_pred: [usize; 6],
    /// The cut spans the run saw (`Oracles::cut_releases`), the settles the
    /// roots answered at a cut, the releases that held their note without a
    /// row (RC-1) and the executions a store fence refused under a cut
    /// (must be 0).
    pub cut_release_spans: usize,
    /// The settles sent while a cut waited for its read recalls.
    pub settles_sent_in_cut: u64,
    pub settles_answered_at_cut: u64,
    pub rowless_held_releases: u64,
    pub exec_in_cut: u64,
    /// The cut's other paths: a due cut that went rowless, one left to a
    /// claim, a repeated request for a pending cut, cuts taken into a whole
    /// release.
    pub cut_rowless_after: u64,
    pub cut_left_to_claim: u64,
    pub cut_repeated: u64,
    pub cut_absorbed: u64,
    /// The I4 violations by `Unsettled::cause`.
    pub unsettled_violation_causes: BTreeMap<String, usize>,
    pub unsettled_examples: Vec<String>,
    pub unsettled_causes: BTreeMap<String, usize>,
    /// Sync-on-silence C1: the unsettled `EIO`s whose generation tail the
    /// root could not reach, by the class `Reach::silence_class` gives.
    pub unsettled_silence: BTreeMap<String, usize>,
    /// Every unsettled `EIO`, its cause and description, kept only with
    /// `AUTHORITY_SIM_UNSETTLED_ALL` (a sweep prints them, to compare the
    /// verdicts of two classifiers EIO by EIO).
    pub unsettled_all: Vec<String>,
    /// Round 9: the rid of every unsettled `EIO` (excused ones included), for
    /// the pins that name one.
    pub unsettled_rids: Vec<Rid>,
    /// I5: acknowledged, rolled-back ops whose answer was not Lone.
    pub non_lone_rollbacks: usize,
    /// Plan 46 M1.3 step 13: I5's operator branch (see `Findings::i5_operator`).
    pub i5_operator: usize,
    /// The same rows answered after the abandon was answered
    /// (`Findings::i5_after_end`).
    pub i5_after_end: usize,
    /// Plan 43 C2 (§5.3): shadows and hints installed for an answer not
    /// said to be committed by a sequencer that is not non-stealable
    /// (`Stats::ungated_shadows`, over every incarnation of every node).
    /// Fails the run under `strict_commit`.
    pub ungated_shadows: u64,
    /// `Stats::settle_frozen_asks` over every incarnation of every node.
    pub settle_frozen_asks: u64,
    /// Round 9 (review 3): `[deleg_stream_resumes_sent, deleg_stream_resumes,
    /// deleg_stream_resumes_stale, deleg_stream_resumes_received,
    /// deleg_inherited, deleg_root_reads_stream_refused,
    /// deleg_root_reads_renewal_refused, deleg_root_reads_resume]` over every
    /// incarnation of every node.
    pub resume_counts: [u64; 11],
    /// Plan 46 M0.4 (`Meta::unjustified_ships`, every incarnation); must be 0.
    pub unjustified_ships: u64,
    /// Deposition rebuilds run, `(succeeded, failed)`, over every
    /// incarnation of every node.
    pub rebuilds: (u64, u64),
    /// The most backups any node's lease listed at once.
    pub max_backups: usize,
    /// The first five violations of each oracle.
    pub oracle_examples: Vec<String>,
}

impl Report {
    /// Own `Archive` rows of an older epoch that the nodes' takeover gates
    /// dropped instead of keeping a member copy (`Stats::archive_dropped`).
    pub fn archive_dropped(&self) -> u64 {
        self.stats.values().map(|s| s.archive_dropped).sum()
    }
}

pub struct Cluster {
    /// The run's namespace history (an op a fault submits, `DarkOnAnswer`'s
    /// later op, is recorded in it like a client's).
    pub history: Arc<History>,
    pub nodes: Mutex<BTreeMap<NodeId, Arc<NodeHandle>>>,
    pub env: NodeEnv,
    /// Plan 30 §M10: epochs formed (members), and single-authority
    /// violations seen by the sampler.
    pub epochs: Mutex<Vec<Vec<NodeId>>>,
    /// Outages that met a member's still-open previous epoch.
    pub epochs_continued: Mutex<usize>,
    /// Open epochs their closed carrier's fresh epoch replaced.
    pub epochs_superseded: Mutex<usize>,
    pub split_brains: Mutex<Vec<String>>,
    pub slack: u32,
    /// Plan 30 §M9: holder crashes (simulated ms) and, once known, the
    /// first acknowledgement after each.
    pub failovers: Mutex<Vec<(u64, Option<u64>)>>,
    /// Plan 30 §M9's failure budget: faults that took down the last live
    /// copy of acknowledged, unshipped rows for longer than a lease TTL
    /// (see `note_takedown`).
    pub budget_exceeded: Mutex<Vec<String>>,
    /// A node's restored state directory was refused, or the node was retired
    /// for refusing its own segment: the rows it dropped are the lost
    /// process's, and no acknowledged write may be excused for it.
    pub restore_dropped: std::sync::atomic::AtomicBool,
    /// When each node taken down by a fault is back (simulated unix ms).
    pub down: Mutex<BTreeMap<NodeId, i64>>,
    /// When each node a fault cut from S3 reaches it again (simulated
    /// unix ms): a live copy that cannot put its rows in the log.
    pub s3_cut: Mutex<BTreeMap<NodeId, i64>>,
    /// What a backup that is back needs, past its silence window, to
    /// claim the lease: a lease read, a tail and the CAS (four S3 round
    /// trips at the configured worst latency).
    pub claim_ms: i64,
    /// Plan 30 §M14: the mutual-exclusion ghost and the lock files.
    pub locks: Arc<super::locks::LockGhost>,
    /// The longest a client's single submit waited for its answer
    /// (simulated ms).
    pub longest_submit_ms: std::sync::atomic::AtomicU64,
    /// Plan 46 M0.3: every overwrite the clients attempted
    /// (`Step::TruncCommit`), in order.
    pub trunc: Mutex<Vec<super::history::TruncRec>>,
    /// Plan 46 M1.3 step 5: when each node last ran an op in each directory
    /// (simulated ms): the idle tracker's input (`SimConfig::sticky_idle_ms`).
    pub activity: Mutex<BTreeMap<(NodeId, String), u64>>,
    /// The idle release: grants the holders lost to it, (unused), (unused),
    /// granted again.
    pub sticky_driver: Mutex<[u64; 4]>,
    /// Plan 46 M1.3 step 13: when each generation's abandon was answered
    /// (true elapsed ms), by `FaultKind::AbandonNode`.
    pub abandoned_at: Mutex<BTreeMap<u64, u64>>,
    /// The abandoned generations that were non-stealable (sticky or
    /// designated) when the operator abandoned them (ADR-90).
    pub abandoned_non_stealable: Mutex<BTreeSet<u64>>,
    /// ADR-87 (`Keep::Synced`): per power loss, `(node, gen, the index the disk
    /// kept, the highest index the node had journaled)`: the indexes between
    /// are the lost ones the restart may journal over.
    pub power_losses: Mutex<Vec<(NodeId, u64, u64, u64)>>,
    /// ADR-87 (`Keep::Synced`): the rids of the crashed node's own clients
    /// whose rows the power loss took from its journal: answered from the OS
    /// buffers, ack=local's accepted loss (`check_exactly_once`).
    pub power_lost_rids: Mutex<HashSet<Rid>>,
    /// The operator's abandons that went wrong (a seed failure).
    pub operator_failures: Mutex<Vec<String>>,
    /// Plan 46 M1.3 step 14: the nodes the operator retired from the roster
    /// (`FaultKind::LeaveNode`), and when (true elapsed ms).
    pub retired: Mutex<BTreeMap<NodeId, u64>>,
    /// `no_live_grant_off_roster` violations: a node was retired (or stayed
    /// retired) while the log lists a live stream of it.
    pub leave_violations: Mutex<Vec<String>>,
    /// Unmounts that left rows of the node's own on its disk.
    unmounts_with_rows: std::sync::atomic::AtomicU64,
    unmount_ms: Mutex<Vec<u64>>,
    /// [`Report::unmount_copies`].
    unmount_copies: Mutex<[[u64; 2]; 2]>,
    /// Q-INCARNATION-REUSE: the copies of a node's state directory
    /// [`FaultKind::SnapshotState`] took, for [`FaultKind::RestoreState`].
    pub state_copies: Mutex<BTreeMap<NodeId, Arc<Meta>>>,
    /// The leave driver's counters: leaves refused at once naming the
    /// abandon, abandons the operator ran for a leave, nodes retired by their
    /// own leave, nodes retired by the admin form.
    pub leave_driver: Mutex<LeaveDriver>,
    /// `SimConfig::leave_keeps_grants`.
    pub leave_keeps_grants: bool,
    /// `SimConfig::retire_delay_ms`.
    pub retire_delay_ms: u64,
    /// `SimConfig::leave_suspend_ms`.
    pub leave_suspend_ms: u64,
    /// `SimConfig::leave_asks_any`.
    pub leave_asks_any: bool,
}

impl Cluster {
    pub fn get(&self, id: NodeId) -> Arc<NodeHandle> {
        self.nodes.lock().unwrap()[&id].clone()
    }

    pub fn ids(&self) -> Vec<NodeId> {
        self.nodes.lock().unwrap().keys().copied().collect()
    }

    /// Plan 30 §M9: one backup makes an acknowledged row survive *one*
    /// failure — the holder's or the backup's. `node` is being taken down
    /// (a crash, or a pause) until `back` (simulated unix ms; `None`:
    /// for good). The rows it shares with its partner — the holder it
    /// backs (sealed or not), or the backups of the lease it holds — stay
    /// recoverable only if one of the copies is back before the current
    /// lease expires: after that anyone may claim it by TTL and start
    /// from a log without them (backup-crash seed 609417: the holder
    /// crashed, and its sealed backup — mid-takeover, the tail not yet
    /// re-shipped — was paused for 6.9 s against a 6 s TTL; 602011: the
    /// backup crashed before sealing, and came back after the dead
    /// holder's lease had lapsed and been claimed — 209 ms before it
    /// could seal; 701598: it sealed 28 ms before the lease lapsed and
    /// lost the claim race to a TTL takeover; 609380: the sealed successor re-applied the tail, then
    /// crashed before shipping it, until past its own lease). Such a
    /// fault is
    /// recorded, and the run's strict-durability checks then treat
    /// acknowledged ops like `Local`'s (a replay by rid may become a
    /// conflict copy); every other check still applies.
    pub async fn note_takedown(&self, node: NodeId, back: Option<i64>, at_ms: u64) {
        if !self.ids().contains(&node) {
            return;
        }
        let back = back.unwrap_or(i64::MAX);
        self.down.lock().unwrap().insert(node, back);
        self.check_failure_budget(node, "taken down", at_ms).await;
    }

    /// `node` is cut from S3 until `until` (simulated unix ms): alive, but
    /// a copy that can put nothing in the log — the second failure when
    /// the other copy is taken down meanwhile, as one taken down is
    /// (backup-lag-at-expiry seeds 5, 275, 277 with a `Pause` of the
    /// backup: the holder cut for 9 s, its backup sealed and then paused
    /// past the claim grace; the next holder claimed by TTL, and the
    /// rows both held came back only as replays by rid).
    pub async fn note_s3_cut(&self, node: NodeId, until: i64, at_ms: u64) {
        if !self.ids().contains(&node) {
            return;
        }
        self.s3_cut.lock().unwrap().insert(node, until);
        self.check_failure_budget(node, "cut from S3", at_ms).await;
    }

    /// A cut of `node` ended: the bucket's cut is one flag, so this heals
    /// any overlapping cut of it too.
    pub fn note_s3_healed(&self, node: NodeId) {
        let now = self.env.clock.wall().0;
        self.s3_cut.lock().unwrap().insert(node, now);
    }

    /// See [`Cluster::note_takedown`]: `node` just failed (`what`); record
    /// the run as beyond the budget if every copy of the rows it shares is
    /// now unable to put them in the log until past the point others may
    /// claim the lease.
    async fn check_failure_budget(&self, node: NodeId, what: &str, at_ms: u64) {
        let now = self.env.clock.wall().0;
        let Some(lease) = read_lease(&self.env.bucket).await else {
            return;
        };
        let v = self.get(node).view();
        // The copies that can still put the rows in the log before the
        // lease lapses: the node the lease names (it ships them) and the
        // backups that could seal and take over from it. A deposed
        // holder's own journal only comes back as replays by rid, which
        // run after the next holder's own ops (and may conflict).
        let copies: Vec<NodeId> = if v.ack.backing_holder != 0 {
            if lease.holder == node {
                vec![node]
            } else {
                vec![v.ack.backing_holder, node]
            }
        } else if v.held_epoch.is_some()
            && v.journal_len > 0
            && (!v.ack.backups.is_empty() || v.stats.backup_takeovers > 0)
        {
            // A holder with unshipped rows: its backups have them too —
            // or, as the sealed successor that re-applied its
            // predecessor's tail and has no backup of its own yet, nobody
            // does (seed 609380: crashed before shipping it). (A holder
            // that acknowledged under `Local` because no peer was in
            // budget is not a budget matter: that is `Local`.)
            let mut c = v.ack.backups.clone();
            c.push(node);
            c
        } else {
            return;
        };
        if !copies.contains(&lease.holder) {
            return;
        }
        let ids = self.ids();
        // When `id` is back up, and when it reaches S3 again.
        let back_at = |id: NodeId| -> (i64, i64) {
            if !ids.contains(&id) {
                return (i64::MAX, i64::MAX);
            }
            let down = self.down.lock().unwrap().get(&id).copied();
            let cut = self.s3_cut.lock().unwrap().get(&id).copied();
            let n = self.get(id);
            let up = match down {
                Some(b) if b > now => b,
                _ if !n.alive() => i64::MAX,
                _ => now,
            };
            (up, cut.filter(|c| *c > now).unwrap_or(now))
        };
        // One failure is within the budget: only a failure while every
        // other copy is already down (or cut from S3) can exceed it.
        if copies.iter().any(|c| {
            let (up, s3) = back_at(*c);
            *c != node && up.max(s3) <= now
        }) {
            return;
        }
        // A backup that is back must still hear nothing from the holder
        // for `backup_takeover_ms` before it may seal (its only evidence
        // of the holder's death); the lease's own holder re-adopts it. A
        // backup that is up and only lost S3 may have heard that silence
        // all along: it is counted as claiming once it reaches S3 again
        // (the earliest it could, so a cut never overstates its absence).
        let seal_ms = (self.env.config)(node, 0).backup_takeover_ms as i64 + self.claim_ms;
        let first_back = copies
            .iter()
            .map(|c| {
                let (up, s3) = back_at(*c);
                if *c == lease.holder {
                    up.max(s3)
                } else if up > now || s3 <= now {
                    up.saturating_add(seal_ms)
                        .max(s3.saturating_add(self.claim_ms))
                } else {
                    s3.saturating_add(self.claim_ms)
                }
            })
            .min()
            .unwrap_or(now);
        // The expiry is a stamp of the holder's HONOUR clock (C7-H1): in true
        // time (this check's `now`) it is that less how far the holder's honour
        // reading stands above true time, its offset and its forward steps (a
        // backward step moves it not at all). Plan 43 C7b, commit 9: the
        // default mix offsets nodes by up to 2 TTL.
        let honour_error = if ids.contains(&lease.holder) {
            self.get(lease.holder).clock.peek_honour().0 - now
        } else {
            0
        };
        let expires_true = lease.expires_unix_ms - honour_error;
        // Nobody else may claim a `Backup` lease before its expiry plus
        // the backups' grace (`LeaseState::classify`).
        let claimable_by_others = if lease.ack_policy == replicix_objcas::AckPolicy::Backup
            && !lease.backups.is_empty()
        {
            expires_true
                + constellation_authority::core::backup_claim_grace_ms(&(self.env.config)(node, 0))
        } else {
            expires_true
        };
        if first_back > claimable_by_others {
            self.budget_exceeded.lock().unwrap().push(format!(
                "t={at_ms} node {node} {what}; the copies {copies:?} of holder {}'s acknowledged rows are all down until {} ms past the point others may claim its lease",
                lease.holder,
                first_back.saturating_sub(claimable_by_others)
            ));
        }
    }

    pub fn restart(&self, id: NodeId, meta: Option<Arc<Meta>>) {
        let meta_kept = meta.is_some();
        // Plan 30 §M10: the epoch state is persisted with the journal.
        let epoch = match (&meta, self.nodes.lock().unwrap().get(&id)) {
            (Some(_), Some(old)) => old.shared.epoch.lock().unwrap().clone(),
            _ => Default::default(),
        };
        // The rids the crashed incarnation found rolled back stay tentative
        // (long-delegated seed 79689: a delegate's acknowledged create,
        // stranded by the root's recall and replayed as a conflict copy,
        // was checked as durable once its node had restarted — the new
        // incarnation's set was empty).
        let (tentative, refusals, floors) = self
            .nodes
            .lock()
            .unwrap()
            .get(&id)
            .map(|old| {
                (
                    old.shared.tentative.lock().unwrap().clone(),
                    old.shared.journaled_refusals.lock().unwrap().clone(),
                    old.shared.floor_ms.lock().unwrap().clone(),
                )
            })
            .unwrap_or_default();
        // Plan 43 C2f: the oracle's dating of the rolled-back rows (the
        // replay queue survives with the journal: an entry queued before the
        // crash keeps its date), and the counters over every incarnation.
        let (rolled_back_at, queued_seen, stats_before, unjustified_before) = self
            .nodes
            .lock()
            .unwrap()
            .get(&id)
            .map(|old| {
                (
                    old.shared.rolled_back_at.lock().unwrap().clone(),
                    old.shared.queued_seen.lock().unwrap().clone(),
                    old.stats(),
                    // (A kept meta is the same object: counted once, at the end.)
                    old.shared
                        .unjustified_ships_before
                        .load(std::sync::atomic::Ordering::Relaxed)
                        + if meta.as_ref().is_some_and(|m| Arc::ptr_eq(m, &old.meta)) {
                            0
                        } else {
                            old.meta.unjustified_ships()
                        },
                )
            })
            .unwrap_or_default();
        let counted = self.nodes.lock().unwrap().get(&id).map(|old| {
            (
                old.shared
                    .rebuilds_ok
                    .load(std::sync::atomic::Ordering::Relaxed),
                old.shared
                    .rebuilds_failed
                    .load(std::sync::atomic::Ordering::Relaxed),
                old.shared
                    .held_processed_late
                    .load(std::sync::atomic::Ordering::Relaxed),
            )
        });
        let handle = NodeHandle::start_with(&self.env, id, meta, epoch);
        if meta_kept {
            // (Its synced rows survived: a group member that holds a tail.)
            self.env.oracles.reach.journal_kept(id);
        }
        if let Some((ok, failed, late)) = counted {
            let ord = std::sync::atomic::Ordering::Relaxed;
            handle.shared.rebuilds_ok.store(ok, ord);
            handle.shared.rebuilds_failed.store(failed, ord);
            handle.shared.held_processed_late.store(late, ord);
        }
        handle.shared.tentative.lock().unwrap().extend(tentative);
        *handle.shared.floor_ms.lock().unwrap() = floors;
        *handle.shared.rolled_back_at.lock().unwrap() = rolled_back_at;
        if meta_kept {
            *handle.shared.queued_seen.lock().unwrap() = queued_seen;
        }
        *handle.shared.stats_before.lock().unwrap() = stats_before;
        handle
            .shared
            .unjustified_ships_before
            .store(unjustified_before, std::sync::atomic::Ordering::Relaxed);
        // (Kept only with the journal: a fresh replica has none to drop.)
        if meta_kept {
            *handle.shared.journaled_refusals.lock().unwrap() = refusals;
        }
        self.nodes.lock().unwrap().insert(id, Arc::new(handle));
    }

    /// A suspended host starts no process (`FaultKind::Suspend`): a restart
    /// that falls in a suspend of `id`'s host waits until it resumes. Started
    /// mid-suspend, the new incarnation's threads read its clock while the
    /// suspend ran on, and HONOUR counted each of those reads as a suspend
    /// of its own, a second of pad apiece (`flex-crash` seed 1306: restarted
    /// 2 s into a 2.2 s suspend, its honour clock ran ahead by the pads and
    /// its lease lapsed in its own eyes).
    pub async fn host_resumed(&self, id: NodeId) {
        // (Back-to-back suspends: until none holds the host.)
        loop {
            let now = self.env.clock.elapsed_ns();
            let Some(end) = self.env.clock_state_of(id).suspended_through(now) else {
                return;
            };
            // `end > now` by `suspended_through`; a span past u64 ns is no
            // suspend the sim schedules.
            let left = u64::try_from(end - now).unwrap_or(u64::MAX);
            tokio::time::sleep(Duration::from_nanos(left)).await;
        }
    }

    pub fn crash(&self, id: NodeId) -> Arc<Meta> {
        let node = self.get(id);
        node.crash(&self.env.bus);
        // Plan 43 C0: the process's executing set dies with it; its
        // persisted replay queue runs again at restart.
        self.env.oracles.identity.lock().unwrap().crash(id);
        // Plan 30 §M14: the process's lock state dies with it.
        self.locks.drop_node(id, self.env.clock.elapsed_ms());
        super::locks::reset_node(&node.meta, &self.locks.inos(), node.clock.now());
        node.meta.clone()
    }

    /// Plan 46 M1.3 step 14 (`no_live_grant_off_roster`), at a roster change:
    /// `node` is retired. No generation of it that has not ended may be live
    /// at the root, or the roster-only singleton test (ADR-50,
    /// `Core::singleton_now`: a generation of another node that has not
    /// ended) reads its holder as no peer. The witness is the node the lease
    /// names when it is alive (a root that has taken over), else `asked`, the
    /// node the operator's leave went to; the leaving node's own view is read
    /// too while it is up (a root's own sticky streams, ADR-55, are its own
    /// generations).
    pub async fn judge_roster(&self, node: NodeId, asked: NodeId) {
        let lease = read_lease(&self.env.bucket).await;
        let lease_root = lease
            .as_ref()
            .map(|l| l.holder)
            .filter(|h| *h != 0 && *h != node && self.ids().contains(h) && self.get(*h).alive());
        let mut witnesses = vec![lease_root.unwrap_or(asked)];
        if self.get(node).alive() {
            witnesses.push(node);
        }
        // A deposed root is no witness: one whose tenure is of an epoch
        // below the lease object's (the retiring node took the lease and
        // released it, and the node `asked` has not heard) still lists
        // generations that the successor's gate ended. The retiring node's
        // own view and the end-of-run check judge those.
        if let Some(lease) = lease.as_ref() {
            witnesses.retain(|w| {
                let view = self.get(*w).view();
                view.held_epoch
                    .or(view.s3_held.map(|(epoch, _, _)| epoch))
                    .is_none_or(|epoch| epoch >= lease.epoch)
            });
        }
        for root in witnesses {
            let live: Vec<_> = self
                .get(root)
                .view()
                .delegation
                .gens
                .iter()
                .filter(|g| g.1 == node && !g.6)
                .map(|g| (g.2, g.0.clone()))
                .collect();
            for (gen, dirs) in live {
                self.leave_violations.lock().unwrap().push(format!(
                    "no_live_grant_off_roster: node {node} was retired from the roster while \
                     node {root}'s generation {gen} of it has not ended (subtrees {dirs:?})"
                ));
            }
        }
    }

    /// `clean_unmount`: a node whose unmount answered `clean` has nothing of
    /// its own that only its disk holds.
    fn judge_unmount(&self, node: NodeId, clean: bool) {
        let left = self.get(node).meta.unshipped();
        let own_left = !left.as_ref().is_ok_and(|left| left.own_changes() == 0);
        if own_left {
            self.unmounts_with_rows
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        if clean && own_left {
            self.leave_violations.lock().unwrap().push(format!(
                "clean_unmount: node {node} answered a clean unmount and has rows the log \
                 lacks: {left:?}"
            ));
        }
    }

    /// Retire `node`: judged against `root`'s generations, then gone for good (a
    /// stopped process; its journal is not kept for a restart).
    pub async fn retire(&self, node: NodeId, root: NodeId, admin: bool) {
        self.judge_roster(node, root).await;
        self.retired
            .lock()
            .unwrap()
            .insert(node, self.env.clock.elapsed_ms());
        {
            let mut d = self.leave_driver.lock().unwrap();
            if admin {
                d.admin += 1;
            } else {
                d.own += 1;
            }
        }
        if self.get(node).alive() {
            self.crash(node);
        }
    }

    /// A mutation was answered now — accepted or definitively refused,
    /// either of which only a sequencer can do — so the open failover,
    /// if any, ends. (M12 round 2, holder-cut seed 1515: with the shared
    /// parent hold a node's creates no longer serialize on the
    /// directory, the schedule shifted, and the only ops left after the
    /// crash were refusals on a four-name pool; measured on `Ok` alone,
    /// a 1.3 s failover read as 9 s — the next `Ok` was the restarted
    /// holder's.)
    fn note_answered(&self) {
        let now = self.env.clock.elapsed_ms();
        if let Some(f) = self.failovers.lock().unwrap().last_mut() {
            if f.1.is_none() {
                f.1 = Some(now.saturating_sub(f.0));
            }
        }
    }
}

fn ns_ret(outcome: &MutateOutcome) -> Result<NsRet, String> {
    match outcome {
        MutateOutcome::Accepted { .. } => Ok(NsRet::Ok),
        MutateOutcome::Exists { .. } => Ok(NsRet::Eexist),
        MutateOutcome::Errno(Code::Exists) => Ok(NsRet::Eexist),
        MutateOutcome::Errno(Code::NotFound) => Ok(NsRet::Enoent),
        MutateOutcome::Errno(Code::ReadOnly | Code::CrossDevice) => Ok(NsRet::Erofs),
        // Plan 43 C2: settled at the deadline (definitive, never resubmitted).
        MutateOutcome::Abandoned => Ok(NsRet::Abandoned),
        other => Err(format!("unexpected client outcome {other:?}")),
    }
}

/// Plan 30 §M11: `"d1/x"` is name `x` in directory `d1` (created under
/// the root before the clients start); a bare name is in the root.
pub fn split_name(meta: &Meta, name: &str) -> (u64, String) {
    match name.rfind('/') {
        // `"/x"`: a name in the root directory written with its (empty)
        // directory — the marker workload's home or other directory is
        // the root's `""`. Looking `""` up trips `keys::dentry`'s debug
        // assertion (five sim tests panicked in debug builds only).
        Some(0) => (ROOT_INO, name[1..].to_string()),
        Some(i) => {
            let dir = &name[..i];
            let parent = meta
                .child_ino(ROOT_INO, dir)
                .ok()
                .flatten()
                .unwrap_or(ROOT_INO);
            (parent, name[i + 1..].to_string())
        }
        None => (ROOT_INO, name.to_string()),
    }
}

/// `None`: a `Link` whose source name this replica does not have (the
/// kernel's `link` fails its lookup before anything is sent).
pub(super) fn mutate_op(meta: &Meta, op: &NsOp) -> Option<MutateOp> {
    Some(match op {
        NsOp::Create(name) => {
            let (parent, name) = split_name(meta, name);
            MutateOp::Create {
                parent,
                name,
                ino: meta.allocate_ino(parent).expect("ino"),
                mode: 0o644,
                uid: 0,
                gid: 0,
            }
        }
        NsOp::Unlink(name) => {
            let (parent, name) = split_name(meta, name);
            MutateOp::Unlink { parent, name }
        }
        NsOp::Rename(a, b) => {
            let (parent, name) = split_name(meta, a);
            let (new_parent, new_name) = split_name(meta, b);
            MutateOp::Rename {
                parent,
                name,
                new_parent,
                new_name,
                noreplace: false,
            }
        }
        NsOp::Link(a, b) => {
            let (from, leaf) = split_name(meta, a);
            let ino = meta.child_ino(from, &leaf).ok().flatten()?;
            let (parent, name) = split_name(meta, b);
            MutateOp::Link { ino, parent, name }
        }
        NsOp::Exchange(a, b) => {
            let (parent, name) = split_name(meta, a);
            let (new_parent, new_name) = split_name(meta, b);
            MutateOp::Exchange {
                parent,
                name,
                new_parent,
                new_name,
            }
        }
        NsOp::Put(_) => unreachable!("Put is a projection-only op"),
        NsOp::Same(..) => unreachable!("Same is a check-only op"),
    })
}

/// How many times a client retries an in-doubt op (under a fresh rid) before
/// leaving it in flight.
const MAX_RESUBMITS: u32 = 6;

/// The first panic of the current seed (any task: a node's core, a
/// client, a fault), recorded by the hook `run_seed` installs. A
/// panicking node task used to leave the run waiting for a reply or a
/// quiescence that never came (M5 round 5, long seed 11932: the test
/// sat at 0 % CPU); now the run ends with the panic as its failure.
///
/// Keyed by thread: every task of a run executes on the run's own
/// thread (a current-thread runtime under `block_on`), and seeds run in
/// parallel test threads, so one seed's panic must not fail another.
static PANICKED: Mutex<Vec<(std::thread::ThreadId, String)>> = Mutex::new(Vec::new());
static PANIC_HOOK: std::sync::Once = std::sync::Once::new();

fn install_panic_hook() {
    PANIC_HOOK.call_once(|| {
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let me = std::thread::current().id();
            let mut first = PANICKED.lock().unwrap();
            if !first.iter().any(|(t, _)| *t == me) {
                first.push((me, info.to_string()));
            }
            drop(first);
            previous(info);
        }));
    });
}

/// Resolves with the panic message once any task of this run panicked.
async fn panic_watch() -> String {
    let me = std::thread::current().id();
    loop {
        let hit = PANICKED
            .lock()
            .unwrap()
            .iter()
            .find(|(t, _)| *t == me)
            .map(|(_, m)| m.clone());
        if let Some(msg) = hit {
            return msg;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Stateright's `LinearizabilityTester` runs on a history only while it
/// has at most this many events and this many tentative ops (each a
/// synthetic thread in flight forever): its search is exponential in
/// overlapping ops, and a 72-op crash-heavy history did not finish in
/// minutes. (The search is now `history::linearizable`'s, memoized; the
/// bounds stay, and keep it within its 128 ops.) The witnessed check is
/// exact for this spec and always runs.
const STATERIGHT_EVENT_BOUND: usize = 80;
const STATERIGHT_TENTATIVE_BOUND: usize = 6;

/// ADR-56 (`SimConfig::writer_phases`): the pace of a phased writer, ms per op.
const PHASE_PACE_MS: u64 = 80;

/// One step of a simulated client.
#[derive(Clone, Debug)]
pub enum Step {
    Op(NsOp),
    /// Plan 30 §M6: look a name up in the local replica.
    Read(String),
    /// `SimConfig::reader_nodes`: a read after the client's pace.
    PacedRead(String),
    /// `SimConfig::client_plan`: the client starts after this many ms.
    Delay(u64),
    /// `SimConfig::writer_phases`: sleep until the run's clock reads this many
    /// ms (not at all if it does already), and clear the window below.
    SleepUntil(u64),
    /// `SimConfig::writer_phases`: the writes that follow are skipped once the
    /// run's clock reads this many ms, up to the next `SleepUntil`.
    Until(u64),
    /// Fix "capture under an epoch hold": write the file (a manifest
    /// naming one fresh chunk, dirty on this node).
    Write(String),
    /// Plan 46 M0.3: overwrite the file as `O_TRUNC` + `write` + `fsync` +
    /// close do: a size-only `Setattr`, then a `SetManifest` naming one
    /// fresh chunk (`SimConfig::trunc_commit_ratio`).
    TruncCommit(String),
    /// Plan 30 §M14: a lock, a critical section, the unlock.
    Lock(super::locks::LockStep),
}

/// Plan 30 §M6: a client read — the session wait (polled: this runtime
/// is single-threaded, so the blocking `Meta::session_wait` would stall
/// it), then the lookup.
async fn client_read(
    handle: &NodeHandle,
    history: &History,
    thread: u64,
    name: String,
    wait: Option<u64>,
    strict: bool,
) {
    let inv = history.tick();
    let (parent, leaf) = split_name(&handle.meta, &name);
    let keys = [constellation_meta::ReadKey::Dentry(parent, leaf.clone())];
    let mut timed_out = false;
    // Q-ABANDON-STALE-READ: the core refused the read (`EIO`): it reads
    // nothing and binds nothing, as a read the ADR-57 hold refused.
    let mut refused = false;
    // Q-ABANDON-STALE-READ: the root's position answer says the read ends
    // `EIO` if the session wait for it times out (the keys are under this
    // node's own stream).
    let mut eio_if_wait_times_out = false;
    // The tree before Q-STRICT-READ-EIO answered `Degraded` at the budget:
    // that answer stays a degraded read (the base of a comparison).
    let mut degraded_answer = false;
    // Plan 30 §M8: a strict lookup — local under a delegation on the
    // directory, else a ReadIndex through the core (answered `Holder` on
    // the sequencer) — then the session wait at the answer's position.
    let mut floor = constellation_meta::Position::ZERO;
    let mut path = "local";
    if strict {
        let now = handle.clock.honour();
        let ask = |handle: &NodeHandle| {
            handle.control(constellation_authority::Control::ReadIndex {
                ino: parent,
                dir: true,
                name: Some(leaf.clone()),
                // With the read-ahead on, the sim's recalls and
                // quarantines also cover the children a lookup's
                // answer delegates.
                ahead: constellation_authority::ReadAhead::Listing,
            })
        };
        match handle.meta.read_delegations().valid(parent, now) {
            Some((held, renew)) => {
                path = "held read delegation";
                floor = held.position;
                if held.epoch >= constellation_authority::DELEG_READ_EPOCH_BASE {
                    history.deleg_read(
                        handle.id,
                        held.epoch - constellation_authority::DELEG_READ_EPOCH_BASE,
                        handle.clock.elapsed_ms(),
                    );
                }
                if renew {
                    drop(ask(handle));
                }
            }
            None => match ask(handle).await {
                Ok(Ok(constellation_authority::ControlOk::ReadIndex(
                    answer @ constellation_authority::ReadAnswer::Position { .. },
                ))) => {
                    let constellation_authority::ReadAnswer::Position { position, .. } = answer
                    else {
                        unreachable!("matched above")
                    };
                    path = "ReadIndex position";
                    floor = position;
                    // The engine ends the read `EIO` when its wait for the
                    // position times out (`position_wait_refused`). The flag
                    // is read from the answer's `Debug` form, so that this
                    // file also builds on the tree before the flag existed.
                    eio_if_wait_times_out = format!("{answer:?}").contains("eio_on_timeout: true");
                }
                // `ReadAnswer::Degraded` (the tree before Q-STRICT-READ-EIO
                // answered a read that ran out of budget so), named by its
                // `Debug` form so that this file also builds on the tree
                // without the variant.
                Ok(Ok(constellation_authority::ControlOk::ReadIndex(answer)))
                    if format!("{answer:?}") == "Degraded" =>
                {
                    path = "degraded ReadIndex";
                    timed_out = true;
                    degraded_answer = true
                }
                // A control that failed (`Ok(Err)`), or no answer at all
                // (`Err`: the core's reply dropped): the read ends `EIO`, as
                // the engine's driver maps a failed control (`Unserved`) and
                // as `strict_read` ends a read the core never answered.
                Ok(Err(_)) | Err(_) => {
                    path = "unserved ReadIndex";
                    refused = true
                }
                // Q-ABANDON-STALE-READ: `ReadAnswer::Unserved` (`EIO`), named by
                // its `Debug` form so that this file also builds on the tree
                // before the answer existed.
                Ok(Ok(constellation_authority::ControlOk::ReadIndex(answer)))
                    if format!("{answer:?}") == "Unserved" =>
                {
                    path = "unserved ReadIndex";
                    refused = true
                }
                // The sequencer's own replica, or tailed to head.
                Ok(Ok(_)) => path = "sequencer's own replica",
            },
        }
    }
    // ADR-57 (R): a read of a key a pending acknowledged row touches waits
    // for the row's return whatever its session budget, up to the read hold
    // span, and is then refused (`EIO`): never answered without the row. The
    // product runs the same rule in `Meta::session_wait`; here it is polled.
    let hold_epoch0 = handle.meta.hold_epoch();
    let span_ms = u64::try_from(handle.meta.read_hold_span().as_millis()).unwrap_or(u64::MAX);
    let mut held = false;
    let mut unserved = refused;
    let mut hold_waited = 0u64;
    let hold_phase = async |held: &mut bool, unserved: &mut bool, waited: &mut u64| {
        while handle.meta.read_admission(&keys) == constellation_meta::Admission::Held {
            *held = true;
            if *waited >= span_ms {
                *unserved = true;
                break;
            }
            if !handle.alive() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
            *waited += 5;
        }
    };
    if !refused {
        hold_phase(&mut held, &mut unserved, &mut hold_waited).await;
    }
    if !unserved {
        if let Some(budget) = wait {
            // Q-STRICT-READ-EIO: the engine's strict wait lasts up to the
            // read span (never shorter than the session budget), and a
            // timeout ends the read `EIO`. (A model of
            // `Meta::session_wait_strict_cancellable`, not a call of it: keep
            // the two in step.)
            let budget = if strict && budget > 0 {
                budget.max(
                    u64::try_from(handle.meta.strict_wait_span().as_millis()).unwrap_or(u64::MAX),
                )
            } else {
                budget
            };
            let mut waited = 0;
            while !handle.meta.session_ready_at(&keys, &floor) {
                if waited >= budget || !handle.alive() {
                    timed_out = waited >= budget;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                waited += 5;
            }
        }
        // Q-STRICT-READ-EIO: a strict read whose session wait times out ends
        // `EIO` whatever gave its floor (a held delegation, a position, a
        // sequencer's own replica). The product's engine does the same
        // (`strict_served`).
        if timed_out && (eio_if_wait_times_out || (strict && !degraded_answer)) {
            timed_out = false;
            unserved = true;
            path = "unserved after position";
        }
        // A hold set while the session wait ran.
        if !unserved {
            hold_phase(&mut held, &mut unserved, &mut hold_waited).await;
        }
    }
    if !handle.alive() {
        return;
    }
    if unserved && std::env::var_os("AUTHORITY_SIM_HOLD_DEBUG").is_some() {
        eprintln!(
            "HOLD-REFUSED node {} now {} name {} holds {:?} log_idx {:?} applied {:?}",
            handle.id,
            handle.clock.wall().0,
            name,
            handle
                .meta
                .read_holds()
                .iter()
                .map(|h| (h.0 - (1 << 62), h.1))
                .collect::<Vec<_>>(),
            handle
                .meta
                .read_holds()
                .first()
                .map(|h| handle.meta.log_stream_idx(h.0 - (1 << 62)).ok()),
            handle.meta.applied_pos(),
        );
    }
    let present = constellation_meta::MetaStore::lookup(&*handle.meta, parent, &leaf)
        .ok()
        .flatten()
        .is_some();
    // Judged after the lookup, as the product re-checks after its read
    // (`Meta::hold_raced`): the answer was given while a pending acknowledged
    // row touched its keys, whether the hold was there before the wait ended
    // or came in since the read began. (The sim's read has no await between
    // the last check and the lookup, so this stays false unless the hold
    // phase let a read through.)
    let held_served = !unserved
        && (handle.meta.read_admission(&keys) == constellation_meta::Admission::Held
            || handle.meta.hold_raced(hold_epoch0, &keys));
    tracing::debug!(
        node = handle.id,
        now = handle.clock.wall().0,
        name,
        present,
        timed_out,
        ?floor,
        held = handle
            .meta
            .read_delegations()
            .valid(parent, handle.clock.peek_honour())
            .is_some(),
        replays = handle.meta.pending_replays().map(|q| q.len()).unwrap_or(0),
        speculation = ?handle.meta.speculation_counts().ok(),
        "client read"
    );
    history.read(super::history::ReadEvt {
        node: handle.id,
        incarnation: handle
            .shared
            .incarnation
            .load(std::sync::atomic::Ordering::SeqCst),
        thread,
        name,
        present,
        inv,
        ret: history.tick(),
        timed_out,
        strict,
        held,
        held_served,
        unserved,
        path,
    });
}

#[allow(clippy::too_many_arguments)]
async fn client_thread(
    cluster: Arc<Cluster>,
    history: Arc<History>,
    node: NodeId,
    thread: u64,
    steps: Vec<Step>,
    abandoned: Arc<Mutex<HashSet<Rid>>>,
    failures: Arc<Mutex<Vec<String>>>,
    pace_ms: u64,
    wait: Option<u64>,
    strict: bool,
    ignore_fence: bool,
) {
    let mut window_end: Option<u64> = None;
    for step in steps {
        if let (Some(end), Step::Op(_)) = (window_end, &step) {
            let now = SIM_START
                .with(|t| t.get())
                .map_or(0, |t| t.elapsed().as_millis() as u64);
            if now >= end {
                continue;
            }
        }
        let (op, write) = match step {
            Step::Op(op) => (Some(op), None),
            Step::Write(name) => (None, Some(name)),
            Step::TruncCommit(name) => {
                tokio::time::sleep(Duration::from_millis(pace_ms)).await;
                trunc_commit(&cluster, node, thread, &name, &abandoned).await;
                continue;
            }
            Step::Read(name) => {
                let handle = cluster.get(node);
                if handle.alive() {
                    client_read(&handle, &history, thread, name, wait, strict).await;
                }
                continue;
            }
            Step::Delay(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                continue;
            }
            Step::SleepUntil(at) => {
                window_end = None;
                let now = SIM_START
                    .with(|t| t.get())
                    .map_or(0, |t| t.elapsed().as_millis() as u64);
                tokio::time::sleep(Duration::from_millis(at.saturating_sub(now))).await;
                continue;
            }
            Step::Until(end) => {
                window_end = Some(end);
                continue;
            }
            Step::PacedRead(name) => {
                tokio::time::sleep(Duration::from_millis(pace_ms)).await;
                let handle = cluster.get(node);
                if handle.alive() {
                    client_read(&handle, &history, thread, name, wait, strict).await;
                }
                continue;
            }
            Step::Lock(lock) => {
                tokio::time::sleep(Duration::from_millis(pace_ms / 2)).await;
                super::locks::client_lock(
                    cluster.clone(),
                    node,
                    thread,
                    lock,
                    wait.unwrap_or(2_000),
                    ignore_fence,
                    failures.clone(),
                )
                .await;
                continue;
            }
        };
        tokio::time::sleep(Duration::from_millis(pace_ms)).await;
        let handle = cluster.get(node);
        if !handle.alive() {
            // Wait for a restart before issuing anything new.
            let mut waited = 0;
            while !cluster.get(node).alive() && waited < 60_000 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                waited += 100;
            }
            if !cluster.get(node).alive() {
                return;
            }
        }
        // Plan 46 M1.3 step 5: the idle tracker's input.
        {
            let mut names: Vec<&String> = Vec::new();
            match (&op, &write) {
                (Some(NsOp::Create(n) | NsOp::Unlink(n) | NsOp::Put(n)), _) => names.push(n),
                (
                    Some(
                        NsOp::Rename(a, b)
                        | NsOp::Link(a, b)
                        | NsOp::Exchange(a, b)
                        | NsOp::Same(a, b),
                    ),
                    _,
                ) => {
                    names.push(a);
                    names.push(b);
                }
                (None, Some(n)) => names.push(n),
                _ => {}
            }
            let at = cluster.env.clock.elapsed_ms();
            let mut act = cluster.activity.lock().unwrap();
            for n in names {
                act.insert((node, dir_of(n).to_string()), at);
            }
        }
        let handle = cluster.get(node);
        let mut rid = handle.next_rid();
        let mut mop = match (&op, &write) {
            (Some(op), _) => match mutate_op(&handle.meta, op) {
                Some(mop) => mop,
                None => continue,
            },
            (None, Some(name)) => match write_op(&cluster, node, rid, name) {
                Some(mop) => mop,
                // The name is not here (unlinked, or its create refused).
                None => continue,
            },
            (None, None) => unreachable!(),
        };
        if let Some(op) = &op {
            history.invoke(thread, rid, op.clone());
        }
        let mut attempts = 0u32;
        loop {
            let handle = cluster.get(node);
            super::node::note_waiting(
                &format!("client t{thread}"),
                format!("submit rid {:?} attempt {attempts}", rid),
            );
            if !handle.alive()
                || handle
                    .shared
                    .incarnation
                    .load(std::sync::atomic::Ordering::SeqCst)
                    != rid.incarnation
            {
                // The process died with the call in flight: the op is
                // neither confirmed nor denied to anyone, ever.
                abandoned.lock().unwrap().insert(rid);
                break;
            }
            let submitted = cluster.env.clock.elapsed_ms();
            let answer = handle.submit(rid, mop.clone()).await;
            cluster.longest_submit_ms.fetch_max(
                cluster.env.clock.elapsed_ms().saturating_sub(submitted),
                std::sync::atomic::Ordering::Relaxed,
            );
            super::node::note_waiting(&format!("client t{thread}"), "answered".into());
            match answer {
                // Plan 30 §M10: a frozen continuation epoch refuses writes
                // with `EROFS` before executing them; the FUSE caller
                // retries (here: a new call under a fresh rid, below).
                // The engine answers the application `EROFS` and never sends
                // that rid again (`mutate_op_rebasable`, write_gate.rs: the rid
                // is allocated per call and changes only for a lapsed token);
                // the application's retry is an op of its own, under a fresh
                // rid. A final `EROFS` (a refusal the root journaled for good,
                // fence C9) must not meet the same rid at a holder later.
                Ok(ClientReply::Outcome(MutateOutcome::Errno(Code::ReadOnly))) => {
                    // The refusal is a definite answer with no effect: the
                    // call returns `EROFS` (`NsRet::Erofs`), and the retry is
                    // a call of its own under the fresh rid below. Left
                    // unreturned it would be in doubt, and a refused rid that
                    // ran anyway at a holder later (seed 1550's class) could
                    // linearize anywhere.
                    if op.is_some() {
                        history.ret(thread, rid, NsRet::Erofs);
                    }
                    attempts += 1;
                    if attempts > MAX_RESUBMITS {
                        abandoned.lock().unwrap().insert(rid);
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    let handle = cluster.get(node);
                    if !handle.alive() {
                        break;
                    }
                    let fresh = handle.next_rid();
                    match (&op, &write) {
                        (Some(op), _) => {
                            if matches!(op, NsOp::Create(_)) {
                                match mutate_op(&handle.meta, op) {
                                    Some(m) => mop = m,
                                    None => break,
                                }
                            }
                            history.invoke(thread, fresh, op.clone())
                        }
                        (None, Some(name)) => match write_op(&cluster, node, fresh, name) {
                            Some(m) => mop = m,
                            None => break,
                        },
                        (None, None) => unreachable!(),
                    }
                    rid = fresh;
                    continue;
                }
                // A write's outcome is not part of the namespace history
                // (its effect is checked by convergence and the chunk
                // rule); any definitive answer ends it.
                // (Plan 43 C2: a settled `EIO` is no answer of the
                // failover's: like an in-doubt one, it says nothing ran.)
                Ok(ClientReply::Outcome(outcome)) if op.is_none() => {
                    if outcome != MutateOutcome::Abandoned {
                        cluster.note_answered();
                    }
                }
                Ok(ClientReply::Outcome(outcome)) => match ns_ret(&outcome) {
                    Ok(ret) => {
                        if ret != NsRet::Abandoned {
                            cluster.note_answered();
                        }
                        // `AUTHORITY_SIM_TRACE_OPS=1`: every client return
                        // with its simulated time (M12 round 2: the
                        // failover measurement ends at the next `Ok`).
                        if std::env::var_os("AUTHORITY_SIM_TRACE_OPS").is_some() {
                            eprintln!(
                                "t={} client t{thread} rid({},{},{}) {ret:?} attempts={attempts} {op:?}",
                                cluster.env.clock.elapsed_ms(),
                                rid.node,
                                rid.incarnation,
                                rid.seq
                            );
                        }
                        history.ret(thread, rid, ret);
                    }
                    Err(e) => failures.lock().unwrap().push(format!(
                        "{e} (rid({},{},{}), {op:?}, node {node}, t={} ms)",
                        rid.node,
                        rid.incarnation,
                        rid.seq,
                        cluster.env.clock.elapsed_ms()
                    )),
                },
                // Production answers `EIO` and the application retries with a
                // new operation, a fresh rid (`mutate_op_rebasable`; only an
                // `EROFS`-like refusal of a lapsed token is reissued, also
                // under a fresh one). The in-doubt rid stays tentative (it
                // may still land, anywhere after its invocation); the retry
                // is an op of its own, so a landing of the old rid is the
                // original's (I4) and the retry's is not.
                Ok(ClientReply::InDoubt) | Err(_) => {
                    abandoned.lock().unwrap().insert(rid);
                    attempts += 1;
                    if attempts > MAX_RESUBMITS {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let handle = cluster.get(node);
                    if !handle.alive() {
                        break;
                    }
                    let fresh = handle.next_rid();
                    match (&op, &write) {
                        (Some(op), _) => {
                            // The retry is a new create call: production's
                            // `create_or_open` allocates an inode per
                            // attempt, and a row the old rid left in doubt
                            // may still hold the old number (ADR-59 keeps
                            // such rows), so two creates must never carry
                            // one inode.
                            if matches!(op, NsOp::Create(_)) {
                                match mutate_op(&handle.meta, op) {
                                    Some(m) => mop = m,
                                    None => break,
                                }
                            }
                            history.invoke(thread, fresh, op.clone())
                        }
                        (None, Some(name)) => match write_op(&cluster, node, fresh, name) {
                            Some(m) => mop = m,
                            None => break,
                        },
                        (None, None) => unreachable!(),
                    }
                    rid = fresh;
                    continue;
                }
            }
            break;
        }
    }
}

/// Plan 46 M1.3 step 5 and 6: the sim's observer of the holders' idle
/// release, which the core does by its own setting
/// (`Config::sticky_idle_release_ms`, `SimConfig::sticky_idle_ms`). It counts
/// the grants a holder lost that way and, when the node writes there again,
/// has the operator make the grant anew through the lease holder (the
/// placement's sticky proposal is a later step); a holder with several
/// subtrees releases them one by one (a partial release). For grants the
/// placement made (the configuration names none) it does nothing: the
/// placement does or does not grant it back (D-e: not within a window of the
/// holder's own release).
async fn sticky_idle_driver(
    cluster: Arc<Cluster>,
    stop: Arc<std::sync::atomic::AtomicBool>,
    fault_log: Arc<Mutex<Vec<String>>>,
    grants: Vec<(String, NodeId)>,
) {
    use constellation_authority::Control;
    use constellation_meta::SubtreeKind as Kind;
    if grants.is_empty() {
        return;
    }
    // Directory -> when the driver saw it released (`None`: held).
    let mut released: BTreeMap<String, Option<u64>> =
        grants.iter().map(|(d, _)| (d.clone(), None)).collect();
    while !stop.load(std::sync::atomic::Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = cluster.env.clock.elapsed_ms();
        for (dir, node) in &grants {
            let last = cluster
                .activity
                .lock()
                .unwrap()
                .get(&(*node, dir.clone()))
                .copied()
                .unwrap_or(0);
            match released[dir] {
                None => {
                    let h = cluster.get(*node);
                    if !h.alive() {
                        continue;
                    }
                    let Some(ino) = h.meta.child_ino(ROOT_INO, dir).ok().flatten() else {
                        continue;
                    };
                    let held = h
                        .meta
                        .delegation_table()
                        .get(ino)
                        .is_some_and(|d| d.node == *node && d.kind == Kind::Sticky);
                    if held {
                        continue;
                    }
                    fault_log.lock().unwrap().push(format!(
                        "t={now} node {node}: sticky grant of {dir} released (idle)"
                    ));
                    cluster.sticky_driver.lock().unwrap()[0] += 1;
                    released.insert(dir.clone(), Some(now));
                }
                Some(at) => {
                    if last <= at {
                        continue;
                    }
                    // (The operator makes no grant to a node it has retired
                    // from the roster; one whose leave is under way is
                    // granted to as ever, and the root's refusal of the
                    // leave note while it lists a generation of the node
                    // is what keeps the grant from outliving the leave.)
                    if cluster.retired.lock().unwrap().contains_key(node) {
                        continue;
                    }
                    let holder = read_lease(&cluster.env.bucket)
                        .await
                        .map(|l| l.holder)
                        .filter(|h| {
                            *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive()
                        });
                    let Some(holder) = holder else { continue };
                    let h = cluster.get(holder);
                    let Some(ino) = h.meta.child_ino(ROOT_INO, dir).ok().flatten() else {
                        continue;
                    };
                    let r = tokio::time::timeout(
                        Duration::from_millis(500),
                        h.control(Control::Delegate {
                            dir: ino,
                            node: *node,
                            sticky: true,
                        }),
                    )
                    .await;
                    match r {
                        Ok(Ok(Ok(_))) => {
                            cluster.sticky_driver.lock().unwrap()[3] += 1;
                            released.insert(dir.clone(), None);
                        }
                        Ok(Ok(Err(e))) if e.contains("already holds") => {
                            released.insert(dir.clone(), None);
                        }
                        _ => {}
                    }
                }
            }
        }
    }
}

/// Plan 30 §M11: ops on `home`'s names (`home/f<i>`), with `cross_ratio`
/// of the renames moving a name into another directory of `dirs`.
fn gen_ops_in(
    rng: &mut StdRng,
    n: u64,
    names: usize,
    home: &str,
    dirs: &[String],
    cross_ratio: f64,
) -> Vec<NsOp> {
    let prefix = |d: &str, i: usize| {
        if d.is_empty() {
            format!("f{i}")
        } else {
            format!("{d}/f{i}")
        }
    };
    let pool: Vec<String> = (0..names).map(|i| prefix(home, i)).collect();
    (0..n)
        .map(|_| match rng.random_range(0..10) {
            0..=4 => NsOp::Create(pool.choose(rng).unwrap().clone()),
            5..=7 => NsOp::Unlink(pool.choose(rng).unwrap().clone()),
            _ => {
                let a = pool.choose(rng).unwrap().clone();
                let others: Vec<&String> = dirs.iter().filter(|d| d.as_str() != home).collect();
                if !others.is_empty() && rng.random_bool(cross_ratio.min(1.0)) {
                    let d = others.choose(rng).unwrap();
                    let b = prefix(d, rng.random_range(0..names));
                    return NsOp::Rename(a, b);
                }
                let mut b = pool.choose(rng).unwrap().clone();
                if b == a {
                    b = pool[(pool.iter().position(|x| *x == a).unwrap() + 1) % pool.len()].clone();
                }
                NsOp::Rename(a, b)
            }
        })
        .collect()
}

/// Plan 30 §M12: ops on `home`'s names of node `node`'s own
/// (`home/n<node>-f<i>`): creates, unlinks and renames among them — no
/// two nodes touch a name, the whole directory is shared.
fn gen_ops_unique(rng: &mut StdRng, n: u64, names: usize, home: &str, node: NodeId) -> Vec<NsOp> {
    let prefix = |i: usize| {
        if home.is_empty() {
            format!("n{node}-f{i}")
        } else {
            format!("{home}/n{node}-f{i}")
        }
    };
    let pool: Vec<String> = (0..names.max(2)).map(prefix).collect();
    (0..n)
        .map(|_| match rng.random_range(0..10) {
            0..=5 => NsOp::Create(pool.choose(rng).unwrap().clone()),
            6..=8 => NsOp::Unlink(pool.choose(rng).unwrap().clone()),
            _ => {
                let a = pool.choose(rng).unwrap().clone();
                let mut b = pool.choose(rng).unwrap().clone();
                if b == a {
                    b = pool[(pool.iter().position(|x| *x == a).unwrap() + 1) % pool.len()].clone();
                }
                NsOp::Rename(a, b)
            }
        })
        .collect()
}

/// `SimConfig::reader_nodes`: a read of every name `ops` would have
/// touched.
fn reads_only(ops: Vec<NsOp>) -> Vec<Step> {
    ops.into_iter()
        .map(|op| match op {
            NsOp::Create(n)
            | NsOp::Unlink(n)
            | NsOp::Put(n)
            | NsOp::Rename(n, _)
            | NsOp::Link(_, n)
            | NsOp::Exchange(n, _)
            | NsOp::Same(n, _) => Step::PacedRead(n),
        })
        .collect()
}

/// Plan 30 §M6: interleave reads with `ops`.
fn with_reads(rng: &mut StdRng, ops: Vec<NsOp>, names: usize, ratio: f64) -> Vec<Step> {
    let mut out = Vec::new();
    for op in ops {
        let touched = match &op {
            NsOp::Create(n) | NsOp::Unlink(n) | NsOp::Put(n) => n.clone(),
            NsOp::Rename(a, b) | NsOp::Link(a, b) | NsOp::Exchange(a, b) | NsOp::Same(a, b) => {
                if rng.random_bool(0.5) {
                    a.clone()
                } else {
                    b.clone()
                }
            }
        };
        out.push(Step::Op(op));
        if ratio > 0.0 && rng.random_bool(ratio.min(1.0)) {
            out.push(Step::Read(touched.clone()));
        }
        if ratio > 0.0 && rng.random_bool((ratio / 4.0).min(1.0)) {
            let random = format!("f{}", rng.random_range(0..names));
            let random = match dir_of(&touched) {
                "" => random,
                d => format!("{d}/{random}"),
            };
            out.push(Step::Read(random));
        }
    }
    out
}

/// Plan 46 M0.3: after each `Create`, with `ratio`, an overwrite of the
/// file (`Step::TruncCommit`). Drawn from its own generator.
fn with_trunc_commits(rng: &mut StdRng, steps: Vec<Step>, ratio: f64) -> Vec<Step> {
    if ratio <= 0.0 {
        return steps;
    }
    let mut out = Vec::new();
    for step in steps {
        let created = match &step {
            Step::Op(NsOp::Create(n)) => Some(n.clone()),
            _ => None,
        };
        out.push(step);
        if let Some(name) = created {
            if rng.random_bool(ratio.min(1.0)) {
                out.push(Step::TruncCommit(name));
            }
        }
    }
    out
}

/// Submit `mop` under `rid` until it is answered: the client of
/// `client_thread` for an op whose outcome is not part of the namespace
/// history. `Some(outcome)` is a definitive answer; `None` is an op that
/// was left in doubt for good, or whose process died with it in flight.
async fn submit_until_answered(
    cluster: &Arc<Cluster>,
    node: NodeId,
    thread: u64,
    mut rid: Rid,
    mop: MutateOp,
    abandoned: &Arc<Mutex<HashSet<Rid>>>,
) -> Option<MutateOutcome> {
    let mut attempts = 0u32;
    loop {
        let handle = cluster.get(node);
        super::node::note_waiting(
            &format!("client t{thread}"),
            format!("submit rid {rid:?} attempt {attempts}"),
        );
        if !handle.alive()
            || handle
                .shared
                .incarnation
                .load(std::sync::atomic::Ordering::SeqCst)
                != rid.incarnation
        {
            abandoned.lock().unwrap().insert(rid);
            return None;
        }
        let answer = handle.submit(rid, mop.clone()).await;
        super::node::note_waiting(&format!("client t{thread}"), "answered".into());
        match answer {
            Ok(ClientReply::Outcome(MutateOutcome::Errno(Code::ReadOnly))) => {
                attempts += 1;
                if attempts > MAX_RESUBMITS {
                    abandoned.lock().unwrap().insert(rid);
                    return None;
                }
                // (As the namespace clients: a retry is a fresh rid.)
                tokio::time::sleep(Duration::from_millis(500)).await;
                rid = cluster.get(node).next_rid();
            }
            Ok(ClientReply::Outcome(outcome)) => {
                if outcome != MutateOutcome::Abandoned {
                    cluster.note_answered();
                }
                return Some(outcome);
            }
            Ok(ClientReply::InDoubt) | Err(_) => {
                attempts += 1;
                if attempts > MAX_RESUBMITS {
                    abandoned.lock().unwrap().insert(rid);
                    return None;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
}

/// R2 (`FaultKind::DarkOnAnswer`): `node`'s client creates `r2-after-eio`
/// under the root, recorded in the history (`above`: it sets the root
/// directory's mode instead, which the history does not model); up to three
/// attempts (a fresh rid each). The rid, and the run's ms at its invocation
/// and its answer, for the last attempt that was answered with an outcome.
async fn r2_later_op(cluster: &Arc<Cluster>, node: NodeId, above: bool) -> Option<(Rid, u64, u64)> {
    let thread = 1 << 21;
    let op = NsOp::Create("r2-after-eio".into());
    for _ in 0..3 {
        let handle = cluster.get(node);
        if !handle.alive() {
            return None;
        }
        let rid = handle.next_rid();
        let mop = if above {
            MutateOp::Setattr {
                ino: constellation_fs_core::types::ROOT_INO,
                mode: Some(0o755),
                uid: None,
                gid: None,
                size: None,
                atime_ns: None,
                mtime_ns: None,
            }
        } else {
            mutate_op(&handle.meta, &op)?
        };
        let at = cluster.env.clock.elapsed_ms();
        if !above {
            cluster.history.invoke(thread, rid, op.clone());
        }
        match handle.submit(rid, mop).await {
            Ok(ClientReply::Outcome(o)) => {
                if let Some(ret) = ns_ret(&o).ok().filter(|_| !above) {
                    cluster.history.ret(thread, rid, ret);
                }
                return Some((rid, at, cluster.env.clock.elapsed_ms()));
            }
            _ => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
    None
}

/// One op of `node`'s client, in the history, until it has an outcome or the
/// node is gone (a call in doubt is made again under a fresh rid).
async fn directed_op(cluster: &Arc<Cluster>, node: NodeId, op: &NsOp) -> Option<NsRet> {
    for _ in 0..200 {
        let handle = cluster.get(node);
        if !handle.alive() {
            return None;
        }
        let rid = handle.next_rid();
        let mop = mutate_op(&handle.meta, op)?;
        // (One in doubt stays open: the next is no later op of its thread.)
        let thread = (1 << 22) + (rid.seq << 8) + node;
        cluster.history.invoke(thread, rid, op.clone());
        match handle.submit(rid, mop).await {
            Ok(ClientReply::Outcome(o)) => {
                let ret = ns_ret(&o).ok()?;
                cluster.history.ret(thread, rid, ret);
                if ret != NsRet::Erofs {
                    return Some(ret);
                }
            }
            Ok(ClientReply::InDoubt) | Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    None
}

/// Until no node has anything to ship, replay or settle.
async fn quiescent(cluster: &Arc<Cluster>) -> Result<(), String> {
    for _ in 0..600 {
        if cluster
            .ids()
            .iter()
            .all(|n| super::node::is_quiescent(&cluster.get(*n).meta))
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err("the nodes do not settle".to_string())
}

/// [`FaultKind::LateReplays`]. The old tenure's ops are acknowledged and not
/// shipped; its nodes crash, another node goes on with the same names, and they
/// return with their disks. `Err`: the scenario did not come about.
async fn late_replays(cluster: &Arc<Cluster>, way: LateWay) -> Result<String, String> {
    let mut rng = StdRng::seed_from_u64(cluster.env.seed ^ 0x1a7e_4e91);
    let names = ["f1", "f2", "f3", "f4"];
    let some_op = |rng: &mut StdRng| {
        let a = names[rng.random_range(0..names.len())].to_string();
        let b = names[rng.random_range(0..names.len())].to_string();
        match rng.random_range(0..10) {
            0..=2 => NsOp::Create(a),
            3..=5 => NsOp::Unlink(a),
            6 if a != b => NsOp::Link(a, b),
            7 if a != b => NsOp::Exchange(a, b),
            _ if a != b => NsOp::Rename(a, b),
            _ => NsOp::Unlink(a),
        }
    };
    let ids = cluster.ids();
    for f in &names[..3] {
        directed_op(cluster, ids[0], &NsOp::Create(f.to_string())).await;
    }
    quiescent(cluster).await?;
    let lease = read_lease(&cluster.env.bucket).await.ok_or("no lease")?;
    // The node that has the rows, and the one that goes on without them.
    let (gone, next) = (lease.holder, ids[0] + 1);
    cluster.env.bucket.set_cut(gone, true);
    for _ in 0..rng.random_range(2..7) {
        directed_op(cluster, gone, &some_op(&mut rng)).await;
    }
    let disk = cluster.crash(gone);
    cluster.env.bucket.set_cut(gone, false);
    cluster.restart(next, None);
    let mut remade = 0;
    for _ in 0..rng.random_range(3..9) {
        let ret = directed_op(cluster, next, &some_op(&mut rng)).await;
        remade += usize::from(ret == Some(NsRet::Ok));
    }
    let bus = &cluster.env.bus;
    bus.set_partition(gone, next, way == LateWay::Inbox);
    cluster.host_resumed(gone).await;
    cluster.restart(gone, Some(disk));
    // (More ops race the replays.)
    for _ in 0..rng.random_range(0..5) {
        directed_op(cluster, next, &some_op(&mut rng)).await;
    }
    tokio::time::sleep(Duration::from_secs(20)).await;
    bus.set_partition(gone, next, false);
    Ok(format!("node {gone} returned to {next} after {remade} ops"))
}

/// [`FaultKind::LateReplay`]. `Err`: the scenario did not come about, or its
/// rule was broken.
async fn late_replay(cluster: &Arc<Cluster>, op: &NsOp, inbox: bool) -> Result<String, String> {
    let ms = |n: u64| tokio::time::sleep(Duration::from_millis(n));
    let run = |node: NodeId, op: NsOp| async move {
        match directed_op(cluster, node, &op).await {
            Some(NsRet::Ok) => Ok(()),
            // (An attempt in doubt did it.)
            Some(NsRet::Enoent) if matches!(op, NsOp::Unlink(_)) => Ok(()),
            Some(NsRet::Eexist) if matches!(op, NsOp::Create(_)) => Ok(()),
            other => Err(format!("{op:?} on node {node}: {other:?}")),
        }
    };
    let names = ["f1".to_string(), "f2".to_string()];
    let ids = cluster.ids();
    let (old, new) = (ids[0], ids[0] + 1);
    for f in &names {
        run(old, NsOp::Create(f.clone())).await?;
    }
    quiescent(cluster).await?;
    let holder = read_lease(&cluster.env.bucket).await.map(|l| l.holder);
    if holder != Some(old) {
        return Err(format!("node {old} is not the holder: {holder:?}"));
    }
    cluster.env.bucket.set_cut(old, true);
    run(old, op.clone()).await?;
    let disk = cluster.crash(old);
    cluster.env.bucket.set_cut(old, false);
    if constellation_authority::Replica::journal_len(&*disk).map_err(|e| e.to_string())? == 0 {
        return Err("the op shipped before the crash".into());
    }
    // (Its client's first op makes it claim the lease.)
    cluster.restart(new, None);
    let mut inos = Vec::new();
    for f in &names {
        run(new, NsOp::Unlink(f.clone())).await?;
        run(new, NsOp::Create(f.clone())).await?;
        let ino = cluster.get(new).meta.child_ino(ROOT_INO, f);
        inos.push(ino.map_err(|e| e.to_string())?.ok_or("not created")?);
    }
    cluster.env.bus.set_partition(old, new, inbox);
    cluster.host_resumed(old).await;
    cluster.restart(old, Some(disk));
    let mut queued = false;
    for _ in 0..600 {
        let waiting = !cluster
            .get(old)
            .meta
            .pending_replays()
            .map_err(|e| e.to_string())?
            .is_empty();
        if queued && !waiting {
            break;
        }
        queued |= waiting;
        ms(50).await;
    }
    cluster.env.bus.set_partition(old, new, false);
    if !queued {
        return Err("the op was not queued for replay".into());
    }
    quiescent(cluster).await?;
    for n in [old, new] {
        for (f, ino) in names.iter().zip(&inos) {
            let now = cluster.get(n).meta.child_ino(ROOT_INO, f);
            let now = now.map_err(|e| e.to_string())?;
            if now != Some(*ino) {
                return Err(format!(
                    "a late replay of {op:?} (inbox {inbox}) touched the newer {f}: inode \
                     {ino} was made there, node {n} has {now:?}"
                ));
            }
        }
    }
    Ok(format!(
        "node {old} returned to {new}: the newer files stayed"
    ))
}

/// Plan 46 M0.3 (`Step::TruncCommit`): the open with `O_TRUNC` (a size-only
/// `Setattr`) and the close that commits the written file (a `SetManifest`),
/// two client ops in sequence, both recorded in `Cluster::trunc`.
async fn trunc_commit(
    cluster: &Arc<Cluster>,
    node: NodeId,
    thread: u64,
    name: &str,
    abandoned: &Arc<Mutex<HashSet<Rid>>>,
) {
    let mut waited = 0;
    while !cluster.get(node).alive() && waited < 60_000 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        waited += 100;
    }
    let handle = cluster.get(node);
    if !handle.alive() {
        return;
    }
    let (parent, leaf) = split_name(&handle.meta, name);
    let Some(ino) = handle.meta.child_ino(parent, &leaf).ok().flatten() else {
        // The name is not here (its create was refused for good).
        return;
    };
    let truncate = MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    };
    let t_rid = handle.next_rid();
    let t = submit_until_answered(cluster, node, thread, t_rid, truncate, abandoned).await;
    let mut rec = super::history::TruncRec {
        name: name.to_string(),
        truncated: matches!(t, Some(MutateOutcome::Accepted { .. })),
        committed: false,
        manifest: None,
    };
    let handle = cluster.get(node);
    if !handle.alive() {
        cluster.trunc.lock().unwrap().push(rec);
        return;
    }
    let m_rid = handle.next_rid();
    if let Some(commit) = write_op(cluster, node, m_rid, name) {
        if let MutateOp::SetManifest { manifest, .. } = &commit {
            rec.manifest = Some(manifest.clone());
        }
        let m = submit_until_answered(cluster, node, thread, m_rid, commit, abandoned).await;
        rec.committed = matches!(m, Some(MutateOutcome::Accepted { .. }));
    }
    cluster.trunc.lock().unwrap().push(rec);
}

/// Fix "capture under an epoch hold": after each `Create`, with `ratio`,
/// a write of the file (`Step::Write`). Drawn from its own generator, so
/// a config without writes replays exactly the schedules it had.
fn with_writes(rng: &mut StdRng, steps: Vec<Step>, ratio: f64) -> Vec<Step> {
    if ratio <= 0.0 {
        return steps;
    }
    let mut out = Vec::new();
    for step in steps {
        let created = match &step {
            Step::Op(NsOp::Create(n)) => Some(n.clone()),
            _ => None,
        };
        out.push(step);
        if let Some(name) = created {
            if rng.random_bool(ratio.min(1.0)) {
                out.push(Step::Write(name));
            }
        }
    }
    out
}

/// Plan 45 §12 O2: the journal row each completed rid's `Completed`
/// record was shipped from (`history::JournalOrder`): a segment's `rows`
/// pair with its non-`Atime` records.
fn journal_order(oracle: &check::Oracle) -> super::history::JournalOrder {
    journal_rows(oracle.completed_at.iter(), oracle)
}

/// The journal rows of the `Refused` rows the session check places
/// (`Oracle::refused_at`), as [`journal_order`] numbers completions.
fn refused_journal_order(oracle: &check::Oracle) -> super::history::JournalOrder {
    journal_rows(
        oracle.refused_at.iter().map(|(rid, (at, _))| (rid, at)),
        oracle,
    )
}

/// ADR-55/59 (lcres ruling B): every completed rid whose `Completed` the log
/// carries as a row of a stream its root minted for itself, in a segment of
/// another tenure than the one that first journaled the row under its lease
/// (`Oracles::own_stream_rows`): the deposed root resumed the stream to its
/// successor. Value: that first row, `(epoch, node, journal seq)`.
fn resumed_own_stream_rows(
    oracle: &check::Oracle,
    oracles: &super::oracle::Oracles,
) -> HashMap<Rid, (u64, u64, u64)> {
    let own = oracles.own_stream_rows.lock().unwrap();
    let mut out = HashMap::new();
    for (rid, (seq, idx)) in &oracle.completed_at {
        let Some(seg) = oracle.unfenced.get(seq) else {
            continue;
        };
        let j = seg.records[..*idx]
            .iter()
            .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
            .count();
        let Some(&(gen, sidx)) = seg.origins.get(j).filter(|o| o.0 != 0) else {
            continue;
        };
        if let Some(&(epoch, node, first)) = own.get(&(gen, sidx)) {
            if (epoch, node) != (seg.epoch, seg.node) {
                out.insert(*rid, (epoch, node, first));
            }
        }
    }
    out
}

/// The sequencer of each completed rid (`session::SequencerOf`): its
/// row's tenure and origin generation (`seg.origins`).
fn sequencer_order(oracle: &check::Oracle) -> super::session::SequencerOf {
    let mut out = super::session::SequencerOf::new();
    for (rid, (seq, idx)) in &oracle.completed_at {
        let Some(seg) = oracle.unfenced.get(seq) else {
            continue;
        };
        let j = seg.records[..*idx]
            .iter()
            .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
            .count();
        if seg.rows.get(j).is_some() {
            let gen = seg.origins.get(j).map_or(0, |o| o.0);
            out.insert(*rid, (seg.epoch, seg.node, gen));
        }
    }
    out
}

fn journal_rows<'a>(
    at: impl Iterator<Item = (&'a Rid, &'a (u64, usize))>,
    oracle: &check::Oracle,
) -> super::history::JournalOrder {
    let mut out = super::history::JournalOrder::new();
    // ADR-59: a transaction a takeover re-shipped from its predecessor's
    // tail begins with `TailOf { epoch, jseq, .. }`: the tenure that first held
    // it, `(epoch, the epoch's node, jseq)` (the node of any unfenced
    // segment of that epoch, 0 when none is left), is its origin row. The
    // gate's own segment carries no rows list, and then the origin is all
    // the row has; a segment that lists it numbers it in the successor's
    // journal, which is the row of the shipping tenure.
    let mut node_of: HashMap<u64, u64> = HashMap::new();
    for seg in oracle.unfenced.values() {
        node_of.entry(seg.epoch).or_insert(seg.node);
    }
    for (rid, (seq, idx)) in at {
        let Some(seg) = oracle.unfenced.get(seq) else {
            continue;
        };
        let tail = |back: usize| match idx.checked_sub(back).and_then(|i| seg.records.get(i)) {
            Some(LogRecord::TailOf { epoch, jseq, .. }) => Some((*epoch, *jseq)),
            _ => None,
        };
        let tailed = match seg.records.get(*idx) {
            Some(LogRecord::Refused { .. }) => tail(1),
            _ => tail(1).or_else(|| tail(2)),
        }
        .map(|(epoch, jseq)| (epoch, node_of.get(&epoch).copied().unwrap_or(0), jseq));
        let j = seg.records[..*idx]
            .iter()
            .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
            .count();
        match (seg.rows.get(j), tailed) {
            (Some(row), tailed) => {
                out.insert(*rid, (seg.epoch, seg.node, *row));
                if let Some(origin) = tailed {
                    out.insert_origin(*rid, origin);
                }
            }
            (None, Some(origin)) => {
                out.insert(*rid, origin);
            }
            (None, None) => {}
        }
    }
    out
}

/// A root that is gone for good takes no change with it that it confirmed
/// while its lease listed a backup. Asked however the run ended: the checks
/// of a run that waits count a dead node's disk as a copy, and with no new
/// holder there are none.
async fn root_took_changes(
    cluster: &Cluster,
    bucket: &Bucket,
    oracles: &super::oracle::Oracles,
    history: &History,
    oracle: &check::Oracle,
    report: &mut Report,
) -> Option<String> {
    let up = |id: NodeId| cluster.ids().contains(&id) && cluster.get(id).alive();
    let ok: HashSet<Rid> = history
        .returned()
        .into_iter()
        .filter(|(_, ret)| *ret == NsRet::Ok)
        .map(|(rid, _)| rid)
        .collect();
    // (With whatever code; `Oracle::refused_at` has only two of them.)
    let refused: HashSet<Rid> = (oracle.unfenced.values())
        .flat_map(|seg| &seg.records)
        .filter_map(|r| match r {
            LogRecord::Refused { rid, .. } => Some(*rid),
            _ => None,
        })
        .collect();
    let kept = |rid: Rid| {
        oracle.completed_at.contains_key(&rid)
            || !refused.contains(&rid)
                && (cluster.ids().into_iter().filter(|id| up(*id)))
                    .any(|id| super::node::meta_completes_rid(&cluster.get(id).meta, rid))
    };
    let (judged, lost) = super::oracle::gone_with_the_root(
        &oracles.beside_backup.lock().unwrap(),
        up,
        |rid| ok.contains(&rid),
        kept,
    );
    let taken_over = read_lease(bucket).await.is_some_and(|l| up(l.holder));
    report.gone_root_judged = if taken_over { judged } else { 0 };
    let first = lost.first()?;
    Some(format!(
        "lost_with_the_root: {} of {judged} change(s) a root confirmed while its lease \
         listed a backup are in no log and on no node that is up, the root gone for good; \
         the first: {:?} of node {}, confirmed at {} ms beside backup(s) {:?}, judged {:?}",
        lost.len(),
        first.rid,
        first.node,
        first.at_ms,
        first.backups,
        first.judged,
    ))
}

/// With `AUTHORITY_SIM_ORACLE_DEBUG`: the ops without an answer, and what each
/// node that is up holds and waits for at the end of the run.
fn print_end_views(cluster: &Cluster, history: &History) {
    use super::history::HistEvt;
    if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_none() {
        return;
    }
    let events = history.events();
    let answered: HashSet<Rid> = (events.iter())
        .filter_map(|e| match e {
            HistEvt::Return { rid, .. } => Some(*rid),
            _ => None,
        })
        .collect();
    for e in &events {
        if matches!(e, HistEvt::Invoke { rid, .. } if !answered.contains(rid)) {
            eprintln!("END-OPEN {e:?}");
        }
    }
    for id in cluster.ids() {
        let n = cluster.get(id);
        if n.alive() {
            let v = n.view();
            eprintln!(
                "END-VIEW node {id}: gens {:?} lease-wait {:?} held_epoch {:?} lost {} s3_held {:?} table {:?}",
                v.delegation.gens,
                v.ack.waiting_for_group,
                v.held_epoch,
                v.lost,
                v.s3_held,
                n.meta
                    .delegation_table()
                    .iter()
                    .map(|d| (d.gen, d.node))
                    .collect::<Vec<_>>()
            );
        }
    }
}

/// The execution identity of every completed rid and every `Refused` row
/// (`session::ExecIdentity`): `(epoch, journal seq)` of the journal that
/// first held its transaction. A transaction a takeover re-shipped from its
/// predecessor's tail begins with `TailOf { epoch, jseq, .. }` (kept through any
/// number of re-ships), the transaction's first record: it is the record
/// right before a `Refused` (`TailOf`, `Refused`), and one or two before a
/// `Completed`, which sits right behind the transaction's first record
/// (`append_tx`): `TailOf`, first record, `Completed`. Only those places
/// count, never a scan back (a `TailOf` an earlier transaction without a rid
/// began would lend its key to a successor's own transaction); every other
/// row is its own tenure's `(seg.epoch, row)`.
///
/// The order by identity assumes one sequencer at a time and one shipping
/// node per epoch. It serves `session::ExecIdentity` only (the real-time
/// and linearization orders use [`journal_rows`]). Empty when one epoch's
/// segments come from two nodes, when any segment carries a delegation's
/// origin, or when a rid has no identity.
fn exec_identity(oracle: &check::Oracle) -> super::session::ExecIdentity {
    let mut out = super::session::ExecIdentity::new();
    let mut node_of: HashMap<u64, u64> = HashMap::new();
    for seg in oracle.unfenced.values() {
        if seg.origins.iter().any(|o| o.0 != 0)
            || *node_of.entry(seg.epoch).or_insert(seg.node) != seg.node
        {
            return out;
        }
    }
    let rows = oracle
        .completed_at
        .iter()
        .chain(oracle.refused_at.iter().map(|(rid, (at, _))| (rid, at)));
    for (rid, (seq, idx)) in rows {
        let Some(seg) = oracle.unfenced.get(seq) else {
            return super::session::ExecIdentity::new();
        };
        let j = seg.records[..*idx]
            .iter()
            .filter(|rec| !matches!(rec, LogRecord::Atime { .. }))
            .count();
        let Some(row) = seg.rows.get(j) else {
            return super::session::ExecIdentity::new();
        };
        let tail = |back: usize| match idx.checked_sub(back).and_then(|i| seg.records.get(i)) {
            Some(LogRecord::TailOf { epoch, jseq, .. }) => Some((*epoch, *jseq)),
            _ => None,
        };
        let id = match seg.records.get(*idx) {
            Some(LogRecord::Refused { .. }) => tail(1),
            _ => tail(1).or_else(|| tail(2)),
        }
        .unwrap_or((seg.epoch, *row));
        out.entry(*rid).or_insert(id);
    }
    out
}

/// Plan 45 follow-up: a rename that completed in the log without its
/// `Rename` record found both names on one inode (a hard link, POSIX's
/// no-op): it becomes `NsOp::Same` for the checks, which cannot tell
/// names of one inode apart from names of two. The log is the witness:
/// an executed rename's record sits directly before its `Completed`.
fn same_inode_renames(
    events: Vec<super::history::HistEvt>,
    oracle: &check::Oracle,
) -> Vec<super::history::HistEvt> {
    use super::history::HistEvt;
    let leaf = |n: &str| n.rsplit('/').next().unwrap_or(n).to_string();
    let executed = |rid: &Rid, a: &str, b: &str| -> bool {
        let Some((seq, idx)) = oracle.completed_at.get(rid) else {
            return true;
        };
        let Some(seg) = oracle.unfenced.get(seq) else {
            return true;
        };
        let renames = |rec: Option<&LogRecord>| {
            rec.is_some_and(|rec| {
                matches!(rec, LogRecord::Rename { name, new_name, .. }
                    if *name == leaf(a) && *new_name == leaf(b))
            })
        };
        // (An adopted tail's transaction is `TailOf`, `Completed`, then its
        // records: the rename follows the completion.)
        renames(idx.checked_sub(1).and_then(|i| seg.records.get(i)))
            || (idx
                .checked_sub(1)
                .and_then(|i| seg.records.get(i))
                .is_some_and(|rec| matches!(rec, LogRecord::TailOf { .. }))
                && renames(seg.records.get(idx + 1)))
    };
    events
        .into_iter()
        .map(|e| match e {
            HistEvt::Invoke {
                thread,
                rid,
                op: NsOp::Rename(a, b),
            } if !executed(&rid, &a, &b) => HistEvt::Invoke {
                thread,
                rid,
                op: NsOp::Same(a, b),
            },
            other => other,
        })
        .collect()
}

/// Plan 45 follow-up (`SimConfig::link_ratio`): after each op, with
/// `ratio`, a `Link` or an `Exchange` (half each) of two distinct names
/// of this client's plan in the op's directory. Drawn from its own
/// generator, like `with_writes`.
///
/// Plan 45 §12 O2: with `cross` of those, the op goes across directories
/// instead: a `Link`, `Rename` or `Exchange` (a third each, either way
/// round) between the op's name and `f<i>` (`i < names`, the names
/// `gen_ops_in` gives every directory's clients) of another directory in
/// `dirs`. `cross` 0 draws nothing more, so its schedules are the ones
/// `+links` had before.
fn with_links(
    rng: &mut StdRng,
    steps: Vec<Step>,
    ratio: f64,
    cross: f64,
    dirs: &[String],
    names: usize,
) -> Vec<Step> {
    if ratio <= 0.0 {
        return steps;
    }
    let mut pool: Vec<String> = steps
        .iter()
        .filter_map(|s| match s {
            Step::Op(NsOp::Create(n) | NsOp::Unlink(n) | NsOp::Rename(n, _)) => Some(n.clone()),
            _ => None,
        })
        .collect();
    pool.sort();
    pool.dedup();
    let mut out = Vec::new();
    for step in steps {
        let at = match &step {
            Step::Op(NsOp::Create(n) | NsOp::Unlink(n) | NsOp::Rename(n, _)) => Some(n.clone()),
            _ => None,
        };
        out.push(step);
        let Some(a) = at else {
            continue;
        };
        if !rng.random_bool(ratio.min(1.0)) {
            continue;
        }
        let others: Vec<&String> = dirs.iter().filter(|d| d.as_str() != dir_of(&a)).collect();
        if cross > 0.0 && !others.is_empty() && rng.random_bool(cross.min(1.0)) {
            let d = others.choose(rng).unwrap();
            let i = rng.random_range(0..names.max(1));
            let b = if d.is_empty() {
                format!("f{i}")
            } else {
                format!("{d}/f{i}")
            };
            let (a, b) = if rng.random_bool(0.5) { (a, b) } else { (b, a) };
            out.push(Step::Op(match rng.random_range(0..3) {
                0 => NsOp::Link(a, b),
                1 => NsOp::Rename(a, b),
                _ => NsOp::Exchange(a, b),
            }));
            continue;
        }
        let siblings: Vec<&String> = pool
            .iter()
            .filter(|n| **n != a && dir_of(n) == dir_of(&a))
            .collect();
        let Some(b) = siblings.choose(rng).map(|b| (*b).clone()) else {
            continue;
        };
        let (a, b) = if rng.random_bool(0.5) { (a, b) } else { (b, a) };
        out.push(Step::Op(if rng.random_bool(0.5) {
            NsOp::Link(a, b)
        } else {
            NsOp::Exchange(a, b)
        }));
    }
    out
}

/// The op behind a `Step::Write`: the file's manifest naming one fresh
/// chunk, dirty on `node` (the world's dirty set plus the node's own
/// `pending_upload` row, as the FUSE close leaves them). `None` when the
/// name is not in the local replica.
fn write_op(cluster: &Cluster, node: NodeId, rid: Rid, name: &str) -> Option<MutateOp> {
    let handle = cluster.get(node);
    let (parent, leaf) = split_name(&handle.meta, name);
    let ino = handle.meta.child_ino(parent, &leaf).ok().flatten()?;
    let hash = ChunkHash::of(
        format!(
            "chunk:{}:{}:{}:{}",
            cluster.env.seed, rid.node, rid.incarnation, rid.seq
        )
        .as_bytes(),
    );
    cluster.env.world.write(node, hash);
    handle.meta.add_pending_upload(&hash, ino).ok()?;
    Some(MutateOp::SetManifest {
        ino,
        base_manifest: None,
        manifest: ChunkWorld::manifest(hash),
        size: CHUNK_SIZE as u64,
        mtime_ns: None,
        ctime_ns: None,
    })
}

/// Plan 30 §M14: interleave lock steps with `steps` (after each op, with
/// `lock_ratio`); a config without locks draws nothing.
fn with_locks(rng: &mut StdRng, steps: Vec<Step>, cfg: &SimConfig, upgrader: bool) -> Vec<Step> {
    if cfg.lock_files == 0 || cfg.lock_ratio <= 0.0 {
        return steps;
    }
    let mut out = Vec::new();
    for step in steps {
        let op = matches!(step, Step::Op(_));
        out.push(step);
        if op && rng.random_bool(cfg.lock_ratio.min(1.0)) {
            let mode = if rng.random_bool(cfg.lock_shared_ratio.clamp(0.0, 1.0)) {
                constellation_meta::locks::LockMode::Shared
            } else {
                constellation_meta::locks::LockMode::Exclusive
            };
            let file = rng.random_range(0..cfg.lock_files);
            let blocking = !rng.random_bool(cfg.lock_nonblocking_ratio.clamp(0.0, 1.0));
            let ios = rng.random_range(cfg.lock_ios.0..=cfg.lock_ios.1);
            let io_ms = rng.random_range(cfg.lock_io_ms.0..=cfg.lock_io_ms.1);
            let upgrade = cfg.lock_upgrade_ratio > 0.0
                && upgrader
                && blocking
                && mode == constellation_meta::locks::LockMode::Shared
                && rng.random_bool(cfg.lock_upgrade_ratio.min(1.0));
            out.push(Step::Lock(super::locks::LockStep {
                file,
                mode,
                blocking,
                ios,
                io_ms,
                write: cfg.lock_writes && mode == constellation_meta::locks::LockMode::Exclusive,
                upgrade,
            }));
            if cfg.lock_unlink_ratio > 0.0 && rng.random_bool(cfg.lock_unlink_ratio.min(1.0)) {
                out.push(Step::Op(NsOp::Unlink(lock_file_name(cfg, file))));
            }
        }
    }
    out
}

fn gen_faults(rng: &mut StdRng, cfg: &SimConfig, horizon_ms: u64) -> Vec<ScheduledFault> {
    let mut out = Vec::new();
    for _ in 0..cfg.random_faults {
        let at_ms = rng.random_range(500..horizon_ms.max(600));
        let node = rng.random_range(1..=cfg.nodes);
        let other = if cfg.nodes > 1 {
            let mut o = rng.random_range(1..=cfg.nodes);
            while o == node {
                o = rng.random_range(1..=cfg.nodes);
            }
            o
        } else {
            node
        };
        let kind = match rng.random_range(0..8) {
            // A restart always keeps its state dir: a node whose journal
            // is gone comes back under a new id (`JoinFresh`), never as
            // the same node with an empty journal — which production
            // refuses as "state dir reuse or id collision".
            0 | 1 => FaultKind::CrashHolder {
                restart_ms: Some(rng.random_range(1_000..8_000)),
                keep_journal: true,
            },
            2 => {
                if rng.random_bool(0.3) && cfg.join_fresh {
                    FaultKind::JoinFresh
                } else {
                    FaultKind::CrashNode {
                        node,
                        restart_ms: Some(rng.random_range(1_000..8_000)),
                        keep_journal: true,
                    }
                }
            }
            3 => FaultKind::Partition {
                a: node,
                b: other,
                for_ms: rng.random_range(500..6_000),
            },
            4 => FaultKind::CutS3 {
                node,
                for_ms: rng.random_range(300..3_000),
            },
            5 => FaultKind::Pause {
                node,
                for_ms: rng.random_range(300..7_000),
            },
            6 => FaultKind::SlowReplies {
                delay_ms: rng.random_range(500..1_500),
                for_ms: rng.random_range(1_000..5_000),
            },
            _ => {
                let fault = *[
                    Fault::Status(500),
                    Fault::Timeout,
                    Fault::AppliedThen(500),
                    Fault::AppliedThenTimeout,
                    Fault::Status(409),
                ]
                .choose(rng)
                .unwrap();
                let (op, pattern) = *[
                    (OpKind::Put, "log/"),
                    (OpKind::Put, "leases/"),
                    (OpKind::Get, "log/"),
                    (OpKind::Get, "leases/"),
                ]
                .choose(rng)
                .unwrap();
                FaultKind::S3Rule(Rule::new(
                    None,
                    op,
                    pattern,
                    When::Random(rng.random_range(0.02..0.25)),
                    fault,
                ))
            }
        };
        out.push(ScheduledFault { at_ms, kind });
    }
    out
}

/// How long a holder of `cfg` may have no backup listed while a peer could be
/// one ([`SimConfig::keeps_backups`]): a bring-up that the longest lag of the
/// fault plan spoils once. The candidate is given up after the
/// acknowledgement timeout plus the lag window, is not asked again for the
/// first back-off (twice `backup_reconfig_min_ms`,
/// `core::backup::candidate_backoff_ms`), and the lag comes on top.
pub fn backup_gap_bound_ms(cfg: &SimConfig) -> i64 {
    let core = (cfg.core)(1, 1);
    let lag = cfg
        .faults
        .iter()
        .filter_map(|f| match f.kind {
            FaultKind::RuntimeLag { for_ms, .. } => Some(for_ms.1),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    (core.backup_ack_timeout_ms + core.backup_takeover_ms + 2 * core.backup_reconfig_min_ms + lag)
        as i64
}

/// Whether a configuration injects clock faults, skew, offsets or rates of
/// its own, or allows no seal at all (`live_holder`: a rebooted or suspended
/// holder is silent and is rightly sealed): the default mix leaves it alone.
fn injects_clock_faults(cfg: &SimConfig) -> bool {
    cfg.live_holder
        || !cfg.node_rates.is_empty()
        || cfg.clock_skew_ms != 0
        || !cfg.clock_offsets.is_empty()
        || cfg.wall_follows_rate
        || cfg.faults.iter().any(|f| {
            matches!(
                f.kind,
                FaultKind::ClockStep { .. }
                    | FaultKind::RateSkew { .. }
                    | FaultKind::Suspend { .. }
                    | FaultKind::SuspendWhenReleaseHeld { .. }
                    | FaultKind::DarkOnAnswer { suspend: true, .. }
                    | FaultKind::RebootNode { .. }
                    | FaultKind::CrashHolderStepped { .. }
                    | FaultKind::CrashHolderWhileLockedStepped { .. }
                    | FaultKind::PartitionLockerStepped { .. }
            )
        })
}

/// Plan 43 C7b (commit 9): the largest wall step the default mix draws, and
/// the most a node's steps add up to, in ms. Since C7b no cross-node compare
/// assumes an offset bound, so a step is limited by what the run can take
/// (ten seconds: longer than a lease's TTL); where directories are delegated
/// and locks taken, the lock cut and the barriers across a delegation
/// (plan 43 Appendix B rows 9 and 30) still compare walls until C7b's
/// commit 8 (after C4), and the steps and offsets stay within the margin's
/// half as C7a left them.
pub fn mix_step_bound_ms(cfg: &SimConfig) -> (i64, i64) {
    if offsets_wait_for_the_root_anchored_cut(cfg) {
        (150, 200)
    } else {
        (cfg.clock_mix_step_ms, cfg.clock_mix_step_ms)
    }
}

/// Whether the configuration has a lock cut or barriers across a delegation
/// (rows 9 and 30: C7b's commit 8, after C4).
fn offsets_wait_for_the_root_anchored_cut(cfg: &SimConfig) -> bool {
    !cfg.dirs.is_empty() && cfg.lock_files > 0
}

/// Plan 43 C7b (commit 9): the default mix's constant clock offsets of one
/// run: every node's wall off by a draw in `[-2 TTL, +2 TTL]` (the lease's TTL
/// from the configuration), from a stream of its own so the draws of
/// [`gen_clock_mix`] and `gen_faults` do not move. Empty where the mix is
/// off (a configuration with clock faults, skew, offsets or rates of its own,
/// or `clock_faults: false`) and where the lock cut still compares walls
/// across a delegation (see [`mix_step_bound_ms`]).
pub fn gen_clock_offsets(cfg: &SimConfig, seed: u64) -> Vec<(NodeId, i64)> {
    if !cfg.clock_faults
        || !cfg.clock_mix_offsets
        || cfg.nodes == 0
        || injects_clock_faults(cfg)
        || offsets_wait_for_the_root_anchored_cut(cfg)
    {
        return Vec::new();
    }
    let mut rng = StdRng::seed_from_u64(seed ^ 0xC7B0_0FF5);
    let ttl = (cfg.core)(1, 1).ttl_ms as i64;
    (1..=cfg.nodes)
        .map(|n| (n, rng.random_range(-2 * ttl..=2 * ttl)))
        .collect()
}

/// Plan 43 C7a (commit 6): the default clock-fault mix of one run
/// ([`SimConfig::clock_faults`]): the nodes' constant rates and the timed
/// faults. Drawn from a stream of its own, seeded from the run's, so the
/// draws `gen_faults` makes do not move.
pub fn gen_clock_mix(
    cfg: &SimConfig,
    seed: u64,
    horizon_ms: u64,
) -> (Vec<(NodeId, i64)>, Vec<ScheduledFault>) {
    let mut rates = Vec::new();
    let mut out = Vec::new();
    if !cfg.clock_faults || cfg.nodes == 0 || injects_clock_faults(cfg) {
        return (rates, out);
    }
    let mut rng = StdRng::seed_from_u64(seed ^ 0xC7A0_C10C);
    let budget = cfg.rate_budget_ppm.min(1_000) as i64;
    if budget > 0 {
        for n in 1..=cfg.nodes {
            rates.push((n, rng.random_range(-budget..=budget)));
        }
    }
    let (step_max, sum_max) = mix_step_bound_ms(cfg);
    let at = |rng: &mut StdRng| rng.random_range(500..horizon_ms.max(600));
    // The steps in force per node, cumulative: |sum| <= `sum_max`.
    let mut stepped: BTreeMap<NodeId, i64> = BTreeMap::new();
    let mut step = |rng: &mut StdRng, node: NodeId| -> i64 {
        let cur = stepped.entry(node).or_default();
        let ms = rng
            .random_range(-step_max..=step_max)
            .clamp(-sum_max - *cur, sum_max - *cur);
        *cur += ms;
        ms
    };
    for _ in 0..rng.random_range(0..=2) {
        let node = rng.random_range(1..=cfg.nodes);
        let ms = step(&mut rng, node);
        if ms != 0 {
            out.push(ScheduledFault {
                at_ms: at(&mut rng),
                kind: FaultKind::ClockStep {
                    who: StepOf::Node(node),
                    ms,
                },
            });
        }
    }
    if cfg.nodes > 1 && rng.random_bool(0.5) {
        let node = rng.random_range(1..=cfg.nodes);
        out.push(ScheduledFault {
            at_ms: at(&mut rng),
            kind: FaultKind::Suspend {
                who: StepOf::Node(node),
                ms: rng.random_range(300..=3_000),
            },
        });
    }
    let reboot = rng.random_bool(0.5);
    let node = rng.random_range(1..=cfg.nodes);
    let step_ms = step(&mut rng, node);
    let restart_ms = rng.random_range(300..=3_000);
    let at_ms = at(&mut rng);
    if reboot {
        out.push(ScheduledFault {
            at_ms,
            kind: FaultKind::RebootNode {
                node,
                restart_ms,
                step_ms,
            },
        });
    }
    (rates, out)
}

/// ADR-90: remember which of the generations a root is about to abandon are
/// non-stealable (sticky or designated), by the root's own kinds, before the
/// command ends them.
fn note_non_stealable(cluster: &Cluster, root: &NodeHandle, gens: &[u64]) {
    let kinds = root.view().delegation.kinds;
    let mut m = cluster.abandoned_non_stealable.lock().unwrap();
    for (g, kind, _) in kinds {
        if gens.contains(&g) && (kind == "Sticky" || kind == "Designated") {
            m.insert(g);
        }
    }
}

/// Whether nothing of a leaving node's own is left that only it has (the
/// engine's `leave::Owed`: journal rows, operations to run again, forwarded
/// ones the log does not show). An unreadable store is not settled.
fn own_rows_settled(meta: &Meta) -> bool {
    use constellation_meta::FwdKind;
    let (Ok(held), Ok(awaiting)) = (meta.unshipped(), meta.forwarded_awaiting_log()) else {
        return false;
    };
    let waits = |kind: &FwdKind| matches!(kind, FwdKind::Shadow | FwdKind::StreamedOwn);
    held.journal == 0 && held.replays == 0 && !awaiting.iter().any(|(_, kind)| waits(kind))
}

/// The way out the refusal of a leave names to a member of an epoch whose
/// carrier is gone for good: `leave --node-id <carrier>` on that member (the
/// engine's `fence_frozen_carrier`). The member leaves the epoch once it reads
/// that the lease has moved. A node down for longer than any fault that
/// restarts one is taken for gone. Returns the carrier fenced.
async fn fence_dead_carrier(cluster: &Cluster, member: &NodeHandle) -> Option<NodeId> {
    let carrier = {
        let epoch = member.shared.epoch.lock().unwrap();
        epoch.carrier.filter(|_| epoch.open)?.node
    };
    for _ in 0..100 {
        if cluster.get(carrier).alive() {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let fenced = replicix_objcas::fence_retired(cluster.env.bucket.raw(), carrier).await;
    fenced
        .is_ok_and(|partitions| !partitions.is_empty())
        .then_some(carrier)
}

async fn run_fault(cluster: Arc<Cluster>, fault: ScheduledFault, log: Arc<Mutex<Vec<String>>>) {
    tokio::time::sleep(Duration::from_millis(fault.at_ms)).await;
    let note = |s: String| log.lock().unwrap().push(s);
    match fault.kind {
        FaultKind::ShutdownHolder { restart_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} shutdown-holder: no lease yet", fault.at_ms));
                return;
            };
            let holder = lease.holder;
            if holder == 0 || !cluster.ids().contains(&holder) || !cluster.get(holder).alive() {
                note(format!(
                    "t={} shutdown-holder: holder {holder} not alive",
                    fault.at_ms
                ));
                return;
            }
            let h = cluster.get(holder);
            let done = h.control(constellation_authority::Control::Shutdown);
            let released = matches!(
                tokio::time::timeout(Duration::from_secs(10), done).await,
                Ok(Ok(Ok(_)))
            );
            cluster.judge_unmount(holder, released);
            note(format!(
                "t={} shut down holder {holder} (released {released}; restart after {restart_ms}ms)",
                cluster.env.clock.elapsed_ms()
            ));
            if !h.alive() {
                return;
            }
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(holder, Some(now + restart_ms as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(holder);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(holder).await;
            cluster.restart(holder, Some(meta));
        }
        FaultKind::ShutdownNode { node, restart_ms } => {
            let h = cluster.get(node);
            if !h.alive() {
                note(format!("t={} unmount: node {node} not alive", fault.at_ms));
                return;
            }
            let began = cluster.env.clock.elapsed_ms();
            // As the engine: it takes no more copies, and what it has a copy
            // of may still reach the log.
            let release = h.control(constellation_authority::Control::StickyRelease {
                dirs: Vec::new(),
                wait: true,
                why: constellation_authority::StickyReleaseWhy::Unmount,
            });
            let _ = tokio::time::timeout(Duration::from_secs(5), release).await;
            // (Answered by another node; held for another node.)
            let copies = || {
                let left = h.meta.unshipped();
                left.map_or([1, 1], |l| {
                    [l.awaiting_log.min(1), l.held_for_others.min(1)]
                })
            };
            let found = copies();
            for _ in 0..50 {
                if copies() == [0, 0] {
                    break;
                }
                let tail = h.control(constellation_authority::Control::TailToHead);
                let _ = tokio::time::timeout(Duration::from_secs(1), tail).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            {
                let mut unmounts = cluster.unmount_copies.lock().unwrap();
                for (sum, now) in unmounts.iter_mut().zip([found, copies()]) {
                    *sum = [sum[0] + now[0], sum[1] + now[1]];
                }
            }
            let done = h.control(constellation_authority::Control::Shutdown);
            let clean = matches!(
                tokio::time::timeout(Duration::from_secs(10), done).await,
                Ok(Ok(Ok(_)))
            );
            cluster.judge_unmount(node, clean);
            let took = cluster.env.clock.elapsed_ms().saturating_sub(began);
            cluster.unmount_ms.lock().unwrap().push(took);
            note(format!(
                "t={} unmounted node {node} after {took} ms (clean {clean})",
                cluster.env.clock.elapsed_ms()
            ));
            if !h.alive() {
                return;
            }
            let back = cluster.env.clock.wall().0 + restart_ms as i64;
            cluster.note_takedown(node, Some(back), fault.at_ms).await;
            let meta = cluster.crash(node);
            let since = cluster.env.clock.elapsed_ms();
            cluster.failovers.lock().unwrap().push((since, None));
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(node).await;
            cluster.restart(node, Some(meta));
        }
        FaultKind::FlushHolder => {
            let holder = read_lease(&cluster.env.bucket)
                .await
                .map(|l| l.holder)
                .filter(|h| *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive());
            let Some(holder) = holder else {
                note(format!("t={} flush-holder: no live holder", fault.at_ms));
                return;
            };
            let done = cluster
                .get(holder)
                .control(constellation_authority::Control::Flush);
            let flushed = matches!(
                tokio::time::timeout(Duration::from_secs(10), done).await,
                Ok(Ok(Ok(_)))
            );
            note(format!(
                "t={} holder {holder} flushed ({flushed}), asked at t={}",
                cluster.env.clock.elapsed_ms(),
                fault.at_ms
            ));
        }
        FaultKind::DelegateDir {
            dir,
            within_ms,
            sticky,
        } => {
            let t0 = cluster.env.clock.elapsed_ms();
            while cluster.env.clock.elapsed_ms() < t0 + within_ms {
                let holder = read_lease(&cluster.env.bucket)
                    .await
                    .map(|l| l.holder)
                    .filter(|h| *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive());
                if let Some(holder) = holder {
                    let h = cluster.get(holder);
                    let to = cluster
                        .ids()
                        .into_iter()
                        .find(|n| *n != holder && cluster.get(*n).alive());
                    let ino = h.meta.child_ino(ROOT_INO, &dir).ok().flatten();
                    if let (Some(to), Some(ino)) = (to, ino) {
                        let r = tokio::time::timeout(
                            Duration::from_millis(500),
                            h.control(constellation_authority::Control::Delegate {
                                dir: ino,
                                node: to,
                                sticky,
                            }),
                        )
                        .await;
                        if let Ok(Ok(Ok(_))) = r {
                            note(format!(
                                "t={} delegated {dir} to node {to} through holder {holder}",
                                cluster.env.clock.elapsed_ms()
                            ));
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            note(format!("t={} could not delegate {dir}", fault.at_ms));
        }
        FaultKind::UndelegateDir { dir, within_ms } => {
            let t0 = cluster.env.clock.elapsed_ms();
            while cluster.env.clock.elapsed_ms() < t0 + within_ms {
                let holder = read_lease(&cluster.env.bucket)
                    .await
                    .map(|l| l.holder)
                    .filter(|h| *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive());
                if let Some(holder) = holder {
                    let h = cluster.get(holder);
                    if let Some(ino) = h.meta.child_ino(ROOT_INO, &dir).ok().flatten() {
                        let r = tokio::time::timeout(
                            Duration::from_secs(5),
                            h.control(constellation_authority::Control::Undelegate { dir: ino }),
                        )
                        .await;
                        if let Ok(Ok(Ok(_))) = r {
                            note(format!(
                                "t={} undelegated {dir} through holder {holder}",
                                cluster.env.clock.elapsed_ms()
                            ));
                            return;
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            note(format!("t={} could not undelegate {dir}", fault.at_ms));
        }
        FaultKind::AbandonNode {
            node,
            force,
            within_ms,
            live,
        } => {
            let t0 = cluster.env.clock.elapsed_ms();
            let mut seen: BTreeSet<u64> = BTreeSet::new();
            if force && !live && cluster.get(node).alive() {
                // The precondition of a forced abandon (the operator has
                // confirmed the node is down) does not hold: a random fault
                // got in the way of the configuration's crash. Not an abandon.
                note(format!(
                    "t={t0} node {node} is alive: the operator does not force the abandon"
                ));
                return;
            }
            while cluster.env.clock.elapsed_ms() < t0 + within_ms {
                let root = read_lease(&cluster.env.bucket)
                    .await
                    .map(|l| l.holder)
                    .filter(|h| *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive());
                if let Some(root) = root.filter(|r| *r != node) {
                    let h = cluster.get(root);
                    let gens: Vec<u64> = h
                        .view()
                        .delegation
                        .gens
                        .iter()
                        .filter(|g| g.1 == node && !g.6)
                        .map(|g| g.2)
                        .collect();
                    seen.extend(gens.iter().copied());
                    note_non_stealable(&cluster, &h, &gens);
                    if force && !live && cluster.get(node).alive() {
                        // The root could not act while the node was down (a
                        // restarted root is no usable root for a while): the
                        // node is back, and the operator, who forces only a
                        // node it confirmed down, does not abandon it.
                        note(format!(
                            "t={} node {node} is alive again: the operator does not force the abandon",
                            cluster.env.clock.elapsed_ms()
                        ));
                        return;
                    }
                    if !gens.is_empty() {
                        let r = tokio::time::timeout(
                            Duration::from_secs(15),
                            h.control(constellation_authority::Control::Abandon {
                                target: constellation_authority::AbandonTarget::Node {
                                    node,
                                    gen: None,
                                },
                                force,
                            }),
                        )
                        .await;
                        match r {
                            Ok(Ok(Ok(answer))) => {
                                let at = cluster.env.clock.elapsed_ms();
                                {
                                    let mut m = cluster.abandoned_at.lock().unwrap();
                                    for g in &gens {
                                        m.insert(*g, at);
                                    }
                                }
                                note(format!(
                                    "t={at} repair abandon --node {node}{} on {root}: {answer:?}",
                                    if force { " --force" } else { "" }
                                ));
                                return;
                            }
                            // Refused for the heard-lately window: the
                            // operator waits and asks again.
                            Ok(Ok(Err(e))) if e.contains("--force") && !force => {
                                note(format!(
                                    "t={} repair abandon --node {node} on {root} refused (asking again): {e}",
                                    cluster.env.clock.elapsed_ms()
                                ));
                            }
                            // The node that answered is not (or no longer)
                            // the usable root: the operator asks the root
                            // there is now.
                            Ok(Ok(Err(e)))
                                if e.contains("usable root")
                                    || e.contains("no longer the root")
                                    || e.contains("not the root of generation") =>
                            {
                                note(format!(
                                    "t={} repair abandon --node {node} on {root} refused (asking again): {e}",
                                    cluster.env.clock.elapsed_ms()
                                ));
                            }
                            // The root restarted (the control's reply was
                            // dropped) or did not answer in time: the
                            // operator asks again.
                            Ok(Err(_)) | Err(_) => {
                                note(format!(
                                    "t={} repair abandon --node {node} on {root}: no answer (asking again)",
                                    cluster.env.clock.elapsed_ms()
                                ));
                            }
                            // The stream ended meanwhile (its holder's
                            // release, or an earlier try of this command
                            // whose answer was lost): nothing left to abandon.
                            // (The end is dated by this answer at the latest.)
                            Ok(Ok(Err(e))) if e.contains("no live stream") => {
                                let at = cluster.env.clock.elapsed_ms();
                                let mut m = cluster.abandoned_at.lock().unwrap();
                                for g in &seen {
                                    m.entry(*g).or_insert(at);
                                }
                                return;
                            }
                            other => {
                                cluster.operator_failures.lock().unwrap().push(format!(
                                    "t={} repair abandon --node {node} on {root} refused: {other:?}",
                                    cluster.env.clock.elapsed_ms()
                                ));
                                return;
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            note(format!(
                "t={} could not abandon node {node}'s streams",
                fault.at_ms
            ));
        }
        FaultKind::LeaveNode {
            node,
            admin,
            within_ms,
        } => {
            let t0 = cluster.env.clock.elapsed_ms();
            let keeps = cluster.leave_keeps_grants;
            // (The operator's repeated asks are noted once each: a refusal that
            // lasts is one line.)
            let mut last_asked = String::new();
            let mut suspended_once = false;
            let mut ask_note = |what: String| {
                if last_asked != what {
                    note(format!("t={} {what}", cluster.env.clock.elapsed_ms()));
                    last_asked = what;
                }
            };
            while cluster.env.clock.elapsed_ms() < t0 + within_ms {
                if cluster.retired.lock().unwrap().contains_key(&node) {
                    return;
                }
                if !admin {
                    let n = cluster.get(node);
                    if !n.alive() {
                        note(format!(
                            "t={} node {node} is down: it does not leave by itself",
                            cluster.env.clock.elapsed_ms()
                        ));
                        return;
                    }
                    let root_of = || async {
                        read_lease(&cluster.env.bucket)
                            .await
                            .map(|l| l.holder)
                            .filter(|h| {
                                *h != 0
                                    && *h != node
                                    && cluster.ids().contains(h)
                                    && cluster.get(*h).alive()
                            })
                            .or_else(|| {
                                cluster
                                    .ids()
                                    .into_iter()
                                    .find(|x| *x != node && cluster.get(*x).alive())
                            })
                    };
                    if keeps {
                        // The negative control: retired with its grants held.
                        if let Some(root) = root_of().await {
                            cluster.retire(node, root, false).await;
                        }
                        return;
                    }
                    // WP6.3 (M-1): `leave_suspend_ms`: the node is suspended
                    // while its leave runs (once per leave), so it is silent
                    // for longer than the root's `leave_note_lapse`.
                    let suspend_ms = if suspended_once {
                        0
                    } else {
                        cluster.leave_suspend_ms
                    };
                    suspended_once |= suspend_ms > 0;
                    let suspender = async {
                        if suspend_ms == 0 {
                            return std::future::pending::<()>().await;
                        }
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        note(format!(
                            "t={} suspend node {node} during its leave for {suspend_ms}ms",
                            cluster.env.clock.elapsed_ms()
                        ));
                        let now = cluster.env.clock.wall().0;
                        cluster
                            .note_takedown(node, Some(now + suspend_ms as i64), fault.at_ms)
                            .await;
                        cluster
                            .env
                            .clock_state_of(node)
                            .suspend(cluster.env.clock.elapsed_ns(), suspend_ms);
                        let until = tokio::time::Instant::now() + Duration::from_millis(suspend_ms);
                        cluster.get(node).suspend_until(until);
                        std::future::pending::<()>().await
                    };
                    let r = tokio::select! {
                        r = tokio::time::timeout(
                            Duration::from_secs(30),
                            n.control(constellation_authority::Control::ReleaseGrants),
                        ) => r,
                        () = suspender => unreachable!("the suspender never ends"),
                    };
                    match r {
                        Ok(Ok(Ok(answer))) => {
                            // (As the engine: nothing is settled without S3,
                            // which the leave waits for, 30 s at most.)
                            for _ in 0..300 {
                                if !cluster.env.bucket.is_cut(node) {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            let flushed = tokio::time::timeout(
                                Duration::from_secs(10),
                                n.control(constellation_authority::Control::Flush),
                            )
                            .await;
                            // As the engine: a node whose journal did not go
                            // out, that the lease still names or that is in
                            // a continuation epoch stays. (What it holds for
                            // others is the core's to wait for, and not looked
                            // at here.)
                            // (A lease that cannot be read may name it.)
                            let named = read_lease(&cluster.env.bucket).await.is_none_or(|l| {
                                let tail = l.inherited_tail.iter().flat_map(|t| &t.members);
                                !l.released
                                    && (l.holder == node
                                        || l.backups.iter().chain(tail).any(|n| *n == node))
                            });
                            let in_epoch = n.shared.epoch.lock().unwrap().open;
                            let settled = own_rows_settled(&n.meta);
                            if !matches!(flushed, Ok(Ok(Ok(_)))) || !settled || named || in_epoch {
                                ask_note(format!(
                                    "node {node}'s leave: {flushed:?}, settled: {settled}, named \
                                     by the lease: {named}, in an epoch: {in_epoch} (asking again)"
                                ));
                                let _ = tokio::time::timeout(
                                    Duration::from_secs(5),
                                    n.control(constellation_authority::Control::LeaveFailed),
                                )
                                .await;
                                tokio::time::sleep(Duration::from_millis(250)).await;
                                continue;
                            }
                            note(format!(
                                "t={} node {node} left: {answer:?}",
                                cluster.env.clock.elapsed_ms()
                            ));
                            if cluster.retire_delay_ms > 0 {
                                tokio::time::sleep(Duration::from_millis(cluster.retire_delay_ms))
                                    .await;
                            }
                            if let Some(root) = root_of().await {
                                cluster.retire(node, root, false).await;
                            }
                            return;
                        }
                        other => {
                            ask_note(format!("node {node}'s leave: {other:?} (asking again)"));
                            if let Some(carrier) = fence_dead_carrier(&cluster, &n).await {
                                note(format!(
                                    "t={} leave --node-id {carrier} on {node}: fenced",
                                    cluster.env.clock.elapsed_ms()
                                ));
                            }
                            // The engine's `LeaveFailed`: not leaving any more.
                            let _ = tokio::time::timeout(
                                Duration::from_secs(5),
                                n.control(constellation_authority::Control::LeaveFailed),
                            )
                            .await;
                        }
                    }
                } else {
                    if cluster.get(node).alive() && !keeps {
                        // The operator retires a node it has confirmed is
                        // down: not one that is up (a random fault restarted it).
                        note(format!(
                            "t={} node {node} is up: the operator does not retire it",
                            cluster.env.clock.elapsed_ms()
                        ));
                        return;
                    }
                    // The root, as the lease names it; with none alive and
                    // `leave_asks_any`, any other node (a follower must refuse
                    // a dead root's retirement until a root has taken over).
                    let lease_root = read_lease(&cluster.env.bucket)
                        .await
                        .map(|l| l.holder)
                        .filter(|h| *h != 0 && *h != node && cluster.get(*h).alive());
                    let target = lease_root.or_else(|| {
                        cluster.leave_asks_any.then(|| {
                            cluster
                                .ids()
                                .into_iter()
                                .find(|n| *n != node && cluster.get(*n).alive())
                        })?
                    });
                    let Some(target) = target else {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        continue;
                    };
                    if keeps {
                        cluster.retire(node, target, true).await;
                        return;
                    }
                    let h = cluster.get(target);
                    let r = tokio::time::timeout(
                        Duration::from_secs(60),
                        h.control(constellation_authority::Control::EndGrantsOf { node }),
                    )
                    .await;
                    match r {
                        Ok(Ok(Ok(answer))) => {
                            note(format!(
                                "t={} leave --node-id {node} on {target}: {answer:?}",
                                cluster.env.clock.elapsed_ms()
                            ));
                            cluster.retire(node, target, true).await;
                            return;
                        }
                        Ok(Ok(Err(e)))
                            if e.contains("holds a sticky grant on")
                                || e.contains("is still the backup of node") =>
                        {
                            cluster.leave_driver.lock().unwrap().refused += 1;
                            note(format!(
                                "t={} leave --node-id {node} on {target} refused: {e}",
                                cluster.env.clock.elapsed_ms()
                            ));
                            // The operator abandons the dead node's streams on the
                            // root, then leaves again. (Not the node that said
                            // it is no usable root: that one asks again.)
                            if lease_root == Some(target) {
                                // The streams the root lists for the node: an
                                // abandon that ends them dates them, as
                                // `AbandonNode` does (the end-of-run
                                // allowance of the rows only the dead node
                                // held).
                                let gens: Vec<u64> = h
                                    .view()
                                    .delegation
                                    .gens
                                    .iter()
                                    .filter(|g| g.1 == node && !g.6)
                                    .map(|g| g.2)
                                    .collect();
                                note_non_stealable(&cluster, &h, &gens);
                                let r = tokio::time::timeout(
                                    Duration::from_secs(15),
                                    h.control(constellation_authority::Control::Abandon {
                                        target: constellation_authority::AbandonTarget::Node {
                                            node,
                                            gen: None,
                                        },
                                        force: true,
                                    }),
                                )
                                .await;
                                cluster.leave_driver.lock().unwrap().abandons += 1;
                                if matches!(r, Ok(Ok(Ok(_)))) {
                                    let at = cluster.env.clock.elapsed_ms();
                                    let mut m = cluster.abandoned_at.lock().unwrap();
                                    for g in &gens {
                                        m.insert(*g, at);
                                    }
                                }
                                note(format!(
                                    "t={} repair abandon --node {node} --force on {target}: {r:?}",
                                    cluster.env.clock.elapsed_ms()
                                ));
                            }
                        }
                        other => {
                            if matches!(&other, Ok(Ok(Err(e))) if e.contains(GROUP_LOSS)) {
                                cluster.leave_driver.lock().unwrap().told_loss += 1;
                            }
                            ask_note(format!(
                                "leave --node-id {node} on {target}: {other:?} (asking again)"
                            ));
                        }
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            cluster.operator_failures.lock().unwrap().push(format!(
                "t={} the leave of node {node} did not complete in {within_ms} ms",
                fault.at_ms
            ));
        }
        FaultKind::CrashHolder {
            restart_ms,
            keep_journal,
        } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} crash-holder: no lease yet", fault.at_ms));
                return;
            };
            let holder = lease.holder;
            if holder == 0 || !cluster.ids().contains(&holder) || !cluster.get(holder).alive() {
                note(format!(
                    "t={} crash-holder: holder {holder} not alive",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} crash holder {holder} (restart {restart_ms:?}, keep_journal {keep_journal})",
                fault.at_ms
            ));
            cluster
                .failovers
                .lock()
                .unwrap()
                .push((cluster.env.clock.elapsed_ms(), None));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(holder, restart_ms.map(|r| now + r as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(holder);
            if let Some(after) = restart_ms {
                tokio::time::sleep(Duration::from_millis(after)).await;
                cluster.host_resumed(holder).await;
                cluster.restart(holder, keep_journal.then_some(meta));
            }
        }
        FaultKind::CrashNode {
            node,
            restart_ms,
            keep_journal,
        } => {
            if !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} crash node {node} (restart {restart_ms:?}, keep_journal {keep_journal})",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, restart_ms.map(|r| now + r as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(node);
            if let Some(after) = restart_ms {
                tokio::time::sleep(Duration::from_millis(after)).await;
                cluster.host_resumed(node).await;
                cluster.restart(node, keep_journal.then_some(meta));
            }
        }
        FaultKind::LateReplay { op, inbox } => match late_replay(&cluster, &op, inbox).await {
            Ok(done) => note(format!("late replay: {done}")),
            Err(e) => cluster
                .operator_failures
                .lock()
                .unwrap()
                .push(format!("late_replay: {e}")),
        },
        FaultKind::LateReplays(way) => match late_replays(&cluster, way).await {
            Ok(done) => note(format!("late replays: {done}")),
            Err(e) => cluster
                .operator_failures
                .lock()
                .unwrap()
                .push(format!("late_replays: {e}")),
        },
        FaultKind::SnapshotState { node } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} copy node {node}'s state directory",
                fault.at_ms
            ));
            let copy = cluster
                .get(node)
                .meta
                .fork_for_tests()
                .expect("copy a state directory");
            cluster
                .state_copies
                .lock()
                .unwrap()
                .insert(node, Arc::new(copy));
        }
        FaultKind::RestoreState { node, restart_ms } => {
            let Some(copy) = cluster.state_copies.lock().unwrap().remove(&node) else {
                return;
            };
            if !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} crash node {node}, restart over the older copy of its state directory ({restart_ms} ms)",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + restart_ms as i64), fault.at_ms)
                .await;
            cluster.crash(node);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(node).await;
            // The mount judges the directory before it starts: behind the
            // registry's record it is refused, whatever it holds
            // (nothing is written), and the operator's answer is a fresh
            // state directory under a new node id: this run takes the node
            // down for good. What the copy held is then not replayed by
            // anyone, which is the point: the lost process may have executed
            // it, and the acknowledged writes it stands for are the lost
            // process's, in its (lost) journal or already in the log.
            let landed = |m: &Meta| m.mount_nonces().expect("the mount nonces").0;
            let behind = landed(&copy) != landed(&cluster.get(node).meta);
            let mounted = super::node::adopt_mount_in_registry(&cluster.env, node, &copy);
            assert_eq!(
                mounted.is_err(),
                behind,
                "a restored directory is refused exactly when the node wrote its mount record \
                 after the copy: {mounted:?}"
            );
            match mounted {
                Ok(incarnation) => {
                    println!("SWEEP-RESTORE node {node}: mounted at incarnation {incarnation}");
                    note(format!(
                        "t={} node {node} mounts its restored state directory",
                        fault.at_ms
                    ));
                }
                Err(constellation_store_s3::StoreError::StateDirBehind { work, .. }) => {
                    println!("SWEEP-RESTORE node {node}: refused");
                    note(format!(
                        "t={} node {node} refuses its restored state directory ({work}): retired",
                        fault.at_ms
                    ));
                    cluster
                        .restore_dropped
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    cluster.note_takedown(node, None, fault.at_ms).await;
                    return;
                }
                Err(e) => panic!("mounting the restored state directory: {e}"),
            }
            cluster.restart(node, Some(copy));
            // The refusal production has for a directory older than what
            // its node shipped (`Core::apply_incoming`: "segment N claims
            // our node id but does not match the journal: state dir reuse
            // or id collision"): the node applies nothing past its copy,
            // for good. The operator's answer is to retire the node and
            // enrol a new one, which is this run taking it down for good
            // once the log's next segment is its own and it has not moved
            // for several seconds (a segment the journal matches is
            // recovered at once). Counted in the fault note; the
            // identities and inos its first life minted stay judged.
            let log = constellation_store_s3::LogStore::new(cluster.env.bucket.raw());
            let mut stalled_ms = 0u64;
            let mut last = None;
            for _ in 0..120 {
                tokio::time::sleep(Duration::from_millis(500)).await;
                // (Down for another fault: waits for it to be back.)
                if !cluster.get(node).alive() {
                    stalled_ms = 0;
                    continue;
                }
                let meta = cluster.get(node).meta.clone();
                let applied = constellation_authority::Replica::applied_seq(&*meta).unwrap_or(0);
                let next_is_own = match log.get_segment(applied + 1).await {
                    Ok(payload) => constellation_authority::segment::decode(&payload)
                        .map(|seg| seg.node == node)
                        .unwrap_or(false),
                    Err(_) => false,
                };
                if next_is_own && last == Some(applied) {
                    stalled_ms += 500;
                } else {
                    stalled_ms = 0;
                }
                last = Some(applied);
                if stalled_ms >= 4_000 {
                    // What the retirement drops: the rows it took in while it
                    // stalled. The acknowledged writes among them are judged
                    // by the final-tree oracle, unless `note_takedown`'s
                    // failure budget waives them; the counts are in the note.
                    let (rows, replays) = (
                        constellation_authority::Replica::journal_len(&*meta).unwrap_or(u64::MAX),
                        meta.pending_replays()
                            .map(|q| q.len())
                            .unwrap_or(usize::MAX),
                    );
                    println!("SWEEP-RESTORE node {node}: retired after refusing its own segment, holding {rows} rows {replays} replays");
                    note(format!(
                        "t={} node {node} refuses its own segment {} (state dir older than its journal): retired holding {rows} journal rows and {replays} replays",
                        fault.at_ms,
                        applied + 1
                    ));
                    cluster
                        .restore_dropped
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    cluster.note_takedown(node, None, fault.at_ms).await;
                    cluster.crash(node);
                    return;
                }
            }
        }
        FaultKind::AbandonAfterLoss { node, within_ms } => {
            let until = cluster.env.clock.elapsed_ms() + within_ms;
            while cluster.ids().contains(&node)
                && cluster.get(node).alive()
                && cluster.env.clock.elapsed_ms() < until
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Box::pin(run_fault(
                cluster.clone(),
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::AbandonNode {
                        node,
                        force: true,
                        within_ms,
                        live: false,
                    },
                },
                log.clone(),
            ))
            .await;
        }
        FaultKind::BarrierForwarded { node } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            let oracles = cluster.env.oracles.clone();
            // Asked at the moment the node holds an answer of another
            // sequencer that the log lacks (up to 4 s on: else asked anyway),
            // so the barrier has something to wait for.
            let until = cluster.env.clock.elapsed_ms() + 4_000;
            while !oracles.ackfix.forwarded_unlogged(&oracles, node)
                && cluster.env.clock.elapsed_ms() < until
            {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            if !cluster.get(node).alive() {
                return;
            }
            let asked_tick = oracles.next_tick();
            let handle = cluster.get(node);
            let waited_before = handle.view().stats.barriers_forwarded_waited;
            let rx = handle.control(constellation_authority::Control::Barrier {
                ino: None,
                forwarded: true,
            });
            let answer = tokio::time::timeout(Duration::from_secs(30), rx).await;
            let done_at = cluster.env.clock.elapsed_ms();
            match answer {
                Ok(Ok(Ok(_))) => {
                    let waited = cluster
                        .get(node)
                        .view()
                        .stats
                        .barriers_forwarded_waited
                        .saturating_sub(waited_before);
                    oracles
                        .ackfix
                        .check_barrier(&oracles, node, asked_tick, done_at, waited);
                    note(format!(
                        "t={} node {node}'s forwarded barrier passed (waited {waited})",
                        fault.at_ms
                    ));
                }
                other => note(format!(
                    "t={} node {node}'s forwarded barrier did not pass: {}",
                    fault.at_ms,
                    match other {
                        Ok(Ok(Err(e))) => e,
                        Ok(Err(_)) => "its answer channel closed".to_string(),
                        _ => "no answer in 30 s".to_string(),
                    }
                )),
            }
        }
        FaultKind::CutHolderFromRoot { holder, for_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!(
                    "t={} cut-holder-from-root: no lease yet",
                    fault.at_ms
                ));
                return;
            };
            let root = lease.holder;
            if root == 0 || root == holder || !cluster.ids().contains(&root) {
                note(format!(
                    "t={} cut-holder-from-root: the lease holder is {root}, nothing to cut from {holder}",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} cut node {holder} from the lease holder {root} for {for_ms}ms",
                fault.at_ms
            ));
            cluster.env.bus.set_partition(holder, root, true);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bus.set_partition(holder, root, false);
        }
        FaultKind::LoseAfterPeerExec {
            node,
            peer,
            restart_ms,
            keep,
        } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} lose-after-peer-exec: node {node} is lost (restart {restart_ms:?}, {keep:?}) \
                 after it runs a forward of {peer}",
                fault.at_ms
            ));
            cluster
                .get(node)
                .lose_after_peer_exec(super::node::LoseArm { peer });
            // (Up to 30 s of the run's clock for the forward: a fix that
            // parks every one of the peer's ops fires nothing.)
            let poll = Duration::from_millis(2);
            let fire = loop {
                let n = cluster.get(node);
                let fired = *n.shared.lose_fired.lock().unwrap();
                if let Some(f) = fired {
                    break Some(f);
                }
                if !n.alive() || cluster.env.clock.elapsed_ms() > fault.at_ms + 30_000 {
                    n.lose_after_peer_exec_off();
                    break None;
                }
                tokio::time::sleep(poll).await;
            };
            let Some(fire) = fire else {
                note(format!(
                    "t={} lose-after-peer-exec: node {node} ran no forward of {peer}",
                    fault.at_ms
                ));
                return;
            };
            note(format!(
                "t={} lose-after-peer-exec: node {node} ran {:?} of {peer} and is lost",
                fire.at_ms, fire.rid
            ));
            let synced = cluster
                .get(node)
                .shared
                .designee_synced
                .lock()
                .unwrap()
                .clone();
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, restart_ms.map(|r| now + r as i64), fire.at_ms)
                .await;
            let meta = cluster.crash(node);
            let kept = match keep {
                Keep::Nothing => None,
                Keep::Synced => {
                    let mut before: BTreeMap<u64, u64> = BTreeMap::new();
                    for row in meta.journal_rows_for_audit().unwrap_or_default() {
                        if row.gen != 0 {
                            let top = before.entry(row.gen).or_default();
                            *top = (*top).max(row.idx);
                        }
                    }
                    {
                        let mut losses = cluster.power_losses.lock().unwrap();
                        let mut lost_rids = cluster.power_lost_rids.lock().unwrap();
                        for (gen, top) in before {
                            let kept = synced.get(&gen).copied().unwrap_or(0);
                            losses.push((node, gen, kept, top));
                            for (idx, _, rid) in
                                meta.delegate_rows_for_audit(gen).unwrap_or_default()
                            {
                                lost_rids.extend(rid.filter(|r| r.node == node && idx > kept));
                            }
                        }
                    }
                    let lost = meta
                        .truncate_unsynced_journal(&synced)
                        .expect("the power loss truncates the journal");
                    note(format!(
                        "t={} lose-after-peer-exec: node {node}'s journal lost {lost} unsynced row(s) \
                         (synced {synced:?})",
                        cluster.env.clock.elapsed_ms()
                    ));
                    Some(meta)
                }
            };
            if let Some(after) = restart_ms {
                tokio::time::sleep(Duration::from_millis(after)).await;
                cluster.host_resumed(node).await;
                cluster.restart(node, kept);
            }
        }
        FaultKind::Partition { a, b, for_ms } => {
            note(format!(
                "t={} partition {a}<->{b} for {for_ms}ms",
                fault.at_ms
            ));
            cluster.env.bus.set_partition(a, b, true);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bus.set_partition(a, b, false);
        }
        FaultKind::CutS3 { node, for_ms } => {
            note(format!(
                "t={} cut S3 for node {node} for {for_ms}ms",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_s3_cut(node, now + for_ms as i64, fault.at_ms)
                .await;
            cluster.env.bucket.set_cut(node, true);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bucket.set_cut(node, false);
            cluster.note_s3_healed(node);
        }
        FaultKind::CutS3OnClaim { node, for_ms } => {
            if !cluster.ids().contains(&node) {
                return;
            }
            let landed = cluster.env.bucket.arm_claim_cut(node);
            // (Bounded: a claim that never comes arms nothing for good.)
            if tokio::time::timeout(Duration::from_secs(30), landed.notified())
                .await
                .is_err()
            {
                cluster.env.bucket.disarm_claim_cut();
                note(format!(
                    "t={} node {node} did not claim the lease within 30 s: no cut",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} cut S3 for node {node} for {for_ms}ms at its lease claim",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_s3_cut(node, now + for_ms as i64, fault.at_ms)
                .await;
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bucket.set_cut(node, false);
            cluster.note_s3_healed(node);
        }
        FaultKind::CrashOnClaim { node, restart_ms } => {
            let landed = cluster.env.bucket.arm_claim_cut(node);
            let wait = tokio::time::timeout(Duration::from_secs(30), landed.notified());
            if wait.await.is_err() {
                cluster.env.bucket.disarm_claim_cut();
                note(format!("t={} node {node} claimed nothing", fault.at_ms));
                return;
            }
            note(format!("t={} crash node {node} at its claim", fault.at_ms));
            let now = cluster.env.clock.wall().0 + restart_ms as i64;
            cluster.note_takedown(node, Some(now), fault.at_ms).await;
            // (Opened anew: what its session knew is gone.)
            let meta = cluster.crash(node).fork_for_tests();
            let meta = meta.expect("open the state directory again");
            cluster.env.bucket.set_cut(node, false);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(node).await;
            cluster.restart(node, Some(Arc::new(meta)));
        }
        FaultKind::RuntimeLag {
            who,
            for_ms,
            stamp_lag_ms,
        } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} runtime-lag: no lease yet", fault.at_ms));
                return;
            };
            let ids = cluster.ids();
            let live = |n: &NodeId| ids.contains(n) && cluster.get(*n).alive();
            let node = match who {
                LagOf::Holder => Some(lease.holder).filter(live),
                LagOf::Backup => lease.backups.first().copied().filter(live),
                LagOf::NonHolder => ids.iter().copied().find(|n| *n != lease.holder && live(n)),
            };
            let Some(node) = node else {
                note(format!(
                    "t={} runtime-lag {who:?}: nobody (holder {}, backups {:?})",
                    fault.at_ms, lease.holder, lease.backups
                ));
                return;
            };
            // Drawn from the seed and the fault's time: the same on every
            // replay, different per fault.
            let mut rng =
                StdRng::seed_from_u64(cluster.env.seed ^ fault.at_ms.wrapping_mul(0x9e37));
            let draw = |rng: &mut StdRng, (lo, hi): (u64, u64)| {
                if hi > lo {
                    rng.random_range(lo..=hi)
                } else {
                    lo
                }
            };
            let lag = draw(&mut rng, for_ms);
            let stamp = draw(&mut rng, stamp_lag_ms);
            note(format!(
                "t={} runtime lag on node {node} ({who:?} of holder {} epoch {}) for {lag}ms, \
                 peers stamped {stamp}ms after",
                fault.at_ms, lease.holder, lease.epoch
            ));
            let until = tokio::time::Instant::now() + Duration::from_millis(lag);
            cluster
                .get(node)
                .runtime_lag(until, until + Duration::from_millis(stamp));
        }
        FaultKind::Pause { node, for_ms } => {
            note(format!(
                "t={} pause node {node} for {for_ms}ms",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + for_ms as i64), fault.at_ms)
                .await;
            let until = tokio::time::Instant::now() + Duration::from_millis(for_ms);
            cluster.get(node).pause_until(until);
        }
        FaultKind::StallStep {
            node,
            for_ms,
            after_event,
        } => {
            let node = match node {
                0 => match read_lease(&cluster.env.bucket).await {
                    Some(lease) => lease.holder,
                    None => return,
                },
                n => n,
            };
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} stall node {node}'s next step for {for_ms}ms",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + for_ms as i64), fault.at_ms)
                .await;
            match after_event {
                Some(kind) => cluster.get(node).stall_step_after(kind, for_ms),
                None => cluster.get(node).stall_next_step(for_ms),
            }
        }
        FaultKind::WriterLockHold {
            node,
            core_ms,
            after_ms,
        } => {
            let node = match node {
                0 => match read_lease(&cluster.env.bucket).await {
                    Some(lease) => lease.holder,
                    None => return,
                },
                n => n,
            };
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} hold node {node}'s next tagged fast-path write {}ms behind a slow writer (its core {core_ms}ms)",
                fault.at_ms,
                core_ms + after_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(
                    node,
                    Some(now + (core_ms + after_ms) as i64 + 5_000),
                    fault.at_ms,
                )
                .await;
            cluster
                .get(node)
                .hold_next_tagged_write(core_ms, core_ms + after_ms);
        }
        FaultKind::CutOnAnswer {
            node,
            peer,
            for_ms,
            inbox_ever_only,
        } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            note(format!(
                "t={} cut node {node} from {peer} for {for_ms}ms at its next executed answer to {peer}",
                fault.at_ms
            ));
            cluster
                .get(node)
                .cut_on_answer(peer, for_ms, inbox_ever_only);
        }
        FaultKind::DarkOnAnswer {
            node,
            peer,
            ms,
            permille,
            suspend,
            spare,
            blip,
            leak_ms,
            later_above,
        } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            let others: Vec<NodeId> = cluster
                .ids()
                .into_iter()
                .filter(|&o| o != node && !spare.contains(&o))
                .collect();
            note(format!(
                "t={} r2: node {node} goes dark ({ms:?} ms, suspend {suspend}) at an executed \
                 answer to {peer} (p {permille}/1000)",
                fault.at_ms
            ));
            let mut arm = super::node::DarkArm::new(peer, others, ms, permille);
            arm.blip = blip;
            arm.leak_ms = leak_ms;
            cluster.get(node).dark_on_answer(arm);
            let poll = Duration::from_millis(2);
            // (Up to 30 s of the run's clock for an answer the draw takes.)
            let fire = loop {
                let n = cluster.get(node);
                let fired = *n.shared.dark_fired.lock().unwrap();
                if let Some(f) = fired {
                    break Some(f);
                }
                if !n.alive() || cluster.env.clock.elapsed_ms() > fault.at_ms + 30_000 {
                    n.dark_on_answer_off();
                    break None;
                }
                tokio::time::sleep(poll).await;
            };
            let Some(fire) = fire else {
                note(format!("t={} r2: node {node} took no answer", fault.at_ms));
                return;
            };
            let fired_at = cluster.env.clock.elapsed_ms();
            note(format!(
                "t={fired_at} r2: node {node} lost its answer of rid {:?} to {peer} (executed {}) \
                 and is dark for {} ms",
                fire.rid, fire.executed, fire.ms
            ));
            *cluster.env.oracles.r2.lock().unwrap() = super::oracle::R2Probe {
                holder: node,
                fire: Some(fire),
                fired_at_ms: fired_at,
                ..Default::default()
            };
            if suspend {
                Box::pin(run_fault(
                    cluster.clone(),
                    ScheduledFault {
                        at_ms: 0,
                        kind: FaultKind::Suspend {
                            who: StepOf::Node(node),
                            ms: fire.ms,
                        },
                    },
                    log.clone(),
                ))
                .await;
            }
            // Until every live node's store holds the rid and the peer told
            // its answer, or 20 s past the dark span.
            let until = fired_at + fire.ms + 20_000;
            loop {
                let now = cluster.env.clock.elapsed_ms();
                let eio = cluster
                    .env
                    .in_doubt
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(n, r, _, _)| *n == peer && *r == fire.rid);
                let first_eio = eio && cluster.env.oracles.r2.lock().unwrap().eio_at_ms.is_none();
                if first_eio {
                    cluster.env.oracles.r2.lock().unwrap().eio_at_ms = Some(now);
                    // The peer's application, told `EIO`, goes on: one later
                    // op outside the dark holder's subtree (a create at the
                    // root, which the lease holder sequences). I4 judges the
                    // rid's landing against it.
                    let after = r2_later_op(&cluster, peer, later_above).await;
                    note(format!(
                        "t={} r2: node {peer}'s later op after the EIO: {after:?}",
                        cluster.env.clock.elapsed_ms()
                    ));
                    cluster.env.oracles.r2.lock().unwrap().later_op = after;
                }
                let mut all = true;
                {
                    let mut probe = cluster.env.oracles.r2.lock().unwrap();
                    for id in cluster.ids() {
                        let n = cluster.get(id);
                        if !n.alive() || probe.visible_ms.contains_key(&id) {
                            continue;
                        }
                        if n.meta.completed_position(fire.rid).ok().flatten().is_some() {
                            let from_log = n.meta.outcome_from_log(fire.rid).unwrap_or(false);
                            probe.visible_ms.insert(id, (now, from_log));
                        } else {
                            all = false;
                        }
                    }
                }
                if (all && eio) || now > until {
                    break;
                }
                tokio::time::sleep(poll).await;
            }
            let probe = cluster.env.oracles.r2.lock().unwrap().clone();
            note(format!(
                "t={} r2: rid {:?}: EIO at {:?} ms; visible at {:?}",
                cluster.env.clock.elapsed_ms(),
                fire.rid,
                probe.eio_at_ms,
                probe.visible_ms
            ));
        }
        FaultKind::DelegateWriteHold {
            node,
            partition_ms,
            after_ms,
        } => {
            if !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                return;
            }
            let root = read_lease(&cluster.env.bucket)
                .await
                .map_or(1, |lease| lease.holder);
            note(format!(
                "t={} hold delegate {node}'s next tagged write {after_ms}ms in its transaction, \
                 then cut it from root {root} for {partition_ms}ms",
                fault.at_ms
            ));
            cluster
                .get(node)
                .hold_next_delegate_write(root, partition_ms, after_ms);
        }
        FaultKind::SlowReplies { delay_ms, for_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                return;
            };
            note(format!(
                "t={} slow replies from holder {} by {delay_ms}ms for {for_ms}ms",
                fault.at_ms, lease.holder
            ));
            cluster
                .env
                .bus
                .set_reply_delay(lease.holder, Some(delay_ms));
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bus.set_reply_delay(lease.holder, None);
        }
        FaultKind::S3Rule(rule) => {
            note(format!("t={} S3 rule {rule:?}", fault.at_ms));
            cluster.env.bucket.script(rule);
        }
        FaultKind::S3RuleFor { rule, for_ms } => {
            note(format!("t={} S3 rule for {for_ms}ms {rule:?}", fault.at_ms));
            let (node, op, pattern) = (rule.node, rule.op, rule.pattern.clone());
            cluster.env.bucket.script(rule);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bucket.unscript(node, op, &pattern);
        }
        FaultKind::JoinFresh => {
            let id = cluster.ids().into_iter().max().unwrap_or(0) + 1;
            note(format!("t={} fresh node {id} joins", fault.at_ms));
            let meta = match cluster.env.join_from_commit {
                Some(start) => {
                    let bare = start == JoinFrom::NamespaceOnly;
                    super::facts::replica_from_newest_commit(&cluster.env, id, bare).await
                }
                None => None,
            };
            cluster.restart(id, meta);
        }
        FaultKind::CrashBackup { restart_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} crash-backup: no lease yet", fault.at_ms));
                return;
            };
            let Some(&backup) = lease.backups.first() else {
                note(format!("t={} crash-backup: no backup listed", fault.at_ms));
                return;
            };
            if !cluster.ids().contains(&backup) || !cluster.get(backup).alive() {
                return;
            }
            note(format!(
                "t={} crash backup {backup} of holder {} (restart {restart_ms:?})",
                fault.at_ms, lease.holder
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(backup, restart_ms.map(|r| now + r as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(backup);
            if let Some(after) = restart_ms {
                tokio::time::sleep(Duration::from_millis(after)).await;
                cluster.host_resumed(backup).await;
                cluster.restart(backup, Some(meta));
            }
        }
        FaultKind::CutS3Holder { for_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                return;
            };
            note(format!(
                "t={} cut S3 for holder {} for {for_ms}ms",
                fault.at_ms, lease.holder
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_s3_cut(lease.holder, now + for_ms as i64, fault.at_ms)
                .await;
            cluster.env.bucket.set_cut(lease.holder, true);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bucket.set_cut(lease.holder, false);
            cluster.note_s3_healed(lease.holder);
        }
        FaultKind::ClockStep { who, ms } => {
            let Some(node) = resolve_step_of(&cluster, who, fault.at_ms, "clock step", &note).await
            else {
                return;
            };
            note(format!(
                "t={} clock step node {node} ({who:?}) by {ms}ms (wall)",
                cluster.env.clock.elapsed_ms()
            ));
            cluster
                .env
                .clock_state_of(node)
                .step()
                .fetch_add(ms, std::sync::atomic::Ordering::SeqCst);
        }
        FaultKind::RateSkew { who, ppm } => {
            let Some(node) = resolve_step_of(&cluster, who, fault.at_ms, "rate skew", &note).await
            else {
                return;
            };
            note(format!(
                "t={} rate skew node {node} ({who:?}) to {ppm:+} ppm",
                cluster.env.clock.elapsed_ms()
            ));
            cluster
                .env
                .clock_state_of(node)
                .set_rate(ppm, cluster.env.clock.elapsed_ns());
        }
        FaultKind::Suspend { who, ms } => {
            let Some(node) = resolve_step_of(&cluster, who, fault.at_ms, "suspend", &note).await
            else {
                return;
            };
            note(format!(
                "t={} suspend node {node} ({who:?}) for {ms}ms",
                cluster.env.clock.elapsed_ms()
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + ms as i64), fault.at_ms)
                .await;
            // The oscillator's raw and mono clocks stand still for the
            // interval; the process is held as for a `Pause`, and its lock
            // clients stand still too (`NodeHandle::suspend_until`).
            cluster
                .env
                .clock_state_of(node)
                .suspend(cluster.env.clock.elapsed_ns(), ms);
            let until = tokio::time::Instant::now() + Duration::from_millis(ms);
            cluster.get(node).suspend_until(until);
        }
        FaultKind::RebootNode {
            node,
            restart_ms,
            step_ms,
        } => {
            let node = match node {
                0 => match read_lease(&cluster.env.bucket).await {
                    Some(lease) => lease.holder,
                    None => {
                        note(format!("t={} reboot: no lease yet", fault.at_ms));
                        return;
                    }
                },
                n => n,
            };
            if node == 0 || !cluster.ids().contains(&node) || !cluster.get(node).alive() {
                note(format!("t={} reboot: node {node} not alive", fault.at_ms));
                return;
            }
            note(format!(
                "t={} reboot node {node} (back after {restart_ms}ms, wall stepped {step_ms}ms)",
                fault.at_ms
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + restart_ms as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(node);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(node).await;
            let state = cluster.env.clock_state_of(node);
            state
                .step()
                .fetch_add(step_ms, std::sync::atomic::Ordering::SeqCst);
            state.reboot(cluster.env.clock.elapsed_ns());
            cluster.restart(node, Some(meta));
        }
        FaultKind::CrashHolderStepped {
            restart_ms,
            step_ms,
        } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!(
                    "t={} crash-holder-stepped: no lease yet",
                    fault.at_ms
                ));
                return;
            };
            let holder = lease.holder;
            if holder == 0 || !cluster.ids().contains(&holder) || !cluster.get(holder).alive() {
                note(format!(
                    "t={} crash-holder-stepped: holder {holder} not alive",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} crash holder {holder} (back after {restart_ms}ms with its journal, wall stepped {step_ms}ms meanwhile)",
                fault.at_ms
            ));
            cluster
                .failovers
                .lock()
                .unwrap()
                .push((cluster.env.clock.elapsed_ms(), None));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(holder, Some(now + restart_ms as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(holder);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(holder).await;
            cluster
                .env
                .clock_state_of(holder)
                .step()
                .fetch_add(step_ms, std::sync::atomic::Ordering::SeqCst);
            cluster.restart(holder, Some(meta));
        }
        FaultKind::CrashSuccessorInFloor {
            restart_ms,
            after_marker,
        } => {
            // The first live node that has armed a takeover floor
            // (`after_marker`) or has claimed the lease and not finished its
            // gate (the marker, the tail, the quarantine). Polled up to
            // 10 s, as `wait_for_locker` does.
            let mut victim = None;
            for _ in 0..2_000 {
                victim = cluster.ids().into_iter().find(|n| {
                    let h = cluster.get(*n);
                    let v = h.view();
                    h.alive()
                        && if after_marker {
                            h.in_takeover_floor()
                        } else {
                            v.gate_pending && v.held_epoch.is_some()
                        }
                });
                if victim.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let Some(node) = victim else {
                note(format!(
                    "t={} crash-successor-in-floor (after_marker {after_marker}): nobody",
                    fault.at_ms
                ));
                return;
            };
            note(format!(
                "t={} crash successor {node} (after_marker {after_marker}; back after {restart_ms}ms with its journal)",
                cluster.env.clock.elapsed_ms()
            ));
            let now = cluster.env.clock.wall().0;
            cluster
                .note_takedown(node, Some(now + restart_ms as i64), fault.at_ms)
                .await;
            let meta = cluster.crash(node);
            tokio::time::sleep(Duration::from_millis(restart_ms)).await;
            cluster.host_resumed(node).await;
            cluster.restart(node, Some(meta));
        }
        FaultKind::PartitionLockerStepped { step_ms, dur_ms } => {
            let Some(node) = wait_for_locker(&cluster).await else {
                note(format!(
                    "t={} partition-locker-stepped: no locker",
                    fault.at_ms
                ));
                return;
            };
            let others: Vec<NodeId> = cluster.ids().into_iter().filter(|n| *n != node).collect();
            note(format!(
                "t={} clock step locker {node} by {step_ms}ms (wall), then partition it from \
                 {others:?} for {dur_ms}ms",
                cluster.env.clock.elapsed_ms()
            ));
            cluster
                .env
                .clock_state_of(node)
                .step()
                .fetch_add(step_ms, std::sync::atomic::Ordering::SeqCst);
            for o in &others {
                cluster.env.bus.set_partition(node, *o, true);
            }
            tokio::time::sleep(Duration::from_millis(dur_ms)).await;
            for o in &others {
                cluster.env.bus.set_partition(node, *o, false);
            }
        }
        FaultKind::PartitionLocker { for_ms } => {
            let Some(node) = wait_for_locker(&cluster).await else {
                note(format!("t={} partition-locker: no locker", fault.at_ms));
                return;
            };
            let others: Vec<NodeId> = cluster.ids().into_iter().filter(|n| *n != node).collect();
            note(format!(
                "t={} partition locker {node} from {others:?} for {for_ms}ms",
                cluster.env.clock.elapsed_ms()
            ));
            for o in &others {
                cluster.env.bus.set_partition(node, *o, true);
            }
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            for o in &others {
                cluster.env.bus.set_partition(node, *o, false);
            }
        }
        FaultKind::CrashHolderWhileLocked { restart_ms } => {
            if wait_for_locker(&cluster).await.is_none() {
                note(format!(
                    "t={} crash-holder-while-locked: no locker",
                    fault.at_ms
                ));
                return;
            }
            let at_ms = cluster.env.clock.elapsed_ms();
            note(format!(
                "t={at_ms} a locker is in its critical section: crash the holder"
            ));
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::CrashHolder {
                        restart_ms,
                        keep_journal: true,
                    },
                },
                log.clone(),
            ))
            .await;
        }
        FaultKind::CrashHolderWhileLockedStepped {
            restart_ms,
            after_ms,
            step_ms,
            back_after_ms,
        } => {
            if wait_for_locker(&cluster).await.is_none() {
                note(format!(
                    "t={} crash-holder-while-locked-stepped: no locker",
                    fault.at_ms
                ));
                return;
            }
            let holder = read_lease(&cluster.env.bucket)
                .await
                .map_or(0, |l| l.holder);
            note(format!(
                "t={} a locker is in its critical section: crash the holder {holder}, step \
                 the others by {step_ms}ms {after_ms}ms later",
                cluster.env.clock.elapsed_ms()
            ));
            let stepper = {
                let (cluster, log) = (cluster.clone(), log.clone());
                tokio::spawn(async move {
                    let step_all = |ms: i64| {
                        for n in cluster.ids().into_iter().filter(|n| *n != holder) {
                            cluster
                                .env
                                .clock_state_of(n)
                                .step()
                                .fetch_add(ms, std::sync::atomic::Ordering::SeqCst);
                        }
                        log.lock().unwrap().push(format!(
                            "t={} clock step of every node but {holder} by {ms}ms (wall)",
                            cluster.env.clock.elapsed_ms()
                        ));
                    };
                    tokio::time::sleep(Duration::from_millis(after_ms)).await;
                    step_all(step_ms);
                    tokio::time::sleep(Duration::from_millis(back_after_ms)).await;
                    step_all(-step_ms);
                })
            };
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::CrashHolder {
                        restart_ms,
                        keep_journal: true,
                    },
                },
                log.clone(),
            ))
            .await;
            let _ = stepper.await;
        }
        FaultKind::SuspendWhenReleaseHeld { node, after_ms, ms } => {
            // (Up to 20 s of the run's clock for a release to wait.)
            let mut waited = 0u64;
            let found = loop {
                let n = cluster.get(node);
                if n.alive()
                    && n.shared
                        .release_open
                        .load(std::sync::atomic::Ordering::Relaxed)
                {
                    break true;
                }
                if waited >= 20_000 {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                waited += 5;
            };
            if !found {
                note(format!(
                    "t={} suspend-when-release-held: no release of node {node} waited",
                    fault.at_ms
                ));
                return;
            }
            tokio::time::sleep(Duration::from_millis(after_ms)).await;
            note(format!(
                "t={} a release of node {node} waits for read recalls: suspend it",
                cluster.env.clock.elapsed_ms()
            ));
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::Suspend {
                        who: StepOf::Node(node),
                        ms,
                    },
                },
                log.clone(),
            ))
            .await;
        }
        FaultKind::StickyRelease { node, dirs, wait } => {
            let n = cluster.get(node);
            if !n.alive() {
                note(format!(
                    "t={} sticky release: node {node} is down",
                    fault.at_ms
                ));
                return;
            }
            let mut inos = Vec::new();
            for d in &dirs {
                if let Some(ino) = n.meta.child_ino(ROOT_INO, d).ok().flatten() {
                    inos.push(ino);
                }
            }
            let r = tokio::time::timeout(
                Duration::from_secs(30),
                n.control(constellation_authority::Control::StickyRelease {
                    dirs: inos,
                    wait,
                    why: constellation_authority::StickyReleaseWhy::Command,
                }),
            )
            .await;
            note(format!(
                "t={} node {node} sticky release {dirs:?}: {r:?}",
                cluster.env.clock.elapsed_ms()
            ));
        }
        FaultKind::CrashWhenTailUnshipped {
            node,
            within_ms,
            restart_ms,
        } => {
            let mut waited = 0;
            let found = loop {
                let n = cluster.get(node);
                let v = n.view();
                if n.alive()
                    && v.held_epoch.is_some()
                    && v.stats.backup_tail_applied > 0
                    && v.journal_len > 0
                {
                    break true;
                }
                if waited >= within_ms {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
                waited += 5;
            };
            if !found {
                note(format!(
                    "t={} crash-when-tail-unshipped: node {node} never held a tail",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} node {node} holds the predecessor's tail unshipped: crash it",
                cluster.env.clock.elapsed_ms()
            ));
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::CrashNode {
                        node,
                        restart_ms,
                        keep_journal: true,
                    },
                },
                log.clone(),
            ))
            .await;
        }
        FaultKind::CrashDropper { within_ms } => {
            let up = || {
                let ids = cluster.ids().into_iter();
                ids.filter(|id| cluster.get(*id).alive())
            };
            let holder = || async {
                let lease = read_lease(&cluster.env.bucket).await;
                lease.and_then(|lease| up().find(|id| *id == lease.holder))
            };
            let mut dropper = None;
            for _ in 0..within_ms {
                let heard = |id| cluster.get(id).meta.knows_a_drop_for_tests().unwrap();
                // (A node that lost the lease before its drop was in the log dropped nothing.)
                dropper = holder().await.filter(|id| {
                    let stats = cluster.get(*id).view().stats;
                    stats.drops_decided > 0
                        && stats.drops_applied > 0
                        && up().any(|other| other != *id && heard(other))
                });
                if dropper.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let Some(node) = dropper else {
                note(format!("t={} crash-dropper: nobody dropped", fault.at_ms));
                return;
            };
            let kind = FaultKind::CrashNode {
                node,
                restart_ms: None,
                keep_journal: true,
            };
            note(format!(
                "t={} the log has the drop of node {node}: kill it for good",
                cluster.env.clock.elapsed_ms()
            ));
            Box::pin(run_fault(
                cluster.clone(),
                ScheduledFault { at_ms: 0, kind },
                log.clone(),
            ))
            .await;
            // Only this node may have the last rows of its lease. A claim waits for it then, and
            // says that it is to be started again.
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                if holder().await.is_some() {
                    return;
                }
            }
            eprintln!("SWEEP-DROPPER nobody can take over from node {node}: start it again");
            note(format!(
                "t={} nobody can take over from node {node}: start it again",
                cluster.env.clock.elapsed_ms()
            ));
            cluster.host_resumed(node).await;
            let meta = cluster.get(node).meta.clone();
            cluster.restart(node, Some(meta));
        }
        FaultKind::CrashPeersWhenSealed {
            node,
            within_ms,
            restart_ms,
        } => {
            let sealed = || cluster.get(node).view().stats.seal_tail_holder > 0;
            for _ in 0..within_ms {
                if sealed() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            if !sealed() {
                note(format!(
                    "t={} crash-peers-when-sealed: nobody asked node {node} for its tail",
                    fault.at_ms
                ));
                return;
            }
            note(format!(
                "t={} node {node} sealed its own epoch: crash the others",
                cluster.env.clock.elapsed_ms()
            ));
            let crash = |peer| ScheduledFault {
                at_ms: 0,
                kind: FaultKind::CrashNode {
                    node: peer,
                    restart_ms: Some(restart_ms),
                    keep_journal: true,
                },
            };
            let peers = cluster.ids().into_iter().filter(|n| *n != node);
            futures::future::join_all(
                peers.map(|n| Box::pin(run_fault(cluster.clone(), crash(n), log.clone()))),
            )
            .await;
        }
        FaultKind::CutWhenGateSettled {
            node,
            within_ms,
            s3_cut_ms,
        } => {
            let mut waited = 0;
            let found = loop {
                let n = cluster.get(node);
                let v = n.view();
                if n.alive()
                    && v.held_epoch.is_some()
                    && v.stats.gate_settles_answered > 0
                    && v.journal_len > 0
                {
                    break true;
                }
                if waited >= within_ms {
                    break false;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
                waited += 1;
            };
            if !found {
                note(format!(
                    "t={} cut-when-gate-settled: node {node} never settled a rid in its gate",
                    fault.at_ms
                ));
                return;
            }
            let at = cluster.env.clock.elapsed_ms();
            note(format!(
                "t={at} node {node} settled a rid in its takeover gate, the row unshipped: S3 cut and its sealed tails lost for {s3_cut_ms}ms"
            ));
            let now = cluster.env.clock.wall().0;
            cluster.note_s3_cut(node, now + s3_cut_ms as i64, at).await;
            cluster.env.bus.set_sealed_tail_lost_from(Some(node));
            cluster.env.bucket.set_cut(node, true);
            tokio::time::sleep(Duration::from_millis(s3_cut_ms)).await;
            cluster.env.bucket.set_cut(node, false);
            cluster.env.bus.set_sealed_tail_lost_from(None);
            cluster.note_s3_healed(node);
        }
        FaultKind::CrashLocker { restart_ms } => {
            let Some(node) = wait_for_locker(&cluster).await else {
                note(format!("t={} crash-locker: no locker", fault.at_ms));
                return;
            };
            note(format!(
                "t={} node {node} is in its critical section: crash it",
                cluster.env.clock.elapsed_ms()
            ));
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::CrashNode {
                        node,
                        restart_ms,
                        keep_journal: true,
                    },
                },
                log.clone(),
            ))
            .await;
        }
        FaultKind::EpochOutage { members, for_ms } => {
            super::epochs::epoch_outage(cluster.clone(), fault.at_ms, members, for_ms, log.clone())
                .await;
        }
        FaultKind::LateProposal {
            other,
            for_ms,
            holder_ms,
        } => {
            super::epochs::late_proposal(
                cluster.clone(),
                fault.at_ms,
                other,
                (for_ms, holder_ms),
                log.clone(),
            )
            .await;
        }
        FaultKind::HolderCutEpoch { for_ms, decline } => {
            super::epochs::holder_cut_epoch(
                cluster.clone(),
                fault.at_ms,
                for_ms,
                decline,
                log.clone(),
            )
            .await;
        }
        FaultKind::PartitionBackup { for_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} partition-backup: no lease yet", fault.at_ms));
                return;
            };
            let Some(&backup) = lease.backups.first() else {
                note(format!(
                    "t={} partition-backup: no backup listed",
                    fault.at_ms
                ));
                return;
            };
            note(format!(
                "t={} partition holder {} <-> backup {backup} for {for_ms}ms",
                fault.at_ms, lease.holder
            ));
            cluster.env.bus.set_partition(lease.holder, backup, true);
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            cluster.env.bus.set_partition(lease.holder, backup, false);
        }
        FaultKind::IsolateReader { node, for_ms } => {
            let others: Vec<NodeId> = cluster
                .nodes
                .lock()
                .unwrap()
                .keys()
                .copied()
                .filter(|n| *n != node)
                .collect();
            note(format!(
                "t={} isolate reader {node} from {others:?} for {for_ms}ms",
                fault.at_ms
            ));
            for o in &others {
                cluster.env.bus.set_partition(node, *o, true);
            }
            tokio::time::sleep(Duration::from_millis(for_ms)).await;
            for o in &others {
                cluster.env.bus.set_partition(node, *o, false);
            }
        }
        FaultKind::CrashEpochMember { restart_ms } => {
            crash_epoch_member(&cluster, fault.at_ms, restart_ms, &note).await;
        }
        FaultKind::CrashNonHolder { restart_ms } => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={} crash-non-holder: no lease yet", fault.at_ms));
                return;
            };
            let Some(node) = cluster
                .ids()
                .into_iter()
                .rev()
                .find(|id| *id != lease.holder && cluster.get(*id).alive())
            else {
                note(format!("t={} crash-non-holder: no such node", fault.at_ms));
                return;
            };
            let world = cluster.env.world.clone();
            Box::pin(run_fault(
                cluster,
                ScheduledFault {
                    at_ms: 0,
                    kind: FaultKind::CrashNode {
                        node,
                        restart_ms,
                        keep_journal: true,
                    },
                },
                log.clone(),
            ))
            .await;
            if restart_ms.is_none() {
                // Gone for good, its dirty chunks with it: what the
                // operator concludes from `status` (`operator_drop_hopeless`).
                world.gone.lock().unwrap().insert(node);
            }
        }
        FaultKind::ChunksUnproven {
            uploader,
            for_ms,
            after_ms,
            then,
        } => {
            note(format!(
                "t={} chunks unproven for {for_ms:?} ms",
                fault.at_ms
            ));
            let unproven = &cluster.env.world.unproven;
            *unproven.lock().unwrap() = Some((uploader, for_ms.is_none()));
            let proven = async {
                if let Some(ms) = for_ms {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    *unproven.lock().unwrap() = None;
                }
            };
            let next = async {
                let waits = |id| id != uploader && cluster.get(id).meta.held_summary().deferred > 0;
                for _ in 0..1_000 {
                    if cluster.ids().into_iter().any(waits) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                tokio::time::sleep(Duration::from_millis(after_ms)).await;
                let then = then.into_iter().map(|kind| {
                    let fault = ScheduledFault { at_ms: 0, kind };
                    Box::pin(run_fault(cluster.clone(), fault, log.clone()))
                });
                futures::future::join_all(then).await;
            };
            tokio::join!(proven, next);
        }
        FaultKind::TakeoversPastATrim { last, restart_ms } => {
            takeovers_past_a_trim(&cluster, last, restart_ms, &log).await;
        }
        FaultKind::LoseDirtyChunks { node } => {
            let node = if node == 0 {
                match read_lease(&cluster.env.bucket).await {
                    Some(lease) => lease.holder,
                    None => {
                        note(format!("t={} lose-dirty-chunks: no lease yet", fault.at_ms));
                        return;
                    }
                }
            } else {
                node
            };
            let lost = cluster.env.world.lose_dirty(node);
            note(format!(
                "t={} node {node} lost {lost} chunk(s) only its disk held",
                cluster.env.clock.elapsed_ms()
            ));
        }
    }
}

/// Starts `kind` now. (A function of its own: a fault that starts another one in a task
/// would otherwise need its own future to be `Send` to show that it is.)
fn spawn_fault(
    cluster: Arc<Cluster>,
    kind: FaultKind,
    log: Arc<Mutex<Vec<String>>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_fault(cluster, ScheduledFault { at_ms: 0, kind }, log))
}

/// See [`FaultKind::TakeoversPastATrim`].
async fn takeovers_past_a_trim(
    cluster: &Arc<Cluster>,
    last: NodeId,
    restart_ms: u64,
    log: &Arc<Mutex<Vec<String>>>,
) {
    let (bucket, bus) = (&cluster.env.bucket, &cluster.env.bus);
    let note = |s: String| {
        let now = cluster.env.clock.elapsed_ms();
        log.lock().unwrap().push(format!("t={now} {s}"));
    };
    let crash = |node, restart_ms| {
        let kind = FaultKind::CrashNode {
            node,
            restart_ms: Some(restart_ms),
            keep_journal: true,
        };
        spawn_fault(cluster.clone(), kind, log.clone())
    };
    let refuse = |node, op, pattern| {
        let rule = Rule::new(Some(node), op, pattern, When::From(1), Fault::Status(500));
        bucket.script(rule);
    };
    // No other node can write the lease (`None`: every node can).
    let may_claim = |claimant: Option<NodeId>| {
        for id in cluster.ids() {
            bucket.unscript(Some(id), OpKind::Put, "leases/");
            if claimant.is_some_and(|claimant| claimant != id) {
                refuse(id, OpKind::Put, "leases/");
            }
        }
    };
    let claimed_after = |epoch| async move {
        for _ in 0..1_500 {
            if let Some(lease) = read_lease(bucket).await.filter(|l| l.epoch > epoch) {
                return Some(lease);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        None
    };
    let Some(first) = read_lease(bucket).await else {
        return note("takeovers past a trim: no lease yet".into());
    };
    let Some(&behind) = first.backups.first() else {
        return note("takeovers past a trim: no backup listed".into());
    };
    let mut others: Vec<NodeId> = (cluster.ids().into_iter())
        .filter(|n| ![first.holder, behind].contains(n))
        .collect();
    others.sort_by_key(|n| *n == last);
    let [second, .., third] = others[..] else {
        return note("takeovers past a trim: too few nodes".into());
    };
    note(format!(
        "takeovers past a trim: from holder {} to {second}, then {third}; node {behind} stays behind",
        first.holder
    ));
    may_claim(Some(second));
    // (A claim that fails leaves the claimant a copy of the rows. The last one has none.)
    refuse(third, OpKind::Get, "leases/");
    // (Rows that only the backups have.)
    refuse(first.holder, OpKind::Put, "log/");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut crashes = vec![crash(first.holder, restart_ms)];
    let taken = claimed_after(first.epoch).await;
    bucket.unscript(Some(first.holder), OpKind::Put, "log/");
    bucket.unscript(Some(third), OpKind::Get, "leases/");
    if let Some(taken) = taken {
        refuse(behind, OpKind::Get, "log/");
        bus.set_segments_lost_to(Some(behind));
        // The rows of the first tenure that `behind` has (its tail, a member copy once it
        // is sealed), that `second` re-shipped, and whose outcomes `third` has trimmed. (A
        // row that the first holder uploaded itself is known by its number.)
        let trimmed = || {
            let copies = cluster.get(behind).meta.clone();
            let mut rows = copies.backup_tail(first.epoch).expect("tail");
            let member = copies.member_copy(first.epoch).expect("member copy");
            rows.extend(member.into_iter().flat_map(|(_, rows)| rows));
            let meta = cluster.get(third).meta.clone();
            let gone = |r: &LogRecord| match r {
                LogRecord::Completed { rid } => {
                    meta.completed_outcome(*rid).expect("outcome").is_none()
                        && meta.outcome_trimmed(*rid).expect("trims")
                }
                _ => false,
            };
            (rows.iter())
                .filter(|row| meta.log_names_seq(first.epoch, row.last).expect("log"))
                .filter(|row| row.records.iter().any(gone))
                .count() as u64
        };
        let names_the_tail = |lease: &replicix_objcas::Lease| {
            (lease.inherited_tail.as_ref())
                .is_some_and(|t| t.epoch == first.epoch && t.members.contains(&behind))
        };
        let mut waited_ms = 0;
        while waited_ms < 15_000 && trimmed() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            waited_ms += 10;
        }
        let named = read_lease(bucket).await.is_some_and(|l| names_the_tail(&l));
        // (Back soon: the next claim asks it for its rows.)
        may_claim(Some(third));
        crashes.push(crash(second, 1_000));
        let claim = claimed_after(taken.epoch).await;
        let rows = if named { trimmed() } else { 0 };
        note(format!(
            "takeovers past a trim: waited {waited_ms} ms, the lease named the first tail: \
             {named}; then holder {:?}, {rows} trimmed row(s) at node {behind}",
            claim.as_ref().map(|l| l.holder)
        ));
        if claim.is_some_and(|l| l.holder == third) {
            (cluster.env.trimmed_rows_behind).fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
            // (Its gate reads the copies.)
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        bus.set_segments_lost_to(None);
        bucket.unscript(Some(behind), OpKind::Get, "log/");
    }
    may_claim(None);
    futures::future::join_all(crashes).await;
}

/// `FaultKind::CrashEpochMember`: waits up to 15 s for an active epoch
/// whose hold owner is known; the victim is a live member other than the
/// owner — first choice, one whose chunk the owner already awaits
/// (`Meta::remote_chunks`), then one with dirty chunks, then any, the
/// lower tiers only after the epoch has been active for 3 s.
async fn crash_epoch_member(
    cluster: &Arc<Cluster>,
    at_ms: u64,
    restart_ms: Option<u64>,
    note: &impl Fn(String),
) {
    let world = cluster.env.world.clone();
    let mut active_for = 0u32;
    let mut picked: Option<(NodeId, NodeId, &'static str)> = None;
    for _ in 0..150 {
        let ids = cluster.ids();
        let live = |id: &NodeId| cluster.get(*id).alive();
        let owner = ids
            .iter()
            .copied()
            .find(|id| live(id) && cluster.get(*id).view().epoch_held);
        if let Some(owner) = owner {
            active_for += 1;
            let members: Vec<NodeId> = ids
                .iter()
                .copied()
                .filter(|id| {
                    *id != owner && live(id) && cluster.get(*id).shared.epoch.lock().unwrap().active
                })
                .collect();
            let awaited: BTreeSet<NodeId> = cluster
                .get(owner)
                .meta
                .remote_chunks()
                .unwrap_or_default()
                .into_iter()
                .map(|r| r.node)
                .collect();
            if let Some(m) = members.iter().copied().find(|m| awaited.contains(m)) {
                picked = Some((owner, m, "a chunk the owner awaits"));
                break;
            }
            if active_for >= 30 {
                let dirty = members
                    .iter()
                    .copied()
                    .filter(|m| world.dirty_on(*m) > 0)
                    .max_by_key(|m| world.dirty_on(*m));
                if let Some(m) = dirty {
                    picked = Some((owner, m, "dirty chunks"));
                    break;
                }
                if let Some(m) = members.first().copied() {
                    picked = Some((owner, m, "no chunks"));
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let Some((owner, node, why)) = picked else {
        note(format!(
            "t={at_ms} crash-epoch-member: no active epoch with a hold owner"
        ));
        return;
    };
    note(format!(
        "t={} crash epoch member {node} ({why}; hold owner {owner}; restart {restart_ms:?})",
        cluster.env.clock.elapsed_ms()
    ));
    let now = cluster.env.clock.wall().0;
    cluster
        .note_takedown(node, restart_ms.map(|r| now + r as i64), at_ms)
        .await;
    let meta = cluster.crash(node);
    match restart_ms {
        Some(after) => {
            tokio::time::sleep(Duration::from_millis(after)).await;
            note(format!(
                "t={} epoch member {node} returns with its disk",
                cluster.env.clock.elapsed_ms()
            ));
            cluster.host_resumed(node).await;
            cluster.restart(node, Some(meta));
        }
        None => {
            world.gone.lock().unwrap().insert(node);
        }
    }
}

/// Resolves a [`StepOf`] at the fault's time to a live node (`what` names the
/// fault in the log lines); `None` (noted) if there is nobody.
async fn resolve_step_of(
    cluster: &Arc<Cluster>,
    who: StepOf,
    at_ms: u64,
    what: &str,
    note: &impl Fn(String),
) -> Option<NodeId> {
    let node = match who {
        StepOf::Node(n) => Some(n).filter(|n| cluster.ids().contains(n)),
        StepOf::Locker => wait_for_locker(cluster).await,
        StepOf::Holder | StepOf::Backup | StepOf::NonHolder => {
            let Some(lease) = read_lease(&cluster.env.bucket).await else {
                note(format!("t={at_ms} {what}: no lease yet"));
                return None;
            };
            let ids = cluster.ids();
            let live = |n: &NodeId| ids.contains(n) && cluster.get(*n).alive();
            match who {
                StepOf::Holder => Some(lease.holder).filter(live),
                StepOf::Backup => lease.backups.first().copied().filter(live),
                _ => ids.iter().copied().find(|n| *n != lease.holder && live(n)),
            }
        }
    };
    if node.is_none() {
        note(format!("t={at_ms} {what} {who:?}: nobody"));
    }
    node
}

/// Plan 30 §M14: a live node other than the lease holder inside a
/// critical section, waited for up to 5 s.
async fn wait_for_locker(cluster: &Arc<Cluster>) -> Option<NodeId> {
    for _ in 0..1_000 {
        let holder = read_lease(&cluster.env.bucket).await.map(|l| l.holder);
        let found = cluster
            .locks
            .nodes_in_io()
            .into_iter()
            .find(|n| Some(*n) != holder && cluster.get(*n).alive());
        if found.is_some() {
            return found;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    None
}

/// Fix "capture under an epoch hold": the operator procedure. On every
/// live node, a remote-pending row whose chunk is never coming
/// (`ChunkWorld::hopeless`: its uploader is gone for good, or awaits it
/// in turn from one that is) and every inode with an unrecoverable
/// (poisoned) chunk are dropped — `constellation repair drop-held <ino>
/// --remote` and `drop-held <ino>` — once they have been seen hopeless
/// for `after_ms` of simulated time (`None`: at once), as an operator
/// watching `status.held.remote`'s ages would. The dropped writes become
/// refused replays and conflict copies, their outcome goes in the log,
/// and everything that waited on them moves on.
async fn operator_drop_hopeless(
    cluster: &Arc<Cluster>,
    world: &Arc<ChunkWorld>,
    fault_log: &Arc<Mutex<Vec<String>>>,
    after_ms: Option<u64>,
    first_seen: &mut BTreeMap<(NodeId, u64, bool), u64>,
) {
    let now_ms = cluster.env.clock.elapsed_ms();
    for id in cluster.ids() {
        let n = cluster.get(id);
        record_applied_drops(cluster, world, fault_log, id, now_ms);
        if !n.alive() {
            continue;
        }
        let mut inos: BTreeSet<(u64, bool)> = n
            .meta
            .remote_chunks()
            .unwrap_or_default()
            .into_iter()
            .filter(|r| world.hopeless(&r.hash, r.node))
            .map(|r| (r.ino, true))
            .collect();
        inos.extend(
            n.meta
                .unrecoverable_chunks()
                .unwrap_or_default()
                .into_iter()
                .map(|(_, ino)| (ino, false)),
        );
        for (ino, remote) in inos {
            let since = *first_seen.entry((id, ino, remote)).or_insert(now_ms);
            if after_ms.is_some_and(|after| now_ms < since + after) {
                continue;
            }
            // Through the core (`Control::DropHeld`), as the control API
            // does: it alone knows which answers of the dropped rows are
            // still parked.
            let answer = tokio::time::timeout(
                Duration::from_secs(60),
                n.control(constellation_authority::Control::DropHeld {
                    ino,
                    remote,
                    at_unix: (now_ms / 1000) as i64,
                    seen: n.meta.drop_held_preview(ino, remote).unwrap_or_default(),
                    sessions: Default::default(),
                }),
            )
            .await;
            // (What the drops did is read from the replica's account, not
            // from the command's answer alone: a dropper that restarts
            // between its decision and its apply applies it from the plan,
            // and nobody is waiting.)
            if let Some(e) = match answer {
                Ok(Ok(Ok(constellation_authority::ControlOk::DroppedHeld(_)))) => None,
                Ok(Ok(Ok(other))) => Some(format!("unexpected answer {other:?}")),
                Ok(Ok(Err(e))) => Some(e),
                _ => Some("no answer from the core".to_string()),
            } {
                if e.contains("has changed since it was looked at") {
                    world.drop_counts.lock().unwrap().changed += 1;
                }
                fault_log.lock().unwrap().push(format!(
                    "t={now_ms} node {id}: repair drop-held {ino:#x} refused: {e}"
                ));
            }
            record_applied_drops(cluster, world, fault_log, id, now_ms);
        }
    }
}

/// ADR-59 part B: the drops node `id` applied since the last call, recorded
/// for the oracles when they were applied (the apply is the drop's effect;
/// what lands past the log's head from now on is its replay).
fn record_applied_drops(
    cluster: &Arc<Cluster>,
    world: &Arc<ChunkWorld>,
    fault_log: &Arc<Mutex<Vec<String>>>,
    id: NodeId,
    now_ms: u64,
) {
    let n = cluster.get(id);
    for d in n.meta.take_applied_drops() {
        let ino = d.ino;
        let remote = false;
        {
            // ADR-59 part B: the drop's effect is its apply, when the
            // log carried the decision; what lands past the log's head
            // now is the drop's replay.
            // (Stamped by the replica at the apply, not read from the bucket
            // at this poll: a replay that landed in between is not late.)
            let head_before = d.applied_seq;
            world
                .dropped_rids
                .lock()
                .unwrap()
                .extend(d.rolled_back.iter().copied());
            world.note_drop(d.rolled_back.iter().copied());
            // ADR-59: what the drop undid, and of it what depended
            // on the damaged inode's own keys.
            {
                let mut c = world.drop_counts.lock().unwrap();
                c.drops += 1;
                c.requeued += d.requeued as u64;
                c.redone += d.redone as u64;
                c.acked_lost += d.acked_lost.len() as u64;
                c.follow_ups += d.follow_ups as u64;
                world
                    .acked_lost_rids
                    .lock()
                    .unwrap()
                    .extend(d.acked_lost.iter().map(|(rid, _)| *rid));
            }
            // (What lands past the log's head from now on is the
            // drop's replay; the oracles' I4 relies on it.)
            world
                .dropped_head
                .lock()
                .unwrap()
                .extend(d.rolled_back.iter().map(|rid| (*rid, head_before)));
            {
                let mut redone = cluster.env.oracles.redone_heads.lock().unwrap();
                for rid in &d.redone_rids {
                    redone.insert(*rid, head_before);
                }
            }
            // A row the drop kept with its op (its answer may have
            // left) is counted with the ungated I2 (b) pairs, not
            // judged: see `IdentityLedger::kept`.
            cluster.env.oracles.identity.lock().unwrap().keep(
                d.rolled_back
                    .iter()
                    .filter(|rid| !d.placeholders.contains(rid))
                    .copied(),
            );
            world.remote_dropped.fetch_add(
                (d.dropped + d.queued_dropped) as u64,
                std::sync::atomic::Ordering::Relaxed,
            );
            // What the drop rolled back is tentative for the
            // checkers, as a deposition's rollback is (the core's
            // counters do not move for an operator's drop): the
            // dropped writes (refused replays) and their
            // dependents, re-executed after later ops.
            n.shared
                .tentative
                .lock()
                .unwrap()
                .extend(d.rolled_back.iter().copied());
            fault_log.lock().unwrap().push(format!(
                "t={now_ms} node {id}: repair drop-held {ino:#x}{}: {d:?}",
                if remote { " --remote" } else { "" }
            ));
        }
    }
}

/// The `, N of them release waited on read recalls` tail of a strict
/// failure, for the unsettled-I4 list only (`list` is that list: it is the
/// only one whose entries can carry the tag); every other list says nothing
/// about S4.
fn s4_note(list: &[String], unsettled: &[String]) -> String {
    if std::ptr::eq(list, unsettled) {
        format!(
            ", {} of them {S4_MARK}",
            list.iter().filter(|m| m.contains(S4_MARK)).count()
        )
    } else {
        String::new()
    }
}

/// Plan 46 M0.3: classify and count every unsettled `EIO` the run told
/// (`Report::unsettled_*`); returns the violations described. Called by
/// every run that reaches its end checks, the ones that end with a claim
/// waiting for a group's tail included.
/// ADR-58's in-doubt amendment, at both ends of a run (review M1), right
/// after `count_unsettled` and before any strict return:
/// - the classifier fences only a lease holder in release doubt; an epoch
///   holder in doubt is a state the product forbids (an epoch hold gives a
///   release in doubt up at once), so a view saying both fails the run;
/// - sweeps (`AUTHORITY_SIM_UCAUSES`): the per-seed histogram of the unsettled
///   verdicts, excuses and causes, printed also for a failing run, so two trees
///   can be compared seed by seed, and the reason of every `EIO` the fence
///   relabelled.
fn unsettled_end_checks(
    oracles: &super::oracle::Oracles,
    reach: &super::reach::Reach,
    report: &Report,
    violations: usize,
    seed: u64,
) -> Result<(), String> {
    let epoch_in_doubt = reach.epoch_in_doubt();
    if let Some((at, node)) = epoch_in_doubt.first() {
        return Err(format!(
            "node {node} published a continuation epoch while its release was in doubt at {at} \
             ms ({} such view(s))",
            epoch_in_doubt.len()
        ));
    }
    if std::env::var_os("AUTHORITY_SIM_UCAUSES").is_some() {
        // (stderr, as the sweep's other lines: one locked write per line, so
        // the lines of parallel seeds do not interleave.)
        eprintln!(
            "SWEEP-UCAUSES seed {seed}: violations {violations} isolated {} nsit {} tail {} \
             isolated_from_s3 {} held_lost_chunk {} causes {:?}",
            report.unsettled_isolated,
            report.unsettled_no_sequencer_in_time,
            report.unsettled_generation_tail_unreachable,
            report.unsettled_isolated_from_s3,
            report.unsettled_held_lost_chunk,
            report.unsettled_causes
        );
        for u in oracles.unsettled.lock().unwrap().iter() {
            if let super::reach::Verdict::NoSequencerInTime { why } = &u.verdict {
                if why.contains(super::reach::WHY_HOLDER_IN_DOUBT) {
                    eprintln!(
                        "SWEEP-DOUBTWHY seed {seed}: rid {:?} at {} ms: {why}",
                        u.rid, u.at_ms
                    );
                }
            }
        }
    }
    Ok(())
}

fn count_unsettled(
    oracles: &super::oracle::Oracles,
    report: &mut Report,
    world: &super::chunks::ChunkWorld,
    archive: &super::oracle::ArchiveIndex,
    seed: u64,
) -> Vec<String> {
    let everything = oracles.unsettled.lock().unwrap();
    // (`AUTHORITY_SIM_S4_EIO=1`: every unsettled `EIO`, excused and tagged or
    // not, with its rid, verdict and the span it lies under, if any.)
    let print_all = std::env::var_os("AUTHORITY_SIM_S4_EIO").is_some();
    for u in everything.iter() {
        let Some(span) = &u.s4_span else {
            if print_all {
                eprintln!(
                    "SWEEP-S4-EIO seed {seed}: {}{}; tagged false; no span",
                    u.describe_verdict_text(),
                    if u.designation_held {
                        " (designation held)"
                    } else {
                        ""
                    },
                );
            }
            continue;
        };
        let slot = if span.cut { 2 } else { 0 };
        report.s4_pred[slot] += 1;
        report.s4_pred[slot + 1] += usize::from(span.root_blocked);
        // (Round 9: the excuse is one predicate on both arms, counted on both.)
        report.s4_pred[4] += usize::from(span.unshippable);
        report.s4_pred[5] += usize::from(span.unshippable && span.root_blocked);
        if print_all {
            eprintln!(
                "SWEEP-S4-EIO seed {seed}: {}{}; tagged {}; {}",
                u.describe_verdict_text(),
                if u.designation_held {
                    " (designation held)"
                } else {
                    ""
                },
                u.release_read_recall,
                span.describe()
            );
        }
    }
    let lost_chunk = |u: &&super::oracle::Unsettled| u.held_lost_chunk(world, archive);
    report.unsettled_nonstealable_holder = everything.iter().filter(|u| u.designation_held).count();
    report.unsettled_isolated_from_s3 = everything
        .iter()
        .filter(|u| !u.designation_held && u.isolated_from_s3)
        .count();
    report.unsettled_held_lost_chunk = everything
        .iter()
        .filter(|u| !u.designation_held && !u.isolated_from_s3 && lost_chunk(u))
        .count();
    let all: Vec<&super::oracle::Unsettled> = everything
        .iter()
        .filter(|u| !u.designation_held && !u.isolated_from_s3 && !lost_chunk(u))
        .collect();
    report.unsettled_isolated = all.iter().filter(|u| u.verdict.isolated()).count();
    report.unsettled_no_sequencer_in_time = all
        .iter()
        .filter(|u| u.verdict.no_sequencer_in_time())
        .count();
    report.unsettled_generation_tail_unreachable = all
        .iter()
        .filter(|u| u.verdict.generation_tail_unreachable())
        .count();
    let bad: Vec<String> = all
        .iter()
        .filter(|u| !u.verdict.allowed())
        .map(|u| u.describe())
        .collect();
    report.unsettled_violations = bad.len();
    {
        let held = oracles.held_releases.lock().unwrap();
        report.held_release_spans = held.spans();
        report.held_span_max_ms = held.longest_span_ms();
        (report.settles_sent_all, report.settles_sent_in_hold) = held.settle_counts();
    }
    report.unsettled_s4 = all.iter().filter(|u| u.release_read_recall).count();
    {
        let ord = std::sync::atomic::Ordering::Relaxed;
        report.s4_strict = everything
            .iter()
            .filter(|u| u.release_read_recall)
            .map(|u| u.describe())
            .collect();
        {
            let cut = oracles.cut_releases.lock().unwrap();
            report.cut_release_spans = cut.spans();
            report.settles_sent_in_cut = cut.settle_counts().1;
        }
        report.settles_answered_at_cut = oracles.answered_at_cut.load(ord);
        report.rowless_held_releases = oracles.rowless_held.load(ord);
        report.exec_in_cut = oracles.exec_in_cut.load(ord);
        report.cut_rowless_after = oracles.cut_rowless_after.load(ord);
        report.cut_left_to_claim = oracles.cut_left_to_claim.load(ord);
        report.cut_repeated = oracles.cut_repeated.load(ord);
        report.cut_absorbed = oracles.cut_absorbed.load(ord);
    }
    // MUST-1: the tag over the excused ones too (non-stealable holder,
    // isolated from S3, held behind a lost chunk): a sticky stream's
    // release is the case S4 is about, and its EIOs are `designation_held`.
    report.unsettled_s4_excused =
        everything.iter().filter(|u| u.release_read_recall).count() - report.unsettled_s4;
    report.unsettled_s4_violations = all
        .iter()
        .filter(|u| u.release_read_recall && !u.verdict.allowed())
        .count();
    for u in all.iter() {
        if !u.verdict.allowed() {
            *report
                .unsettled_violation_causes
                .entry(u.cause())
                .or_default() += 1;
        }
        *report.unsettled_causes.entry(u.cause()).or_default() += 1;
        if let Some(c) = &u.silence {
            *report.unsettled_silence.entry(c.clone()).or_default() += 1;
        }
    }
    report.unsettled_examples = bad.iter().take(5).cloned().collect();
    report.unsettled_rids = everything.iter().map(|u| u.rid).collect();
    if std::env::var_os("AUTHORITY_SIM_UNSETTLED_ALL").is_some() {
        report.unsettled_all = everything
            .iter()
            .filter(|u| !u.designation_held)
            .map(|u| format!("{} | {}", u.cause(), u.describe()))
            .collect();
    }
    bad
}

/// The simulated time (ms) this thread's last [`run_seed`] ran for, a
/// failed run's included: a bound on how soon a failure surfaced that the
/// machine's load cannot move.
pub fn last_run_sim_ms() -> u64 {
    LAST_RUN_SIM_MS.with(|m| m.get())
}

/// One step of the settle loop's poll (`run_seed` sleeps this long between
/// quiescence judgements); a wait measured in steps is exact to it.
pub const SETTLE_POLL_MS: u64 = 250;

/// Simulated time a quiescent run may still take to ship a journal row made
/// after its last settle poll.
const UNSHIPPED_WAIT_MS: u64 = 30_000;

/// The first thing a live node holds that a log read up to `head` lacks: an
/// unshipped journal row, or an applied position past `head`.
fn ahead_of_log(cluster: &Cluster, head: u64) -> Option<String> {
    cluster
        .ids()
        .into_iter()
        .map(|id| cluster.get(id))
        .filter(|n| n.alive())
        .find_map(|n| {
            let rows = n.meta.peek_journal_after(0).expect("journal");
            if let Some((jseq, row)) = rows.first() {
                return Some(format!(
                    "node {}: unshipped journal row jseq {jseq}: {row:?}",
                    n.id
                ));
            }
            let applied = constellation_authority::Replica::applied_seq(&*n.meta).expect("applied");
            (applied > head)
                .then(|| format!("node {}: applied {applied}, log head read {head}", n.id))
        })
}

/// The log, and every live replica dumped at an instant when no node was
/// ahead of it. The nodes run on while the harness reads the bucket, so a
/// quiescent cluster can journal a row after its last settle poll (a
/// placement grant): read the log again until that row has shipped. A row
/// that does not ship within [`UNSHIPPED_WAIT_MS`] is an error.
async fn replicas_level_with_log(
    cluster: &Cluster,
    bucket: &Bucket,
) -> Result<(check::Oracle, Vec<(u64, check::Dump)>), String> {
    let mut waited = 0u64;
    loop {
        let log = check::replay_log(bucket.raw(), &BTreeSet::new()).await;
        let Some(ahead) = ahead_of_log(cluster, log.head) else {
            let replicas = cluster
                .ids()
                .into_iter()
                .map(|id| cluster.get(id))
                .filter(|n| n.alive())
                .map(|n| (n.id, n.meta.ns_dump().expect("dump")))
                .collect();
            return Ok((log, replicas));
        };
        if waited >= UNSHIPPED_WAIT_MS {
            return Err(format!(
                "a quiescent cluster did not ship within {UNSHIPPED_WAIT_MS}ms: {ahead}"
            ));
        }
        tokio::time::sleep(Duration::from_millis(SETTLE_POLL_MS)).await;
        waited += SETTLE_POLL_MS;
    }
}

/// The delegation streams a usable root's table lists with no subtree left.
/// A root is usable when it holds the lease epoch and is neither lost nor has
/// a gate open or a release CAS out: only then does the product end such a
/// stream, so only then is one a leftover. A node that is not a usable root
/// (or is dead) yields none. The one source for the quiescence wait, the
/// `why` list of a run that never settles, and `orphan_empty_stream`.
fn usable_root_empty_streams(n: &NodeHandle) -> Vec<constellation_meta::delegation::NodeStream> {
    if !n.alive() {
        return Vec::new();
    }
    let v = n.view();
    if v.held_epoch.is_none() || v.lost || v.gate_pending || v.release_cas_out {
        return Vec::new();
    }
    n.meta
        .delegation_table()
        .streams()
        .filter(|st| st.subtrees.is_empty())
        .collect()
}

/// Run one seed. `Err` carries the failure and the replay command.
///
/// Determinism contract: `seed -> fingerprint` is a pure function, whatever
/// the host's load or the sweep's thread count. So the run reads no host
/// clock (durations come from the node's wait clock, the paused virtual one
/// here), iterates no `HashMap`/`HashSet` where the order wakes a task,
/// sends a message or draws from a shared RNG (sort, or use a `BTreeMap`: a
/// crash drops its waiters' senders in a seed-shuffled order, placement
/// breaks ties by inode), and has no unbiased `select!` (tokio's own RNG is randomly
/// seeded). Held-write OS threads run in lock-step rendezvous only: every
/// `go`/`committed`/`phase` hand-off blocks the driver thread, so the paused
/// clock cannot auto-advance while they run. The determinism gate
/// (TESTING.md) sweeps labels at two thread counts and compares fingerprint
/// files; `seed_runs_are_repeatable` pins it in the lib gate.
pub fn run_seed(seed: u64, mut cfg: SimConfig) -> Result<Report, String> {
    constellation_store_s3::adapters::install();
    // ADR-42: every ownership check on this thread also reads every name and
    // compares the keys (a bounded read that changed them fails the seed).
    // The seed's held-write threads are not checked: a write that commits
    // between the bounded and the full read would make them differ with no
    // bug, so a firing here is a real one (a thread's own two reads see one
    // store).
    let _names_cross_check = constellation_meta::TouchSet::names_cross_check();
    // Plan 46 M1.1 step 7: every delegated configuration judges I1, the
    // answer's claim and the rows' versions, unless it carries a documented
    // exception.
    if cfg.is_delegated() && cfg.strict_commit_exemption().is_none() {
        cfg.strict_commit = true;
    }
    // Plan 46 M1.2 step 13: no lone delegate, so a delegation needs the
    // root within the backup RTT budget of the delegate. The delegated
    // configurations built on the plain core configuration (the production
    // budget of 5 ms against the bus's 30 ms default round trip: nobody within
    // budget, every delegate lone) are the unbacked family: the budget covers
    // the bus's round trips and backups are off, so the root is each
    // delegate's whole group and the root itself, with no backup possible,
    // behaves as before (`backups_possible` is false either way).
    if cfg.is_delegated() {
        let inner = cfg.core.clone();
        let plain = Config::defaults(1, 0).backup_rtt_budget_ms;
        // The override is for the unbacked family: a configuration it
        // catches reports every link at or above the plain budget (the
        // default two maximum delays, and its `rtts`), so the plain core
        // configuration had no backup in budget either. One with a link
        // inside the plain budget wants its backups, and sets its own core
        // configuration; it is not caught.
        let probe = inner(1, 1);
        if probe.backup_rtt_budget_ms == plain && probe.backups_max > 0 {
            assert!(
                2 * cfg.p2p_delay.1 >= plain && cfg.rtts.iter().all(|(_, ms)| *ms >= plain),
                "seed {seed}: a configuration with a link inside the plain backup budget \
                 ({plain} ms) runs the plain core configuration, which the delegated \
                 topology override (budget 50, no backups) would silently re-shape: give it \
                 its own core configuration"
            );
        }
        cfg.core = std::sync::Arc::new(move |id, inc| {
            let mut c = inner(id, inc);
            if c.backup_rtt_budget_ms == plain && c.backups_max > 0 {
                c.backup_rtt_budget_ms = 50;
                c.backups_max = 0;
            }
            c
        });
    }
    // `AUTHORITY_SIM_WATCHDOG=1`: an OS thread reports any event whose
    // handling has taken more than two seconds of real time.
    if std::env::var_os("AUTHORITY_SIM_WATCHDOG").is_some() {
        std::thread::spawn(|| loop {
            std::thread::sleep(Duration::from_secs(2));
            if let Some((clock, hist)) = super::node::EVENT_HISTOGRAM.lock().unwrap().as_ref() {
                let mut top: Vec<(&String, &u64)> = hist.iter().collect();
                top.sort_by(|a, b| b.1.cmp(a.1));
                eprintln!(
                    "WATCHDOG: simulated clock {clock}, top events: {:?}",
                    &top[..top.len().min(6)]
                );
            }
            if let Some(waiting) = super::node::WAITING.lock().unwrap().as_ref() {
                eprintln!("WATCHDOG: waiting: {waiting:?}");
            }
            if let Some(gaps) = super::node::TIMER_GAPS.lock().unwrap().as_ref() {
                eprintln!("WATCHDOG: timer gaps (last, count, min gap ms): {gaps:?}");
            }
            if let Some((node, event, since)) = super::node::IN_FLIGHT.lock().unwrap().clone() {
                if since.elapsed() > Duration::from_secs(2) {
                    eprintln!(
                        "WATCHDOG: node {node} has been handling an event for {:?}: {}",
                        since.elapsed(),
                        &event[..event.len().min(400)]
                    );
                }
            }
        });
    }
    // `RUST_LOG=constellation_authority=debug` narrates a replay, each
    // line stamped with the simulated time (`t=` ms, as the fault log).
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .with_timer(SimTime)
        .try_init();
    install_panic_hook();
    let me = std::thread::current().id();
    PANICKED.lock().unwrap().retain(|(t, _)| *t != me);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    let mut findings = Vec::new();
    let result = rt.block_on(async {
        // Biased: the unbiased form draws its branch order from tokio's
        // per-runtime RNG, which is randomly seeded, and reorders the panic
        // watch's timer registration against `run_inner`'s.
        let result = tokio::select! {
            biased;
            r = run_inner(seed, cfg, &mut findings) => r,
            msg = panic_watch() => Err(format!("a task panicked: {msg}")),
        };
        // The simulated time the run took, success or failure.
        let took = SIM_START
            .with(|t| t.get())
            .map_or(0, |t| t.elapsed().as_millis() as u64);
        LAST_RUN_SIM_MS.with(|m| m.set(took));
        result
    });
    with_findings(findings, result).map_err(|e| {
        format!(
            "{e}\n  replay: AUTHORITY_SIM_SEED={seed} cargo test -p constellation-authority --test sim replay_seed -- --nocapture --exact"
        )
    })
}

/// ADR-43's uniqueness oracle: every generation number a core mints in the
/// run, in order, recorded by [`constellation_meta::delegation::mint_hook`]
/// (the sim runs a seed on one thread). The hook is removed when the run
/// ends, whichever way.
struct MintLog {
    minted: Arc<Mutex<Vec<u64>>>,
}

impl MintLog {
    fn install() -> Self {
        let minted = Arc::new(Mutex::new(Vec::new()));
        let sink = minted.clone();
        constellation_meta::delegation::mint_hook::set(Some(Box::new(move |gen| {
            sink.lock().unwrap().push(gen)
        })));
        MintLog { minted }
    }

    /// The first number minted twice, if any, and how many were minted.
    fn first_repeat(&self) -> (Option<u64>, usize) {
        let minted = self.minted.lock().unwrap();
        let mut seen = HashSet::new();
        (
            minted.iter().copied().find(|g| !seen.insert(*g)),
            minted.len(),
        )
    }
}

impl Drop for MintLog {
    fn drop(&mut self) {
        constellation_meta::delegation::mint_hook::set(None);
    }
}

/// The result of a run that went on after `findings`: it failed, and its first line has
/// the first line of each, then what ended the run or that nothing else did.
fn with_findings(findings: Vec<String>, result: Result<Report, String>) -> Result<Report, String> {
    if findings.is_empty() {
        return result;
    }
    let nothing_else = "no finding by the checks after these".to_string();
    let mut all = findings;
    all.push(result.err().unwrap_or(nothing_else));
    let heads: Vec<&str> = all.iter().filter_map(|e| e.lines().next()).collect();
    let rests: Vec<&str> = (all.iter())
        .filter_map(|e| e.split_once('\n').map(|(_, rest)| rest))
        .collect();
    Err(format!(
        "{}\n{}",
        heads.join(" || also: "),
        rests.join("\n")
    ))
}

#[test]
fn a_run_with_a_finding_fails_and_names_every_one() {
    let all = |findings: &[&str], result| {
        let findings = findings.iter().map(|f| f.to_string()).collect();
        with_findings(findings, result).map(|_| ())
    };
    assert_eq!(all(&[], Ok(Report::default())), Ok(()));
    assert_eq!(all(&[], Err("a".into())), Err("a".into()));
    let one = all(&["a\n  of a"], Ok(Report::default()));
    let text = "a || also: no finding by the checks after these\n  of a";
    assert_eq!(one, Err(text.into()));
    let two = all(&["a\n  of a", "b"], Err("c\n  of c\n  more".into()));
    let text = "a || also: b || also: c\n  of a\n  of c\n  more";
    assert_eq!(two, Err(text.into()));
}

/// `findings`: failures after which the run goes on to its later checks
/// (`with_findings`). Any other failure ends it.
async fn run_inner(
    seed: u64,
    cfg: SimConfig,
    findings: &mut Vec<String>,
) -> Result<Report, String> {
    let floor_join_before = constellation_meta::locks::floor_join_truncated_here();
    let mut rng = StdRng::seed_from_u64(seed);
    let mint_log = MintLog::install();
    let clock = Clock::start();
    SIM_START.with(|t| t.set(Some(tokio::time::Instant::now())));
    let bucket = Bucket::new(seed, cfg.s3_latency);
    bucket.set_lease_reads(cfg.lease_reads);
    bucket.set_inbox_reads(cfg.inbox_reads);
    let bus = Bus::new(seed, cfg.p2p_delay, cfg.p2p_drop);
    bus.set_reach(bucket.reach());
    {
        let core = (cfg.core)(1, 1);
        // Late-landing S1 (R2, decision U2): the proofs of I4 assume a P2P
        // message crosses in under half a settle window; the simulation
        // asserts it for every configuration it runs.
        let fresh = constellation_authority::deadlines::Deadlines::new(&core).inbox_read_fresh;
        if cfg.p2p_delay.1 >= fresh {
            return Err(format!(
                "the configuration's longest P2P delay ({} ms) is not below half a settle \
                 window ({fresh} ms): the I4 argument for a message in transit does not hold",
                cfg.p2p_delay.1
            ));
        }
        bucket.reach().configure(super::reach::ReachConfig {
            dl: constellation_authority::deadlines::Deadlines::new(&core),
            p2p_delay_hi_ms: cfg.p2p_delay.1,
            s3_latency_hi_ms: cfg.s3_latency.1,
            lease_read_extra_ms: cfg.lease_reads.before.1 + cfg.lease_reads.reply.1,
            s3_latency_lo_ms: cfg.s3_latency.0,
            lease_read_extra_lo_ms: cfg.lease_reads.before.0 + cfg.lease_reads.reply.0,
            settle_retry_ms: core.acquire_retry_min_ms,
            promise_slack: if core.takeover_promise_check {
                core.epoch_slack
            } else {
                0
            },
            release_reread_retry_cap_ms: super::reach::release_reread_retry_cap_ms(&core),
        });
    }
    bus.set_stream_faults(cfg.stream_faults.clone());
    bus.set_beats_lost(cfg.beats_lost);
    bus.set_mirror_drop(cfg.lock_mirror_drop, cfg.lock_mirror_drop_from_ms);
    bus.set_hold_answer_loss(cfg.epoch_hold_answer_lost);
    bus.set_deleg_answer_delay(cfg.deleg_answer_delay);
    bus.set_release_answer_delay_ms(cfg.release_answer_delay_ms);
    bus.set_seal_tail_delay_ms(match cfg.seal_after_read_ms {
        0 => std::env::var("AUTHORITY_SIM_SEAL_AFTER_READ_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        ms => ms,
    });
    bus.set_request_delay_to(cfg.request_delay_to);
    let commits: Arc<Mutex<Vec<CommitRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let in_doubt: super::node::InDoubtLog = Arc::new(Mutex::new(Vec::new()));
    let recall_drops: super::node::RecallDrops = Arc::new(Mutex::new(Vec::new()));
    let hold_lifetimes: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let oracles = super::oracle::Oracles::new(bucket.clone());
    oracles
        .refusal_crosscheck
        .store(cfg.refusal_crosscheck, std::sync::atomic::Ordering::Relaxed);
    // Plan 43 C7a (commit 6): the default clock-fault mix.
    let horizon = cfg.ops_per_client * 400 + 2_000;
    let (mix_rates, mix_faults) = gen_clock_mix(&cfg, seed, horizon);
    // Plan 43 C7b (commit 9): and the nodes' constant offsets.
    let mix_offsets = gen_clock_offsets(&cfg, seed);
    let env = NodeEnv {
        bucket: bucket.clone(),
        bus: bus.clone(),
        clock: clock.clone(),
        commits: commits.clone(),
        in_doubt: in_doubt.clone(),
        refused_replays: Default::default(),
        recall_drops: recall_drops.clone(),
        trimmed_rows_behind: Arc::default(),
        hold_lifetimes: hold_lifetimes.clone(),
        config: cfg.core.clone(),
        panic_after_events: cfg.panic_after_events,
        fast_path: cfg.fast_path,
        clock_skew_ms: cfg.clock_skew_ms,
        clock_offsets: cfg
            .clock_offsets
            .iter()
            .copied()
            .chain(mix_offsets)
            .collect(),
        clocks: Mutex::new(HashMap::new()),
        rate_budget_ppm: cfg.rate_budget_ppm,
        node_rates: cfg.node_rates.iter().copied().chain(mix_rates).collect(),
        wall_follows_rate: cfg.wall_follows_rate,
        suspend_accounting_short_ms: cfg.suspend_accounting_short_ms,
        seed,
        world: ChunkWorld::new(),
        tag_check_at_write: cfg.tag_check_at_write,
        settle_tagged_writes: cfg.settle_tagged_writes,
        settle_tagged_writes_at_release: cfg.settle_tagged_writes_at_release,
        holder_beats: cfg.holder_beats,
        timers_first_after_lag: cfg.timers_first_after_lag,
        own_lapses_unreported: cfg.own_lapses_unreported,
        beats_credited: cfg.beats_credited,
        beats_lost_in_lag: cfg.beats_lost_in_lag,
        backup_acks_unpersisted: cfg.backup_acks_unpersisted,
        copies_lost_after_judged: cfg.copies_lost_after_judged,
        deleg_lane: cfg.deleg_lane,
        roster_refresh_ms: cfg.roster_refresh_ms,
        deleg_root_lane: cfg.deleg_root_lane,
        deleg_root_probe: cfg.deleg_root_probe,
        root_probe_mutant: cfg.root_probe_mutant,
        probe_reads: cfg.probe_reads,
        lock_lane: cfg.lock_lane,
        lane_loop: cfg.lane_loop,
        lock_lane_ignores_freshness: cfg.lock_lane_ignores_freshness,
        swallow_lock_idle: cfg.swallow_lock_idle,
        lose_candidate_acks: cfg.lose_candidate_acks,
        lock_ask_again: cfg.lock_ask_again,
        keeps_backups: cfg.keeps_backups,
        skip_fence_recheck: cfg.skip_fence_recheck,
        lock_turn_delay_ms: cfg.lock_turn_delay_ms,
        skip_close_on_recall: cfg.skip_close_on_recall,
        oracles: oracles.clone(),
        rebuild_stub: cfg.rebuild_stub,
        join_from_commit: cfg.join_from_commit.map(|from| {
            match std::env::var_os("AUTHORITY_SIM_JOIN_NAMESPACE_ONLY") {
                Some(_) => JoinFrom::NamespaceOnly,
                None => from,
            }
        }),
        plant_ungated_fast_path: cfg.plant_ungated_fast_path,
        plant_release_admits: cfg.plant_release_admits,
        skip_deleg_dep_wait: cfg.skip_deleg_dep_wait,
        ignore_unshipped_appends: cfg.ignore_unshipped_appends,
        deps_cap: cfg.deps_cap,
        skip_deps_overflow_hold: cfg.skip_deps_overflow_hold,
        ttl_reclaims_sticky: cfg.ttl_reclaims_sticky,
        placement_recalls_sticky: cfg.placement_recalls_sticky,
        root_sticky_on_slash: cfg.root_sticky_on_slash,
        deposed_root_strands_own_stream: cfg.deposed_root_strands_own_stream,
        root_executes_under_own_grant: cfg.root_executes_under_own_grant,
        own_stream_honours_on_record: cfg.own_stream_honours_on_record,
        echo_scope_before_adr88: cfg.echo_scope_before_adr88,
        handover_ends_sticky: cfg.handover_ends_sticky,
        handover_ignores_inflight: cfg.handover_ignores_inflight,
        fast_inflight_ms: cfg.fast_inflight_ms,
        handover_ignores_tenure: cfg.handover_ignores_tenure,
        handover_grants_before_release: cfg.handover_grants_before_release,
        kept_fetch_skipped: cfg.kept_fetch_skipped,
        parent_taint_conservative: cfg.parent_taint_conservative,
        restart_skips_write_quarantine: cfg.restart_skips_write_quarantine,
        first_start_unsettled: cfg.first_start_unsettled,
        holder_releases_before_drain: cfg.holder_releases_before_drain,
        journal_read_fault_ppm: cfg.journal_read_fault_ppm,
        sticky_idle_release_ms: cfg.sticky_idle_ms.unwrap_or(0),
        claim_ends_silently: cfg.claim_ends_silently,
        release_cut: !cfg.no_release_cut,
        cut_row_withheld: cfg.cut_row_withheld,
        root_ignores_cut: cfg.root_ignores_cut,
        fence_accepts_unrouted: cfg.fence_accepts_unrouted,
        holder_runs_inbox_ever: cfg.holder_runs_inbox_ever,
        root_ignores_touched: cfg.root_ignores_touched,
        inbox_ignores_touched: cfg.inbox_ignores_touched,
        readopt_off: cfg.readopt_off,
        partial_release_ends_stream: cfg.partial_release_ends_stream,
        abandon_skips_read_recall: cfg.abandon_skips_read_recall,
        holder_reads_unbounded: cfg.holder_reads_unbounded,
        roster_faults: cfg.roster_faults,
        plant_roster_shrink: cfg.plant_roster_shrink,
        plant_claim_root_group_on_lone: cfg.plant_claim_root_group_on_lone,
    };
    env.world
        .hold_ms
        .store(cfg.upload_hold_ms, std::sync::atomic::Ordering::Relaxed);
    env.world
        .proof_ms
        .store(cfg.proof_ms, std::sync::atomic::Ordering::Relaxed);
    env.world
        .look_ms
        .store(cfg.look_ms, std::sync::atomic::Ordering::Relaxed);
    env.world.gated.store(
        // (The daemon's driver always has it, `Driver::new`. Here only where it can find a
        // chunk missing: the log is checked for it after every ship, anywhere.)
        !cfg.plant_no_ship_gate
            && cfg.faults.iter().any(|f| {
                matches!(
                    f.kind,
                    FaultKind::ChunksUnproven { .. } | FaultKind::LoseDirtyChunks { .. }
                )
            }),
        std::sync::atomic::Ordering::Relaxed,
    );
    let history = Arc::new(History::default());
    let cluster = Arc::new(Cluster {
        nodes: Mutex::new(BTreeMap::new()),
        history: history.clone(),
        env,
        failovers: Mutex::new(Vec::new()),
        longest_submit_ms: Default::default(),
        trunc: Mutex::new(Vec::new()),
        activity: Mutex::new(BTreeMap::new()),
        sticky_driver: Mutex::new([0; 4]),
        abandoned_at: Mutex::new(BTreeMap::new()),
        abandoned_non_stealable: Mutex::new(BTreeSet::new()),
        power_losses: Mutex::new(Vec::new()),
        power_lost_rids: Mutex::new(HashSet::new()),
        operator_failures: Mutex::new(Vec::new()),
        retired: Mutex::new(BTreeMap::new()),
        leave_violations: Mutex::new(Vec::new()),
        unmounts_with_rows: std::sync::atomic::AtomicU64::new(0),
        unmount_ms: Mutex::new(Vec::new()),
        unmount_copies: Mutex::default(),
        state_copies: Mutex::new(BTreeMap::new()),
        leave_driver: Mutex::new(LeaveDriver::default()),
        leave_keeps_grants: cfg.leave_keeps_grants,
        retire_delay_ms: cfg.retire_delay_ms,
        leave_suspend_ms: cfg.leave_suspend_ms,
        leave_asks_any: cfg.leave_asks_any,
        budget_exceeded: Mutex::new(Vec::new()),
        restore_dropped: std::sync::atomic::AtomicBool::new(false),
        down: Mutex::new(BTreeMap::new()),
        s3_cut: Mutex::new(BTreeMap::new()),
        claim_ms: 4 * cfg.s3_latency.1 as i64,
        epochs: Mutex::new(Vec::new()),
        epochs_continued: Mutex::new(0),
        epochs_superseded: Mutex::new(0),
        split_brains: Mutex::new(Vec::new()),
        slack: cfg.epoch_slack,
        locks: Arc::new(super::locks::LockGhost::new(seed)),
    });
    cluster.locks.set_strict_turns(cfg.strict_lock_turns);
    // ADR-86 (reporting): an early engine give-up (interrupt,
    // soft timeout) as production's, by env for a sweep arm.
    let write_wait = std::env::var("AUTHORITY_SIM_LOCK_WRITE_WAIT_MS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .or(cfg.lock_write_wait_ms);
    cluster.locks.set_write_wait_ms(write_wait);
    cluster.locks.set_ask_again(cfg.lock_ask_again);
    for ((a, b), ms) in &cfg.rtts {
        bus.set_rtt(*a, *b, *ms);
    }
    for id in 1..=cfg.nodes {
        cluster.restart(id, None);
    }
    let abandoned = Arc::new(Mutex::new(HashSet::new()));
    let failures = Arc::new(Mutex::new(Vec::new()));
    let fault_log = Arc::new(Mutex::new(Vec::new()));

    // Plan 30 §M11: the directories, then the delegations (node 1 takes
    // the lease with the first mkdir and delegates as the root).
    let markers: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let marker_stats: Arc<Mutex<(u64, u64)>> = Arc::new(Mutex::new((0, 0)));
    if !cfg.dirs.is_empty() || !cfg.link_dirs.is_empty() {
        setup_dirs(&cluster, &cfg, &failures).await;
    }
    if cfg.lock_files > 0 {
        setup_lock_files(&cluster, &cfg, &history, &abandoned, &failures).await;
    }

    // The workload.
    let mut clients = Vec::new();
    // Plan 45 §12 O2: every directory of the workload, the far sides of
    // a cross-directory link.
    let link_targets: Vec<String> = std::iter::once(String::new())
        .chain(cfg.dirs.iter().cloned())
        .chain(cfg.link_dirs.iter().cloned())
        .collect::<BTreeSet<String>>()
        .into_iter()
        .collect();
    for node in 1..=cfg.nodes {
        for k in 0..cfg.clients_per_node {
            // Plan 30 §M11: node 1 (the root) writes in the root
            // directory, node `n ≥ 2` in `dirs[n − 2]` (its delegation,
            // when one is configured); a second client writes in the
            // next directory (a forward to its delegate).
            let home = if cfg.shared_dir {
                cfg.dirs.first().cloned().unwrap_or_default()
            } else {
                home_dir(&cfg.dirs, node, k)
            };
            let ops = if cfg.shared_dir {
                gen_ops_unique(&mut rng, cfg.ops_per_client, cfg.names, &home, node)
            } else {
                gen_ops_in(
                    &mut rng,
                    cfg.ops_per_client,
                    cfg.names,
                    &home,
                    &cfg.dirs,
                    cfg.cross_ratio,
                )
            };
            let plan = cfg.client_plan.iter().find(|(n, _, _)| *n == node);
            let mut ops = ops;
            // ADR-56: the windows this node writes in (`writer_phases`), at a
            // steady pace, from a generator of their own (the draws above
            // stay as they were).
            let trickle = cfg.trickle.iter().find(|(n, ..)| *n == node);
            let phases: Vec<(u64, u64)> = cfg
                .writer_phases
                .iter()
                .filter(|(n, _, _)| *n == node)
                .map(|(_, a, b)| (*a, *b))
                .chain(trickle.map(|(_, a, b, _)| (*a, *b)))
                .collect();
            let phase_pace = trickle.map_or(PHASE_PACE_MS, |(.., p)| *p);
            let phase_ops = |a: u64, b: u64| (b.saturating_sub(a) / phase_pace).max(1) as usize;
            if !phases.is_empty() {
                let total: usize = phases.iter().map(|(a, b)| phase_ops(*a, *b)).sum();
                let mut phase_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x9ba5);
                ops = gen_ops_unique(&mut phase_rng, total as u64, cfg.names, &home, node);
            }
            if cfg.trunc_commit_ratio > 0.0 {
                // (The draws above stay as they were: the workload is
                // replaced after them.)
                let pool: Vec<String> = (0..cfg.names)
                    .map(|i| {
                        if home.is_empty() {
                            format!("f{i}")
                        } else {
                            format!("{home}/f{i}")
                        }
                    })
                    .collect();
                ops = (0..cfg.ops_per_client as usize)
                    .map(|i| NsOp::Create(pool[i % pool.len()].clone()))
                    .collect();
            }
            if let (Some((_, _, n)), true) = (plan, phases.is_empty()) {
                ops.truncate(*n);
            }
            let pace = rng.random_range(20..400);
            let pace = if phases.is_empty() { pace } else { phase_pace };
            // Reads draw from their own generator, so a config without
            // reads replays exactly the schedules it had before M6.
            let mut read_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x5e55);
            let steps = if cfg.reader_nodes.contains(&node) {
                reads_only(ops)
            } else {
                with_reads(&mut read_rng, ops, cfg.names, cfg.read_ratio)
            };
            let mut write_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0xc4a1);
            let writes =
                if cfg.chunk_write_nodes.is_empty() || cfg.chunk_write_nodes.contains(&node) {
                    cfg.chunk_writes
                } else {
                    0.0
                };
            let steps = with_writes(&mut write_rng, steps, writes);
            let mut trunc_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x7c0a);
            let steps = with_trunc_commits(&mut trunc_rng, steps, cfg.trunc_commit_ratio);
            let mut link_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x11c4);
            let steps = with_links(
                &mut link_rng,
                steps,
                cfg.link_ratio,
                cfg.cross_links,
                &link_targets,
                cfg.names,
            );
            // Plan 30 §M14: locks from their own generator too.
            let mut lock_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x10c5);
            let mut steps = if cfg.lock_nodes.is_empty() || cfg.lock_nodes.contains(&node) {
                with_locks(
                    &mut lock_rng,
                    steps,
                    &cfg,
                    cfg.lock_upgrader == Some(node) && k == 0,
                )
            } else {
                steps
            };
            if let Some((_, start, _)) = plan {
                steps.insert(0, Step::Delay(*start));
            }
            if !phases.is_empty() {
                let mut windowed = Vec::with_capacity(steps.len() + 2 * phases.len());
                let mut rest = steps.into_iter();
                for (a, b) in &phases {
                    windowed.push(Step::SleepUntil(*a));
                    windowed.push(Step::Until(*b));
                    windowed.extend(rest.by_ref().take(phase_ops(*a, *b)));
                }
                steps = windowed;
            }
            if cfg.idle_gaps {
                // (Its own generator: the other configurations' schedules
                // are what they were.)
                let mut gap_rng = StdRng::seed_from_u64(seed ^ (node << 32) ^ k ^ 0x1d1e);
                let mut gapped = Vec::with_capacity(steps.len() + 8);
                for step in steps {
                    if matches!(step, Step::Op(_)) && gap_rng.random_bool(0.2) {
                        gapped.push(Step::Delay(gap_rng.random_range(1_500..4_000)));
                    }
                    gapped.push(step);
                }
                steps = gapped;
            }
            clients.push(tokio::spawn(client_thread(
                cluster.clone(),
                history.clone(),
                node,
                node * 16 + k,
                steps,
                abandoned.clone(),
                failures.clone(),
                pace,
                cfg.session_wait.then_some(cfg.session_wait_ms),
                cfg.strict,
                cfg.lock_ignore_fence,
            )));
        }
    }
    if let Some((start, ops)) = cfg.joiner_client {
        let node = cfg.nodes + 1;
        let mut joiner_rng = StdRng::seed_from_u64(seed ^ 0x701a_e7c1);
        let mut steps = vec![Step::Delay(start)];
        steps.extend(
            gen_ops_in(&mut joiner_rng, ops as u64, cfg.names, "", &[], 0.0)
                .into_iter()
                .map(Step::Op),
        );
        clients.push(tokio::spawn(client_thread(
            cluster.clone(),
            history.clone(),
            node,
            node * 16,
            steps,
            abandoned.clone(),
            failures.clone(),
            100,
            None,
            cfg.strict,
            cfg.lock_ignore_fence,
        )));
    }
    // Plan 30 §M11: marker writers and watchers.
    let mut marker_tasks = Vec::new();
    if cfg.marker_pairs > 0 && cfg.dirs.len() >= 2 {
        for node in 1..=cfg.nodes {
            let home = home_dir(&cfg.dirs, node, 0);
            let other = home_dir(&cfg.dirs, node, 1);
            marker_tasks.push(tokio::spawn(marker_writer(
                cluster.clone(),
                history.clone(),
                node,
                (1 << 16) + node,
                home,
                other,
                cfg.marker_pairs,
                markers.clone(),
                abandoned.clone(),
            )));
        }
        for node in 1..=cfg.nodes {
            marker_tasks.push(tokio::spawn(marker_watcher(
                cluster.clone(),
                node,
                markers.clone(),
                marker_stats.clone(),
                failures.clone(),
            )));
        }
    }
    // The faults.
    let mut faults = cfg.faults.clone();
    faults.extend(gen_faults(&mut rng, &cfg, horizon));
    faults.extend(mix_faults);
    let mut fault_tasks = Vec::new();
    // Plan 30 §M10: the single-authority sampler.
    let sampler = tokio::spawn(super::epochs::sample_authority(cluster.clone()));
    for f in faults {
        fault_tasks.push(tokio::spawn(run_fault(
            cluster.clone(),
            f,
            fault_log.clone(),
        )));
    }
    // Fix "capture under an epoch hold": through the whole run, per
    // node, consecutive samples with shippable rows left unshipped behind
    // a deferred transaction while it holds the lease with S3 up — the
    // log must not stall on one absent member's chunk.
    let sampler_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let trim_ms = std::env::var("AUTHORITY_SIM_TRIM_MS");
    let trim_ms = trim_ms.ok().and_then(|ms| ms.parse().ok());
    if let Some(every) = trim_ms.or(cfg.trim_every_ms) {
        let (cluster, stop) = (cluster.clone(), sampler_stop.clone());
        tokio::spawn(async move {
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(every)).await;
                for id in cluster.ids() {
                    let meta = cluster.get(id).meta.clone();
                    let _ = meta.prune_completed(i64::MAX / 2, 0);
                }
            }
        });
    }
    let stall_violations: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    // Plan 43 C1-3: the operator who abandons a group a claim has waited
    // for too long.
    let operator_abandoned: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    // The abandoned generations whose whole group (the delegate and every
    // strict member the root listed) was dead or stopped at the abandon: the
    // operator's `abandon --gen` after it confirmed what the command says to
    // confirm.
    let operator_confirmed: Arc<Mutex<BTreeSet<u64>>> = Arc::new(Mutex::new(BTreeSet::new()));
    // Plan 43 C2e review: abandons the root refused, or forced, where the
    // group was not gone: a seed failure.
    let operator_failures: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    if let Some(after_ms) = cfg.abandon_after_ms {
        let (cluster, stop, fault_log) = (cluster.clone(), sampler_stop.clone(), fault_log.clone());
        let operator_abandoned = operator_abandoned.clone();
        let operator_confirmed = operator_confirmed.clone();
        let operator_failures = operator_failures.clone();
        tokio::spawn(async move {
            let mut done: BTreeSet<(NodeId, u64)> = BTreeSet::new();
            // The epoch abandons not answered yet. (Looked at in this loop, not
            // awaited: the operator goes on.)
            type Answer =
                tokio::sync::oneshot::Receiver<Result<constellation_authority::ControlOk, String>>;
            let mut unanswered: Vec<(NodeId, u64, Answer)> = Vec::new();
            // The generations the operator saw waiting on the root, and
            // since when (C2e).
            let mut gen_since: BTreeMap<(NodeId, u64), u64> = BTreeMap::new();
            // Since when each generation's abandon has been answered "try
            // again" / "cannot end now": a root that never becomes usable
            // would otherwise keep the operator, and the seed, waiting for
            // ever.
            let mut retrying_since: BTreeMap<(NodeId, u64), u64> = BTreeMap::new();
            // The non-stealable generations whose refusal the log recorded.
            let mut refused_ns: BTreeSet<(NodeId, u64)> = BTreeSet::new();
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                unanswered.retain_mut(|(id, epoch, answer)| {
                    let Ok(said) = answer.try_recv() else {
                        return true;
                    };
                    fault_log.lock().unwrap().push(format!(
                        "t={} node {id}: the abandon of epoch {epoch} answered {said:?}",
                        cluster.env.clock.elapsed_ms()
                    ));
                    false
                });
                for id in cluster.ids() {
                    let n = cluster.get(id);
                    if !n.alive() {
                        continue;
                    }
                    let now_ms = cluster.env.clock.elapsed_ms();
                    let view = n.view();
                    if let Some(w) = view.ack.waiting_for_group {
                        // (A wait begun anew: the claim of the last abandon
                        // did not land.)
                        if w.waited_ms < after_ms {
                            done.remove(&(id, w.epoch));
                        }
                        if w.waited_ms >= after_ms && done.insert((id, w.epoch)) {
                            fault_log.lock().unwrap().push(format!(
                                "t={now_ms} node {id}: repair abandon --epoch {}",
                                w.epoch
                            ));
                            let answer = n.control(constellation_authority::Control::Abandon {
                                target: constellation_authority::AbandonTarget::Epoch(w.epoch),
                                force: false,
                            });
                            unanswered.push((id, w.epoch, answer));
                        }
                    }
                    let gens: Vec<(NodeId, u64)> = view
                        .delegation
                        .gens
                        .iter()
                        .filter(|g| g.7 && !g.6)
                        .map(|g| (g.1, g.2))
                        .collect();
                    for (delegate, gen) in gens {
                        let since = *gen_since.entry((id, gen)).or_insert(now_ms);
                        if now_ms.saturating_sub(since) < after_ms || !done.insert((id, gen)) {
                            continue;
                        }
                        fault_log
                            .lock()
                            .unwrap()
                            .push(format!("t={now_ms} node {id}: repair abandon --gen {gen}"));
                        // The group, as the root lists it, at the abandon: the
                        // delegate (dead, or alive with the generation stopped)
                        // and every strict member dead.
                        let dead = |node: NodeId| !cluster.get(node).alive();
                        let delegate_gone = dead(delegate)
                            || cluster
                                .get(delegate)
                                .view()
                                .delegation
                                .mine
                                .iter()
                                .any(|m| m.1 == gen && m.3);
                        let members_dead = view
                            .delegation
                            .waiting
                            .iter()
                            .filter(|w| w.gen == gen)
                            .flat_map(|w| w.members.iter())
                            .filter(|m| m.strict)
                            .all(|m| dead(m.node));
                        let group_gone = delegate_gone && members_dead;
                        let answer = |force| {
                            n.control(constellation_authority::Control::Abandon {
                                target: constellation_authority::AbandonTarget::Gen(gen),
                                force,
                            })
                        };
                        let wait = |rx| tokio::time::timeout(Duration::from_secs(5), rx);
                        let result = match wait(answer(false)).await {
                            Ok(Ok(r)) => r,
                            _ => continue,
                        };
                        let result = match result {
                            Err(e) if e.contains("--force") => {
                                // Refused: the root heard from the delegate or
                                // a strict member lately. The operator forces
                                // only once it has confirmed what the command
                                // says to confirm: the delegate is dead, or
                                // alive with the generation stopped (it
                                // rebooted since its grant), and every strict
                                // member is dead. Any other refusal of this
                                // kind is the rule misjudging, a failure.
                                // A sticky or designated stream's holder may be alive
                                // and cut off, still answering its own clients: the
                                // refusal is the rule (ADR-87), not a misjudgement.
                                // The operator forces only once the holder is dead
                                // or its generation is stopped, and asks again.
                                let non_stealable = n
                                    .meta
                                    .delegation_table()
                                    .iter()
                                    .any(|d| d.gen == gen && d.non_stealable());
                                if non_stealable && !delegate_gone {
                                    if refused_ns.insert((id, gen)) {
                                        fault_log.lock().unwrap().push(format!(
                                            "t={now_ms} node {id}: abandon of a live non-stealable holder \
                                             refused, as required (generation {gen}, delegate {delegate}): {e}"
                                        ));
                                    }
                                    done.remove(&(id, gen));
                                    continue;
                                }
                                if !(delegate_gone && members_dead) {
                                    operator_failures.lock().unwrap().push(format!(
                                        "t={now_ms} node {id}: abandon --gen {gen} refused while the group \
                                         is not gone (delegate {delegate} gone: {delegate_gone}, strict members \
                                         dead: {members_dead}): {e}"
                                    ));
                                    continue;
                                }
                                fault_log.lock().unwrap().push(format!(
                                    "t={now_ms} node {id}: repair abandon --gen {gen} --force (refused: {e})"
                                ));
                                match wait(answer(true)).await {
                                    Ok(Ok(r)) => r,
                                    _ => continue,
                                }
                            }
                            r => r,
                        };
                        match result {
                            // The run-wide allowance: only an abandon that
                            // ended the generation.
                            Ok(_) => {
                                operator_abandoned.lock().unwrap().push(gen);
                                if group_gone {
                                    operator_confirmed.lock().unwrap().insert(gen);
                                }
                            }
                            // The root cannot end it now (not usable yet: its
                            // gate is open, or the end could not be journaled):
                            // the command says try again, and the operator does.
                            Err(e) if e.contains("cannot end") || e.contains("try again") => {
                                let first = *retrying_since.entry((id, gen)).or_insert(now_ms);
                                if !operator_retries(first, now_ms) {
                                    operator_failures.lock().unwrap().push(format!(
                                        "t={now_ms} node {id}: abandon-group --gen {gen} still refused \
                                         {} s after the first try (the root never became usable): {e}",
                                        OPERATOR_RETRY_CAP_MS / 1_000
                                    ));
                                } else {
                                    done.remove(&(id, gen));
                                }
                            }
                            Err(e) => operator_failures.lock().unwrap().push(format!(
                                "t={now_ms} node {id}: abandon --gen {gen} refused: {e}"
                            )),
                        }
                    }
                }
            }
        });
    }
    if cfg.sticky_idle_ms.is_some() {
        tokio::spawn(sticky_idle_driver(
            cluster.clone(),
            sampler_stop.clone(),
            fault_log.clone(),
            cfg.sticky_delegations.clone(),
        ));
    }
    if cfg.chunk_writes > 0.0 {
        let (cluster, stop, violations) = (
            cluster.clone(),
            sampler_stop.clone(),
            stall_violations.clone(),
        );
        let fault_log = fault_log.clone();
        tokio::spawn(async move {
            let world = cluster.env.world.clone();
            let mut stalled: BTreeMap<NodeId, u32> = BTreeMap::new();
            let mut first_seen = BTreeMap::new();
            let mut ticks = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                ticks += 1;
                // The operator, watching `status`: a write whose chunk is
                // never coming is dropped 20 s after it shows.
                if ticks.is_multiple_of(4) {
                    operator_drop_hopeless(
                        &cluster,
                        &world,
                        &fault_log,
                        Some(cfg.drop_held_after_ms),
                        &mut first_seen,
                    )
                    .await;
                }
                for id in cluster.ids() {
                    let n = cluster.get(id);
                    if !n.alive() {
                        stalled.remove(&id);
                        continue;
                    }
                    // A paused process ships nothing until it resumes, and
                    // its view is from before the pause (flex-crash seeds
                    // 19013, 21497, 28752: the hold owner paused through
                    // the heal; chunk metered-own-rows: with the upload
                    // hold, a deferral outlasts a pause often enough). Its
                    // count is frozen, not reset: a stall split by a pause
                    // still adds up.
                    if n.paused() {
                        continue;
                    }
                    let held = n.meta.held_summary();
                    world.grants_kept_seen.fetch_add(
                        held.grants.len() as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                    if held.deferred == 0 {
                        stalled.remove(&id);
                        continue;
                    }
                    world
                        .deferred_seen
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let v = n.view();
                    let sequencing = v.held_epoch.is_some()
                        && !v.epoch_held
                        && !v.gate_pending
                        && !v.lost
                        && !cluster.env.bucket.is_cut(id);
                    let shippable =
                        constellation_authority::Replica::take_journal(&*n.meta, 10_000)
                            .map(|b| b.len())
                            .unwrap_or(0);
                    if sequencing && shippable > 0 {
                        let c = stalled.entry(id).or_insert(0);
                        *c += 1;
                        if *c == 20 {
                            violations.lock().unwrap().push(format!(
                                "t={} node {id} kept {shippable} shippable journal row(s) \
                                 unshipped for 5 s behind {} deferred transaction(s) (held \
                                 {held:?})",
                                cluster.env.clock.elapsed_ms(),
                                held.deferred
                            ));
                        }
                    } else {
                        stalled.remove(&id);
                    }
                }
            }
        });
    }
    super::node::note_waiting("run", "clients".into());
    // A client whose op is never answered would run the clock forever
    // (paused time races: 85 000 simulated seconds in 30 s of wall for
    // long-delegated seed 70051 before the fix): a bound, and a failure
    // that names it.
    let client_cap = Duration::from_millis(cfg.settle_ms * 6);
    for c in clients {
        match tokio::time::timeout(client_cap, c).await {
            Ok(r) => r.expect("client task"),
            Err(_) => {
                // Plan 43 C2e (Q1): a root that cannot end a delegation's
                // generation without its group's tail makes the writes under
                // the subtree wait, an op of its own clients' included: that
                // is the rule, and the run ends `waiting_for_group` (no
                // operator acts in it). Anywhere else it is a hang.
                let gen_waits = cfg.abandon_after_ms.is_none()
                    && cluster
                        .ids()
                        .into_iter()
                        .map(|id| cluster.get(id))
                        .any(|n| n.alive() && n.view().delegation.gens.iter().any(|g| g.7 && !g.6));
                if gen_waits {
                    break;
                }
                // What the oracles recorded before the cap names the cause
                // when there is one (a retired holder whose grants stayed
                // live leaves its peers' ops waiting for an archive that
                // cannot come): the failure carries it, so a control of such
                // an oracle fails by its own text, not only by the cap.
                let recorded: Vec<String> = cluster
                    .leave_violations
                    .lock()
                    .unwrap()
                    .iter()
                    .chain(cluster.operator_failures.lock().unwrap().iter())
                    .chain(operator_failures.lock().unwrap().iter())
                    .cloned()
                    .collect();
                let held: Vec<_> = (cluster.ids().into_iter())
                    .map(|id| (id, cluster.get(id).view().stats))
                    .map(|(id, st)| (id, st.deps_cap_open, st.deleg_not_admitted))
                    .collect();
                failures.lock().unwrap().push(format!(
                    "a client op was never answered within {client_cap:?} of simulated time; \
                     waiting: {:?}; held by the append rule (node, ops, refused at the write): \
                     {held:?}{}",
                    super::node::WAITING.lock().unwrap(),
                    if recorded.is_empty() {
                        String::new()
                    } else {
                        format!("\n  already recorded: {recorded:?}")
                    }
                ));
                break;
            }
        }
    }
    for m in marker_tasks {
        // Watchers loop until the writers are done and the markers
        // settled; the writer tasks end on their own.
        let _ = tokio::time::timeout(Duration::from_secs(120), m).await;
    }
    super::node::note_waiting("run", "faults".into());
    for f in fault_tasks {
        f.await.expect("fault task");
    }
    super::node::note_waiting("run", "settle".into());
    // Every node that is still down and would come back has come back
    // by now (restart timers are inside the fault tasks). A node left
    // dead stays dead.

    // Settle: one more write from a live node. If the lease names a dead
    // node this brings the takeover forward (the model's
    // `failover_pending` exemption is only for the case nobody writes
    // again); and it ships one more segment, past the floor of any hint
    // an `EEXIST` refusal left outstanding (a hint retires only when the
    // applied position reaches the holder's next ship position, so an
    // idle cluster would otherwise keep it forever).
    let settle_thread = 1 << 20;
    if let Some(id) = cluster
        .ids()
        .into_iter()
        .find(|id| cluster.get(*id).alive())
    {
        let handle = cluster.get(id);
        let rid = handle.next_rid();
        let op = NsOp::Create("settle".into());
        let mop = mutate_op(&handle.meta, &op).expect("a create");
        history.invoke(settle_thread, rid, op);
        let mut done = false;
        for _ in 0..3 {
            match cluster.get(id).submit(rid, mop.clone()).await {
                Ok(ClientReply::Outcome(o)) => {
                    if let Ok(ret) = ns_ret(&o) {
                        history.ret(settle_thread, rid, ret);
                    }
                    done = true;
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
        if !done {
            abandoned.lock().unwrap().insert(rid);
        }
    }

    // An explicit publish from whoever holds the lease now (a snapshot's
    // `PublishNow`): the commit-prefix check then always has a commit at
    // the head to compare, and the control path is exercised.
    if let Some(lease) = read_lease(&bucket).await {
        if cluster.ids().contains(&lease.holder) && cluster.get(lease.holder).alive() {
            let _ = cluster
                .get(lease.holder)
                .control(constellation_authority::Control::PublishNow)
                .await;
        }
    }

    super::node::note_waiting("run", "quiescence".into());
    // Quiescence: no client op in flight, every live replica exactly the
    // log prefix at head, no job in the slot.
    let log_raw = constellation_store_s3::LogStore::new(bucket.raw());
    let mut waited = 0u64;
    let mut quiescent = false;
    let mut extra_settles = 0u64;
    // How long quiescence has been held by the empty-stream term alone (every
    // other term met), in the current run of polls; the longest run goes to
    // `Report::empty_stream_wait_max_ms`.
    let mut stream_held_ms = 0u64;
    let mut stream_wait_max_ms = 0u64;
    let world = cluster.env.world.clone();
    while waited < cfg.settle_ms {
        tokio::time::sleep(Duration::from_millis(SETTLE_POLL_MS)).await;
        waited += SETTLE_POLL_MS;
        if cfg.chunk_writes > 0.0 {
            // The operator procedure (see `operator_drop_hopeless`), again
            // at the settle's cadence for what appeared after the
            // clients finished.
            if waited.is_multiple_of(3_000) {
                operator_drop_hopeless(&cluster, &world, &fault_log, None, &mut BTreeMap::new())
                    .await;
            }
        }
        // A hint installed after the settle write (a replayed op refused
        // with `EEXIST` after the last segment shipped) retires only when
        // the log moves past its floor: write again, as a busy cluster
        // would. Production leaves such an idle hint be (M9's exit list).
        if waited.is_multiple_of(5_000) {
            let hinted = cluster
                .ids()
                .into_iter()
                .map(|id| cluster.get(id))
                .filter(|n| n.alive())
                .any(|n| n.view().speculation.outstanding > 0 && n.view().clients_in_flight == 0);
            if hinted {
                if let Some(id) = cluster
                    .ids()
                    .into_iter()
                    .find(|id| cluster.get(*id).alive())
                {
                    extra_settles += 1;
                    let handle = cluster.get(id);
                    let rid = handle.next_rid();
                    let op = NsOp::Create(format!("settle-{extra_settles}"));
                    let mop = mutate_op(&handle.meta, &op).expect("a create");
                    history.invoke(settle_thread + extra_settles, rid, op);
                    match handle.submit(rid, mop).await {
                        Ok(ClientReply::Outcome(o)) => {
                            if let Ok(ret) = ns_ret(&o) {
                                history.ret(settle_thread + extra_settles, rid, ret);
                            }
                        }
                        _ => {
                            abandoned.lock().unwrap().insert(rid);
                        }
                    }
                }
            }
        }
        let head = log_raw
            .list_segments()
            .await
            .map(|s| s.into_iter().max().unwrap_or(0))
            .unwrap_or(0);
        let live: Vec<Arc<NodeHandle>> = cluster
            .ids()
            .into_iter()
            .map(|id| cluster.get(id))
            .filter(|n| n.alive())
            .collect();
        let all = live.iter().all(|n| {
            let v = n.view();
            v.clients_in_flight == 0
                && v.claim_waits == 0
                && (!cfg.await_dead_delegates
                    || v.delegation.gens.iter().all(|g| {
                        g.6 || (g.7 && cfg.abandon_after_ms.is_none()) || cluster.get(g.1).alive()
                    }))
                && v.job.is_none()
                && super::node::is_quiescent(&n.meta)
                && constellation_authority::Replica::applied_seq(&*n.meta).unwrap_or(0) >= head
        });
        // A usable root whose table still lists a delegation stream with no
        // subtree is not quiescent: the release that emptied it is parked on
        // read grants (`ParkedWhat::ReleaseHeld`) that end within the read
        // TTL, and ends the stream when the last one lapses. The wait is
        // level-triggered and bounded by the existing `settle_ms`. A stream
        // that never ends keeps the run non-quiescent until the settle runs
        // out, and the run then fails as "did not reach quiescence" (its
        // `why` names the streams); `orphan_empty_stream` is not reached.
        // Plan 43 C2e: a delegation of a dead node that no live node knows as
        // a generation yet (the lease is nobody's: the root went away or
        // never claimed it back): the next op of any client would claim it
        // and find the generation waiting. The run asks for that claim,
        // and is not quiescent until a root has decided about it.
        let undecided = cfg.await_dead_delegates
            && !live
                .iter()
                .any(|n| n.view().ack.waiting_for_group.is_some())
            && live.first().is_some_and(|first| {
                first.meta.delegation_table().iter().any(|d| {
                    !cluster.get(d.node).alive()
                        && !live.iter().any(|n| {
                            n.view().delegation.gens.iter().any(|g| {
                                g.2 == d.gen && (g.6 || (g.7 && cfg.abandon_after_ms.is_none()))
                            })
                        })
                })
            });
        if undecided && waited.is_multiple_of(4_000) {
            // A write at a live node: it claims the root lease, learns the
            // generations its table lists, and finds them waiting. Bounded:
            // the op may be parked behind the wait itself.
            if let Some(n) = live.first() {
                extra_settles += 1;
                let handle = n.clone();
                let rid = handle.next_rid();
                let op = NsOp::Create(format!("settle-{extra_settles}"));
                let mop = mutate_op(&handle.meta, &op).expect("a create");
                history.invoke(settle_thread + extra_settles, rid, op);
                match tokio::time::timeout(Duration::from_secs(3), handle.submit(rid, mop)).await {
                    Ok(Ok(ClientReply::Outcome(o))) => {
                        if let Ok(ret) = ns_ret(&o) {
                            history.ret(settle_thread + extra_settles, rid, ret);
                        }
                    }
                    _ => {
                        abandoned.lock().unwrap().insert(rid);
                    }
                }
            }
        }
        let streams_open = live
            .iter()
            .any(|n| !usable_root_empty_streams(n).is_empty());
        if all && !undecided && streams_open {
            stream_held_ms += SETTLE_POLL_MS;
            stream_wait_max_ms = stream_wait_max_ms.max(stream_held_ms);
        } else {
            stream_held_ms = 0;
        }
        let all = all && !streams_open;
        if all && !undecided {
            quiescent = true;
            break;
        }
    }

    // Plan 30 §M14: no lock request, waiter or recall is left: every
    // parked request was served and every recall answered or outwaited.
    // A waiter nobody asks for any more is dropped after `4 × lock ttl`
    // of silence (`lock_serve_waiters`): the wait covers that, and is at
    // least 10 s.
    let mut locks_stuck = None;
    if cfg.lock_files > 0 {
        let mut drained = false;
        let lock_ttl_ms = (cfg.core)(1, 1).lock_ttl_ms;
        for _ in 0..(4 * lock_ttl_ms / 100 + 20).max(100) {
            let busy: Vec<(NodeId, usize, usize, usize)> = cluster
                .ids()
                .into_iter()
                .map(|id| cluster.get(id))
                .filter(|n| n.alive())
                .map(|n| {
                    let v = n.view();
                    (n.id, v.lock_requests, v.lock_waiters, v.lock_recalls)
                })
                .filter(|(_, a, b, c)| a + b + c > 0)
                .collect();
            if busy.is_empty() {
                drained = true;
                break;
            }
            locks_stuck = Some(busy);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        if drained {
            locks_stuck = None;
        }
    }

    sampler.abort();
    // Checks.
    let mut report = Report {
        seed,
        ..Default::default()
    };
    // ADR-43: a generation number names one grant for good. Two tenures that
    // minted the same one (a root deposed without knowing it, and its
    // successor; or the real log's number and the deposed root's re-mint of
    // it) read each other's per-generation state as their own. Checked first:
    // it is a property of the schedule, not of what the run did with it.
    let (repeat, minted) = mint_log.first_repeat();
    report.gens_minted = minted;
    report.empty_stream_wait_max_ms = stream_wait_max_ms;
    report.segments_landed = bucket.archive.landed();
    if let Some(gen) = repeat {
        return Err(format!(
            "generation {gen} minted twice (ADR-43: a number carries the epoch of the tenure that \
             minted it, one holder per epoch)\n  faults: {:?}",
            fault_log.lock().unwrap()
        ));
    }
    {
        let formed = cluster.epochs.lock().unwrap();
        report.epochs_formed = formed.len();
        report.epochs_missing_node = formed
            .iter()
            .filter(|m| m.len() < cfg.nodes as usize)
            .count();
    }
    report.epochs_continued = *cluster.epochs_continued.lock().unwrap();
    report.epochs_superseded = *cluster.epochs_superseded.lock().unwrap();
    report.authority_samples = super::epochs::SAMPLES.with(|s| s.get());
    report.fenced_release_samples = super::epochs::FENCED_RELEASE.with(|s| s.get());
    {
        let (checks, violations) = *marker_stats.lock().unwrap();
        report.marker_checks = checks;
        report.marker_violations = violations;
    }
    if let Some(what) = cluster.split_brains.lock().unwrap().first() {
        return Err(format!(
            "two authorities at once (plan 30 §M10): {what}\n  faults: {:?}",
            fault_log.lock().unwrap()
        ));
    }
    // Plan 30 §M14: mutual exclusion.
    report.locks = cluster.locks.counters();
    report.lock_sections = cluster.locks.sections();
    // F1: no held write landed inside another node's critical section,
    // nor over another node's newer acknowledged turn (unless rolled back
    // since).
    let rolled_back: HashSet<Rid> = cluster
        .ids()
        .into_iter()
        .flat_map(|id| {
            cluster
                .get(id)
                .shared
                .tentative
                .lock()
                .unwrap()
                .iter()
                .copied()
                .collect::<Vec<_>>()
        })
        .collect();
    let landed: Vec<super::locks::Landing> = cluster
        .ids()
        .into_iter()
        .flat_map(|id| cluster.get(id).shared.landed.lock().unwrap().clone())
        .collect();
    // The log's ends are read only when a landing could be skipped by them.
    let mut ends = super::locks::GenEnds::default();
    if cluster.locks.has_unaccepted_landing(&landed) {
        let log = check::replay_log(bucket.raw(), &BTreeSet::new()).await;
        let cuts = super::cut::StreamCuts::of_log(&log);
        ends.end = cuts
            .cut
            .into_iter()
            .filter(|(gen, _)| !cuts.abandoned.contains(gen))
            .collect();
        ends.reported = oracles.released_before_end.lock().unwrap().clone();
        ends.in_log = landed
            .iter()
            .map(|l| l.rid)
            .filter(|rid| log.completed_at.contains_key(rid))
            .collect();
    }
    cluster.locks.check_landings(&landed, &rolled_back, &ends);
    // The skips are counted by the check: the report's counters are read again.
    report.locks.held_landings_voided = cluster.locks.counters().held_landings_voided;
    report.locks.held_violations_voided = cluster.locks.counters().held_violations_voided;
    let lock_violations = cluster.locks.violations();
    if let Some(what) = lock_violations.first() {
        return Err(format!(
            "mutual exclusion violated (plan 30 §M14): {what} ({} violation(s))\n  faults: {:?}\n  \
             lock trace (last events):\n    {}",
            lock_violations.len(),
            fault_log.lock().unwrap(),
            cluster.locks.trace().join("\n    ")
        ));
    }
    // Plan 41 D3 review: no lane answer rests on the root's own proof of
    // liveness a freshness window after its takeover.
    {
        let late = bucket.probe_late.lock().unwrap();
        if let Some(what) = late.first().filter(|_| cfg.check_probe_dating) {
            return Err(format!(
                "probe dating violated (plan 41 D3): {what} ({} violation(s))\n  faults: {:?}",
                late.len(),
                fault_log.lock().unwrap(),
            ));
        }
    }
    let gaps = cluster.locks.visibility_gaps();
    if !gaps.is_empty() && std::env::var_os("AUTHORITY_SIM_VISIBILITY").is_some() {
        return Err(format!(
            "lock visibility gap (plan 30 §M14): {} ({} gap(s))\n  faults: {:?}\n  \
             lock trace (last events):\n    {}",
            gaps[0],
            gaps.len(),
            fault_log.lock().unwrap(),
            cluster.locks.trace().join("\n    ")
        ));
    }
    // Fairness: reported with the counters (`LockCounters::overtaken`);
    // the fault-free lock configurations assert none.
    for o in cluster.locks.overtakes().iter().take(3) {
        eprintln!("  lock fairness: {o}");
    }
    report.faults = fault_log.lock().unwrap().clone();
    report.simulated_ms = clock.elapsed_ms();
    {
        // A sweep greps this (`SWEEP-LEASE`): printed for passing and
        // failing seeds alike, before any check can fail the run.
        let ord = std::sync::atomic::Ordering::Relaxed;
        let (live, seals) = (
            oracles.leases.live_claims.load(ord),
            oracles.leases.seals_of_a_live_holder.load(ord),
        );
        if live + seals > 0 {
            eprintln!(
                "SWEEP-LEASE seed {seed}: ttl claims {} (of a live holder {live}), seals of a \
                 live holder {seals}, permitted claims {}",
                oracles.leases.ttl_claims.load(ord),
                oracles.leases.permitted_claims.load(ord)
            );
        }
    }
    let failed = failures.lock().unwrap().first().cloned();
    if let Some(f) = failed {
        print_end_views(&cluster, &history);
        // (An op without an answer may only be the sign of it.)
        let oracle = check::replay_log(bucket.raw(), &BTreeSet::new()).await;
        let took = root_took_changes(&cluster, &bucket, &oracles, &history, &oracle, &mut report);
        let took = took.await.map_or(String::new(), |e| format!("{e}\n  and "));
        let judged = report.gone_root_judged;
        return Err(format!(
            "{took}{f}\n  changes of a root gone for good judged: {judged}\n  faults: {:?}",
            report.faults
        ));
    }
    // Plan 30 §M9: under a durable acknowledgement policy an acknowledged
    // op is never exempt — a rollback of one is exactly what the backup
    // (or `ack=s3`) exists to make impossible, so only ops the client
    // abandoned (its process died with the call in flight) are tentative.
    // Plan 43 C1-3: a double fault (every copy of the rows down, or cut
    // from S3, past the point others may claim the lease) is still
    // classified and printed (`SWEEP-BUDGET`), but waives nothing: a claim
    // of a lease whose group may hold acknowledged rows fetches the sealed
    // tail of a member, or waits for one (`waiting_for_group`), so what was
    // acknowledged is never rolled back by the claim.
    let double_faults = cluster.budget_exceeded.lock().unwrap().clone();
    report.double_faults = double_faults;
    let strict_durability = cfg.strict_durability;
    // Plan 43 C1-3: what the failure budget used to excuse by classifying the
    // run is excused by what the plan keeps, for the class that keeps it: an
    // acknowledgement a lone node gave its own node's client (`Lone`: its
    // group is itself, no peer within the RTT budget) may be rolled back by a
    // deposition (plan 43 §5.7, C5 documents the lone branch); every other
    // class is a commit. What is excused is what the oracle judged `Lone`
    // from the lease and links it observed at the answer, not the core's
    // claim (the class-claim check judges that).
    let lone_answered = super::oracle::lone_answered(&oracles.acks.lock().unwrap());
    // A sweep greps this (`SWEEP-LONE-JUDGE`): the rolled-back rids whose
    // excuse the core's `Lone` claim and the oracle's judgement disagree on.
    let lone_claimed: HashSet<Rid> = oracles
        .acks
        .lock()
        .unwrap()
        .iter()
        .filter(|a| a.claimed.is_some_and(|c| c.is_singleton()) && !a.is_relay())
        .map(|a| a.rid)
        .collect();
    let mut lone_disagree: Vec<String> = Vec::new();
    let mut tentative: HashSet<Rid> = abandoned.lock().unwrap().clone();
    let acked: HashSet<Rid> = history.returned().into_iter().map(|(rid, _)| rid).collect();
    let mut rolled_back_acked = 0usize;
    let mut rolled_back_lone = 0usize;
    let (mut unseen_rolled_back, mut seen_rolled_back) = (0usize, 0usize);
    let (lag_rids, lag_max, lag_answers): (HashSet<Rid>, i64, usize) = {
        let lags = oracles.singleton_lags.lock().unwrap();
        (
            lags.iter().map(|(_, rid, _)| *rid).collect(),
            lags.iter().map(|(_, _, l)| *l).max().unwrap_or(0),
            lags.len(),
        )
    };
    for id in cluster.ids() {
        let n = cluster.get(id);
        for rid in n.shared.tentative.lock().unwrap().iter() {
            if acked.contains(rid) {
                rolled_back_acked += 1;
                if lone_answered.contains(rid) {
                    rolled_back_lone += 1;
                    if lag_rids.contains(rid) {
                        unseen_rolled_back += 1;
                    } else {
                        seen_rolled_back += 1;
                    }
                }
            }
            if !strict_durability || lone_answered.contains(rid) {
                tentative.insert(*rid);
            }
            if strict_durability && lone_claimed.contains(rid) != lone_answered.contains(rid) {
                lone_disagree.push(format!(
                    "node {id} rid {rid:?} claimed-lone {} judged-lone {}",
                    lone_claimed.contains(rid),
                    lone_answered.contains(rid)
                ));
            }
        }
        report.by_req_at_quiesce += n.view().by_req_len;
        report.stats.insert(id, n.stats());
        report.floor_truncated += n.meta.session().stats().floor_truncated;
        report.floor_join_truncated = constellation_meta::locks::floor_join_truncated_here()
            .saturating_sub(floor_join_before);
        report.lane.insert(id, n.shared.lane.lock().unwrap().stats);
        report
            .floor_ms
            .extend(n.shared.floor_ms.lock().unwrap().iter().copied());
        report.guard_rises += n
            .shared
            .guard_rises
            .load(std::sync::atomic::Ordering::Relaxed);
        report.guard_base_rises += n
            .shared
            .guard_base_rises
            .load(std::sync::atomic::Ordering::Relaxed);
        report.fast_path_executed += n
            .shared
            .fast_path_executed
            .load(std::sync::atomic::Ordering::Relaxed);
        let load = |a: &std::sync::atomic::AtomicU64| a.load(std::sync::atomic::Ordering::Relaxed);
        report.held_writes += load(&n.shared.held_writes);
        report.held_refused += load(&n.shared.held_refused);
        report.held_accepted += load(&n.shared.held_accepted);
        report.held_forced += load(&n.shared.held_forced);
        report.held_processed_late += load(&n.shared.held_processed_late);
        report.fast_waited += load(&n.shared.fast_waited);
        report.fast_answered += load(&n.shared.fast_answered);
        let ls = n.meta.locks().stats();
        report.token_rejections_at_write += ls.token_rejections_at_write;
        report.doubt_hold_lapsed_turns += ls.doubt_hold_lapsed_turns;
        report.doubt_gate_waits += ls.doubt_gate_waits;
        report.coholder_gate_waits += ls.coholder_gate_waits;
        report.coholder_gate_wait_ms_max = report
            .coholder_gate_wait_ms_max
            .max(ls.coholder_gate_wait_ms_max);
        report.owner_fenced_ops += ls.owner_fenced_ops;
        report.lapse_parks_refused += ls.lapse_parks_refused;
        report.doubts_evicted += ls.doubts_evicted;
        report.settle_waits += ls.settle_waits;
        for i in 0..4 {
            report.tokens_judged_exact[i] += ls.tokens_judged_exact[i];
            report.tokens_judged_window[i] += ls.tokens_judged_window[i];
        }
        report.max_backups = report.max_backups.max(load(&n.shared.max_backups) as usize);
        report.rebuilds.0 += load(&n.shared.rebuilds_ok);
        report.rebuilds.1 += load(&n.shared.rebuilds_failed);
    }
    if !lone_disagree.is_empty() {
        lone_disagree.sort();
        eprintln!("SWEEP-LONE-JUDGE seed {seed}: {}", lone_disagree.join("; "));
    }
    report.acked_rolled_back = rolled_back_acked;
    report.lone_rolled_back = rolled_back_lone;
    report.singleton_unseen_rolled_back = unseen_rolled_back;
    report.singleton_seen_rolled_back = seen_rolled_back;
    report.singleton_lag_answers = lag_answers;
    report.singleton_lag_max_ms = lag_max;
    if lag_answers > 0 || seen_rolled_back > 0 {
        // A sweep greps this (`SWEEP-SINGLETON`): ADR-50, S10-I6.
        eprintln!(
            "SWEEP-SINGLETON seed {seed}: {lag_answers} singleton answers while another node was \
             registered (lag up to {lag_max} ms), rolled back: {unseen_rolled_back} in that window, \
             {seen_rolled_back} outside it"
        );
    }
    // ADR-50, S10-I6: a `Singleton` answer is late to see a registered node
    // by no more than the roster poll and a second of delivery slack. (The
    // rollbacks outside that window, `seen_rolled_back`, are printed, not
    // failed: a singleton's unshipped rows legitimately come back when a node
    // that registered after they were answered takes the lease over, the
    // death-then-join window of Q6; a non-singleton rollback is I5's.)
    let poll_ms = if cfg.roster_refresh_ms == 0 {
        PEERS_TICK_MS
    } else {
        cfg.roster_refresh_ms as i64
    };
    if lag_max > poll_ms + 1_000 {
        return Err(format!(
            "singleton_lag: a Singleton answer was given {lag_max} ms after another node \
             registered (roster poll {poll_ms} ms + 1000)"
        ));
    }
    // F1: the sim's own invariant, enforced where it executes. A held
    // delegate write is finished as its commit returns, like the engine's
    // (`write_gate.rs`); one processed later answers from a state the engine
    // never has.
    if report.held_processed_late > 0 {
        return Err(format!(
            "held_processed_late: {} held delegate write(s) were processed after their commit \
             returned (the sim's timing is unfaithful)\n  faults: {:?}",
            report.held_processed_late, report.faults
        ));
    }
    if cfg.keeps_backups {
        let bound = backup_gap_bound_ms(&cfg);
        let gaps = oracles.backup_gap_ms.lock().unwrap().clone();
        report.backup_gap_ms = gaps.values().copied().max().unwrap_or(0);
        if report.backup_gap_ms > bound {
            return Err(format!(
                "a holder had no backup listed for longer than {bound} ms though a peer could be \
                 one (longest per node, ms: {gaps:?})\n  faults: {:?}",
                report.faults
            ));
        }
        let dropped: u64 = report
            .stats
            .values()
            .map(|s| s.backup_ack_timeouts - s.backup_candidates_unanswered)
            .sum();
        if dropped > 0 {
            return Err(format!(
                "a backup was dropped for want of acknowledgements ({dropped} time(s)) though \
                 it only lagged\n  faults: {:?}",
                report.faults
            ));
        }
    }
    // The runtime-lag configurations: every holder was alive throughout,
    // only late; a seal or a fast takeover deposed a live one. (Not
    // `backup_takeovers`: that counts any acquisition that re-applies a
    // backup tail, a released lease's included.)
    if cfg.live_holder {
        let taken: Vec<String> = report
            .stats
            .iter()
            .filter(|(_, s)| s.seals + s.s3_fast_takeovers > 0)
            .map(|(id, s)| {
                format!(
                    "node {id}: seals {} s3_fast_takeovers {}",
                    s.seals, s.s3_fast_takeovers
                )
            })
            .collect();
        if !taken.is_empty() {
            return Err(format!(
                "a live holder was sealed or taken over (it was only late): {taken:?}\n  faults: {:?}",
                report.faults
            ));
        }
    }
    // Plan 30 §M14: a later holder read an older turn than the one
    // written under the previous exclusive lock — unless that write's
    // acknowledgement was itself rolled back (tentative: `Local`'s L2
    // window, a crashed sequencer's unshipped journal).
    let stale: Vec<String> = cluster
        .locks
        .stale_reads()
        .into_iter()
        .filter(|(missed, read, _)| {
            // The missed turn's acknowledgement rolled back, or the value
            // read is an older turn replayed late over the newer ones
            // (`Local`: a crashed sequencer's stranded op, replayed by rid
            // — its effect lands where the replay does).
            !tentative.contains(missed) && !read.is_some_and(|r| tentative.contains(&r))
        })
        .map(|(_, _, s)| s)
        .collect();
    if !stale.is_empty() && cfg.lock_writes {
        return Err(format!(
            "stale read under a lock (plan 30 §M14, lock-to-unlock coherence): {} ({} stale \
             read(s))\n  faults: {:?}\n  lock trace (last events):\n    {}",
            stale[0],
            stale.len(),
            fault_log.lock().unwrap(),
            cluster.locks.trace().join("\n    ")
        ));
    }
    if let Some(busy) = locks_stuck {
        return Err(format!(
            "lock state never drained after the workload (node, requests, waiters, recalls): \
             {busy:?}\n  faults: {:?}\n  lock trace (last events):\n    {}",
            report.faults,
            cluster.locks.trace().join("\n    ")
        ));
    }
    if cfg.lock_files > 0 && cfg.lock_ratio > 0.0 {
        // The core's counter restarts with a restarted node (the one that
        // made every grant may have crashed since): the clients' `Granted`
        // answers count too.
        let grants: u64 = report.stats.values().map(|s| s.lock_grants).sum();
        if (grants == 0 && report.locks.granted == 0) || report.locks.acquired == 0 {
            return Err(format!(
                "a lock workload that never took a lock (vacuous): {grants} grants, {:?}\n  faults: {:?}",
                report.locks, report.faults
            ));
        }
    }
    report.longest_submit_ms = cluster
        .longest_submit_ms
        .load(std::sync::atomic::Ordering::Relaxed);
    report.failover_ms = cluster
        .failovers
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(_, d)| *d)
        .collect();
    let commit_list = commits.lock().unwrap().clone();
    let snapshots: BTreeSet<u64> = commit_list.iter().map(|c| c.applied).collect();
    let oracle = check::replay_log(bucket.raw(), &snapshots).await;
    // ADR-55: the strict table check (`no_grant_on_root_dir`) speaks first: a
    // grant on `/` is a violation of the log whatever else it breaks in the
    // run (a history, a quiescence), and the strict oracle is the one named.
    {
        let table: Vec<String> = super::sticky::StickyEnds::of_log(&oracle)
            .judge(&BTreeMap::new())
            .violations
            .into_iter()
            .filter(|v| v.starts_with("no_grant_on_root_dir"))
            .collect();
        if !table.is_empty() {
            return Err(format!(
                "sticky_ends_only_by_holder_or_operator: {}\n  faults: {:?}",
                table.join("; "),
                report.faults
            ));
        }
    }
    if let Some(e) =
        root_took_changes(&cluster, &bucket, &oracles, &history, &oracle, &mut report).await
    {
        return Err(format!("{e}\n  faults: {:?}", report.faults));
    }
    // Plan 43 C1-3 (G4): a claim that still waits for the tail of a group
    // none of whose members answers (no operator abandoned it, or none
    // could): the cluster is not meant to converge. What is owed instead:
    // every rid a client was acknowledged is carried by the log, a
    // journal, a backup tail or a member copy somewhere — nothing was
    // answered that no copy holds.
    print_end_views(&cluster, &history);
    let waiting_for_group = cluster
        .ids()
        .into_iter()
        .map(|id| cluster.get(id))
        .filter(|n| n.alive())
        .any(|n| {
            let v = n.view();
            // A claim waits for the tail of its lease's group, or a root
            // for the tail of a delegation's (plan 43 C2e).
            v.ack.waiting_for_group.is_some() || v.delegation.gens.iter().any(|g| g.7 && !g.6)
        });
    if waiting_for_group {
        report.waiting_for_group = true;
        // (Plan 43 C2: a settled op is no acknowledgement of an effect —
        // settled at its own node it has no row anywhere — and that it never
        // lands is the exactly-once and I4 checks'.)
        let held_by_a_node = |rid: Rid| {
            cluster
                .ids()
                .into_iter()
                .any(|id| super::node::meta_holds_rid(&cluster.get(id).meta, rid))
        };
        let refused = refused_but_ran(
            history.returned(),
            |rid| oracle.completed_at.contains_key(&rid),
            held_by_a_node,
        );
        if !refused.is_empty() {
            return Err(format!(
                "erofs_never_ran: {} rid(s) were answered EROFS, not executed, and completed or \
                 are held by a node: {refused:?}\n  faults: {:?}",
                refused.len(),
                report.faults
            ));
        }
        let nowhere = acked_nowhere(
            history.returned(),
            |rid| oracle.completed_at.contains_key(&rid),
            held_by_a_node,
            // Plan 46 M1.2 step 13 (`delegated-root-gone+commit` seed 1732): a
            // lone root's own client was answered on the root's disk alone and
            // a peer took the lease over by its TTL while the root was down:
            // the returned root rolled the unshipped answer back. The main
            // end-of-run path excuses exactly these (above); this one does
            // too, and no wider.
            |rid| {
                lone_answered.contains(&rid)
                    && cluster.ids().into_iter().any(|id| {
                        cluster
                            .get(id)
                            .shared
                            .tentative
                            .lock()
                            .unwrap()
                            .contains(&rid)
                    })
            },
        );
        if !nowhere.is_empty() {
            return Err(format!(
                "acked_held_somewhere: {} acknowledged rid(s) are in no log, journal, backup tail \
                 or member copy while a claim waits for the group: {nowhere:?}\n  faults: {:?}",
                nowhere.len(),
                report.faults
            ));
        }
        // Plan 46 M0.3: the unsettled `EIO`s this run told are counted (and
        // judged under `strict_unsettled`) like any other run's.
        let unsettled_violations = count_unsettled(
            &oracles,
            &mut report,
            &cluster.env.world,
            &bucket.archive,
            seed,
        );
        unsettled_end_checks(
            &oracles,
            &bucket.reach(),
            &report,
            unsettled_violations.len(),
            seed,
        )?;
        if let Some(first) = report.s4_strict.first() {
            return Err(format!(
                "{first}\n  ({} s4_release_read_recall violation(s); the run ended with a claim \
                 waiting for a group's tail)\n  faults: {:?}",
                report.s4_strict.len(),
                report.faults
            ));
        }
        if cfg.strict_unsettled {
            if let Some(first) = unsettled_violations.first() {
                return Err(format!(
                    "{first}\n  ({} I4 (unsettled EIO of a requester that was not isolated) \
                     violation(s), {} of them {S4_MARK}; the run ended with a claim waiting for \
                     a group's tail)\n  faults: {:?}",
                    unsettled_violations.len(),
                    unsettled_violations
                        .iter()
                        .filter(|m| m.contains(S4_MARK))
                        .count(),
                    report.faults
                ));
            }
        }
        check_primary_indexes(&cluster)?;
        return Ok(report);
    }
    // Plan 43 C2e: the operator ended a delegation generation whose group
    // had not handed over its tail (`abandon --gen`): the rows only
    // that group held were acknowledged and are not in the log. That is what
    // the command costs, and what it says it costs; these runs count them
    // (`operator_lost`) and judge them tentative. Only runs the operator
    // acted in get the allowance.
    {
        let mut failures = operator_failures.lock().unwrap().clone();
        failures.extend(cluster.operator_failures.lock().unwrap().iter().cloned());
        if !failures.is_empty() {
            return Err(format!(
                "operator_abandon: {failures:?}\n  faults: {:?}",
                report.faults
            ));
        }
    }
    let mut operator_lost_rids: BTreeSet<Rid> = BTreeSet::new();
    let mut abandon_rerun_rids: BTreeSet<(Rid, (u64, u64))> = BTreeSet::new();
    if !operator_abandoned.lock().unwrap().is_empty()
        || !cluster.abandoned_at.lock().unwrap().is_empty()
    {
        // Plan 46 M1.3 step 14: only a row the abandon gave up. A returned
        // rid the log never completed is excused when its answer was `Final`
        // (a holder's own disk) for a row `(g, idx)` of a generation the
        // operator abandoned (`GroupAbandoned` for `g`) and `idx` lies above
        // the cut of its end (`DelegateNodeEnded` through): the rows past the
        // cut are what the command costs. Any other never-completed
        // acknowledged rid is a loss.
        let cuts = super::cut::StreamCuts::of_log(&oracle);
        let acks = oracles.acks.lock().unwrap();
        let confirmed = operator_confirmed.lock().unwrap().clone();
        let given_up = |rid: &Rid| {
            acks.iter()
                .any(|a| a.rid == *rid && super::oracle::ack_given_up(a, &cuts, &confirmed))
        };
        let lost: Vec<Rid> = history
            .returned()
            .into_iter()
            .filter(|(rid, _)| !oracle.completed_at.contains_key(rid))
            .map(|(rid, _)| rid)
            .filter(|rid| given_up(rid))
            .collect();
        drop(acks);
        // An op still in a dead requester's inbox runs after the abandon, by
        // rid, as a new row of the root: the log completes it, apart from
        // the abandoned row (maintainer decision 2026-11-15).
        let returned: BTreeSet<Rid> = history.returned().into_iter().map(|(r, _)| r).collect();
        abandon_rerun_rids =
            super::oracle::abandon_rerun_rids(&oracles, &oracle, &cuts, &confirmed, &returned);
        report.operator_lost = lost.len();
        operator_lost_rids.extend(lost.iter().copied());
        // Rows a dead delegate group held that no client saw return.
        operator_lost_rids.extend(super::oracle::unlogged_delegate_rows(&oracles, &oracle));
        tentative.extend(lost);
    }
    // ADR-59: the double fault of a lost chunk plus an acknowledged operation
    // that needs it. The drop lists each such rid (`acked_lost`), warns of it
    // and counts it; the listing is what I2 (c) accepts for it, and
    // `drop_acked_loss_invisible` fails any acknowledged rolled-back rid the
    // drop did not list.
    // (ADR-59 part B: a drop's losses are not rids given here: the oracles
    // excuse the very row a `DropHeld` of the log names.)
    report.segments = oracle.segments;
    report.fenced = oracle.fenced;
    report.commits = commit_list.len();
    let events = same_inode_renames(history.events(), &oracle);
    report.ops_invoked = history.invoked();
    report.ops_returned = history.returned().len();
    report.erofs_returned = history
        .returned()
        .iter()
        .filter(|(_, ret)| *ret == NsRet::Erofs)
        .count();
    report.abandoned_returned = history
        .returned()
        .iter()
        .filter(|(_, ret)| *ret == NsRet::Abandoned)
        .count();
    report.sim_ms = SIM_START
        .with(|t| t.get())
        .map_or(0, |t| t.elapsed().as_millis() as u64);
    {
        let ok: HashSet<Rid> = history
            .returned()
            .into_iter()
            .filter(|(_, ret)| *ret == NsRet::Ok)
            .map(|(rid, _)| rid)
            .collect();
        for e in &events {
            if let super::history::HistEvt::Invoke { rid, op, .. } = e {
                match op {
                    NsOp::Link(..) if ok.contains(rid) => report.links_ok += 1,
                    NsOp::Exchange(..) if ok.contains(rid) => report.exchanges_ok += 1,
                    _ => {}
                }
                if let NsOp::Link(a, b) | NsOp::Rename(a, b) | NsOp::Exchange(a, b) = op {
                    if ok.contains(rid) && dir_of(a) != dir_of(b) {
                        report.cross_dir_ok += 1;
                    }
                }
            }
        }
    }
    // What an operator's drop rolled back and the log still carries an
    // outcome of is tentative for the checkers: its acknowledgement was
    // given before the drop, its effect lands after later ops.
    tentative.extend(super::oracle::survivors_of_drop(
        &oracle,
        &world.dropped_rids.lock().unwrap(),
    ));
    report.tentative = tentative.len();
    // What a refused or retired restore dropped is judged by the final-tree
    // oracle as an acknowledged write like any other: none is excused. The
    // excused set is counted directly here, after every waiver (abandoned
    // calls, rollbacks, the operator's losses, the survivors of a drop) is in
    // it: an acknowledged op that is in it is a waiver, unless another fault's
    // (the operator's declared losses, the client's abandoned calls).
    if cluster
        .restore_dropped
        .load(std::sync::atomic::Ordering::SeqCst)
    {
        // The operator's declared losses and the client's abandoned calls
        // are other faults' waivers, not the restore drop's.
        let abandoned_now = abandoned.lock().unwrap().clone();
        let waived = acked
            .iter()
            .filter(|r| {
                tentative.contains(r)
                    && !operator_lost_rids.contains(r)
                    && !abandoned_now.contains(r)
            })
            .count();
        println!("SWEEP-RESTORE-WAIVED seed {seed}: {waived}");
        if waived != 0 {
            return Err(format!(
                "restore_waived: {waived} acknowledged write(s) were excused in a run that \
                 dropped a restored state directory's rows\n  faults: {:?}",
                report.faults
            ));
        }
    }
    let lin_context = |e: String| {
        let listing: Vec<String> = events
            .iter()
            .map(|e| match e {
                super::history::HistEvt::Invoke { thread, rid, op } => format!(
                    "  invoke t{thread} rid({},{},{}) {op:?}{}",
                    rid.node,
                    rid.incarnation,
                    rid.seq,
                    if tentative.contains(rid) {
                        " [tentative]"
                    } else {
                        ""
                    }
                ),
                super::history::HistEvt::Return { thread, rid, ret } => format!(
                    "  return t{thread} rid({},{},{}) {ret:?}",
                    rid.node, rid.incarnation, rid.seq
                ),
            })
            .collect();
        format!(
            "{e}\n  faults: {:?}\n  history:\n{}\n  log: {:#?}\n  stats: {:#?}",
            report.faults,
            listing.join("\n"),
            oracle.describe,
            report.stats
        )
    };
    // The log-witnessed check is exact for this spec and always runs; the
    // generic tester's search is exponential in ops left in flight, so it
    // runs only while few ops are tentative (see `history.rs`).
    // Plan 30 §M11: under delegation the log orders keys of different
    // owners independently, so linearizability is per directory: every
    // check runs on the history projected to one directory (a rename
    // across two appears in both as its halves).
    let dirs = super::history::dirs_of(&events);
    let journal = journal_order(&oracle);
    let per_dir = !cfg.dirs.is_empty();
    let mut labels: Vec<String> = Vec::new();
    let projections: Vec<Vec<super::history::HistEvt>> = if per_dir {
        labels = dirs.iter().map(|d| format!("{d:?}")).collect();
        dirs.iter()
            .map(|d| super::history::project_dir(&events, d))
            .collect()
    } else {
        vec![events.clone()]
    };
    report.dirs_checked = projections.len();
    let mut witness = super::history::Witness::default();
    let dropped_rids: HashSet<Rid> = world.dropped_rids.lock().unwrap().iter().copied().collect();
    // ADR-59 (part A): an operator's drop rolls back an acknowledged
    // namespace op only if that op depends on the damaged inode's own keys
    // (`drop_rolled_back_independent_acked` otherwise): none of the sim's
    // namespace ops carries content, and what depended on the seed only
    // through a directory's merged attributes is no longer ordered after it.
    {
        let dropped_set = world.dropped_rids.lock().unwrap().clone();
        let survivors = super::oracle::survivors_of_drop(&oracle, &dropped_set);
        let acked_ns: BTreeSet<Rid> = events
            .iter()
            .filter_map(|e| match e {
                super::history::HistEvt::Return {
                    rid,
                    ret: NsRet::Ok,
                    ..
                } => Some(*rid),
                _ => None,
            })
            .collect();
        // (A namespace op the sim saw returned `Ok`, or an answer a client
        // was given: the node's own reply or a requester's relay of the
        // sequencer's, not the sequencer's `MutateReply` to the requester,
        // which a lost message never delivers; a content op's commit is only
        // the latter.)
        let mut acked = acked_ns.clone();
        acked.extend(
            oracles
                .acks
                .lock()
                .unwrap()
                .iter()
                .filter(|a| a.kind == super::oracle::OutcomeKind::Ok && !a.reply)
                .map(|a| a.rid),
        );
        let lost = super::oracle::drop_named_rids(&oracle);
        let reported = world.acked_lost_rids.lock().unwrap().clone();
        if let Some((check, rids)) = super::oracle::drop_ack_findings(&super::oracle::DropAcks {
            dropped: &dropped_set,
            acked_ns: &acked_ns,
            acked: &acked,
            completed: &|rid| oracle.completed_at.contains_key(rid),
            lost: &lost,
            reported: &reported,
        }) {
            let acks = oracles.acks.lock().unwrap();
            let why: Vec<String> = rids
                .iter()
                .map(|rid| {
                    let answers: Vec<String> = acks
                        .iter()
                        .filter(|a| a.rid == *rid)
                        .map(|a| {
                            format!(
                                "n{} {:?} relay={} class={:?} at {}ms",
                                a.node,
                                a.kind,
                                a.is_relay(),
                                a.judged.as_ref().and_then(|j| j.class),
                                a.at_ms
                            )
                        })
                        .collect();
                    format!(
                        "{rid:?}: survives={} answers={answers:?}",
                        survivors.contains(rid)
                    )
                })
                .collect();
            return Err(lin_context(format!(
                "{check}: repair drop-held rolled back {} acknowledged namespace op(s) that \
                 depend on none of the damaged inode's keys: {}",
                rids.len(),
                why.join("; ")
            )));
        }
    }
    for (seq, seg) in &oracle.unfenced {
        let journaled = oracles.journaled.lock().unwrap();
        if let Some(wrong) = journaled.wrong_spans(&seg.rows, &seg.records) {
            return Err(lin_context(format!("drop_spans: segment {seq}, {wrong}")));
        }
    }
    // (ADR-59 part B: no excuse by inode: what the drop rolled back is what
    // needs the lost content, and a refusal that saw an acknowledged effect
    // of a dropped op is a violation.)
    let operator_cost: HashSet<Rid> = HashSet::new();
    // The history's verdicts are kept and returned after the log oracles
    // below: a run that breaks both (a refused call whose rid also ran, now
    // that its `EROFS` return is in the history) names the log oracle the
    // fault is written for, as it did, and every run the history alone fails
    // still fails with its message.
    let mut history_err: Option<String> = None;
    let abandon_acks = oracles.acks.lock().unwrap().clone();
    let abandon_cuts = super::cut::StreamCuts::of_log(&oracle);
    let abandon_cost = |observer: &Rid, explainer: &Rid| {
        super::oracle::own_observed_operator_cost(
            &abandon_acks,
            &abandon_cuts,
            &operator_lost_rids,
            observer,
            explainer,
        )
    };
    for (i, proj) in projections.iter().enumerate() {
        match check_linearizable_witnessed_costed(
            proj,
            &tentative,
            &dropped_rids,
            &operator_cost,
            &oracle.completed_at,
            &journal,
            &abandon_cost,
        ) {
            Ok(w) => {
                witness.observed_tentative += w.observed_tentative;
                witness.observed_dropped += w.observed_dropped;
                witness.merge_abandon(&w);
                witness.observers.extend(w.observers);
            }
            Err(e) => {
                history_err.get_or_insert(lin_context(format!(
                    "[directory {}] {e}",
                    labels.get(i).cloned().unwrap_or_default()
                )));
            }
        }
    }
    report.observed_tentative = witness.observed_tentative;
    // EC2 campaign 7, finding B-1: across directories and owners, the
    // log keeps every node's program order (see `history.rs`).
    //
    // (Plan 43 C1-4 had left the rebuild stub out of this check: a deposed
    // root that never recovers let its clients' later ops go ahead of the
    // acknowledgements a delegation gave them before the root changed.
    // Plan 43 C2 closes that: a delegate acknowledges once its group holds
    // the row, so a root change cannot overtake an acknowledged row.)
    let resumed = resumed_own_stream_rows(&oracle, &oracles);
    if let Err(e) = super::history::check_session_order(
        &events,
        &tentative,
        &oracle.completed_at,
        &journal,
        &resumed,
    ) {
        history_err.get_or_insert(lin_context(e));
    }
    let late = super::check::no_op_reaches_a_later_one(&oracle, &events, &cluster.history.ticks());
    if let Some(first) = late.first() {
        history_err.get_or_insert(lin_context(format!("{} of them: {first}", late.len())));
    }
    // ADR-55 R-H (plan 46 M1.3 step 9): the root's own stream answers `Final`
    // on log rows plus the stream, so a refusal (or success) of such an answer
    // that only a rolled-back effect explains is not the L2 window (a holder
    // that had acknowledged a Local/Lone effect, then died): it is counted
    // always and fails the run under the gate I5 uses. It narrows the excuse
    // above for these answers; `observed_tentative` and the
    // `strict_durability` check below are as they were.
    let own_answered = super::oracle::own_stream_answered(
        &oracles.acks.lock().unwrap(),
        &oracles.own_stream_rows.lock().unwrap(),
    );
    // (No excuse for a refusal the ops of a `repair drop-held` explain: only
    // `strict_durability` below subtracts `observed_dropped`; the refusal
    // itself stays counted here.)
    // (A refusal whose every explaining op is an answer the operator's
    // `repair abandon --force` gave up, from the same generation at a lower
    // index, with its own row past the same cut, saw the operator's cost,
    // ADR-55 D3: counted in `own_observed_operator_cost`, never dropped
    // silently; the refusals of an abandon align with `ack_given_up`.)
    let mut observed_own: Vec<Rid> = witness
        .observers
        .iter()
        .filter(|rid| own_answered.contains(rid))
        .copied()
        .collect();
    observed_own.sort();
    let excusable = witness.excused_abandon_observers();
    let (excused, counted): (Vec<Rid>, Vec<Rid>) = observed_own
        .into_iter()
        .partition(|rid| excusable.contains(rid));
    let observed_own = counted;
    report.own_observed_operator_cost = excused.len();
    report.own_stream_observed_rolled_back = observed_own.len();
    if !observed_own.is_empty() && (cfg.strict_lone || cfg.strict_durability) {
        let acks = oracles.acks.lock().unwrap();
        let mut seen: Vec<String> = Vec::new();
        for rid in &observed_own {
            let answers: Vec<String> = acks
                .iter()
                .filter(|a| a.rid == *rid)
                .map(|a| {
                    format!(
                        "n{} {:?} class={:?} at {}ms tx.origin={:?}",
                        a.node,
                        a.kind,
                        a.judged.as_ref().and_then(|j| j.class),
                        a.at_ms,
                        a.judged
                            .as_ref()
                            .and_then(|j| j.tx.as_ref())
                            .map(|t| t.origin)
                    )
                })
                .collect();
            // The tentative ops invoked before this rid returned.
            let mut invoked: Vec<String> = Vec::new();
            for e in &events {
                match e {
                    super::history::HistEvt::Invoke { rid: r, op, .. } if tentative.contains(r) => {
                        invoked.push(format!(
                            "rid({},{},{}) {op:?}",
                            r.node, r.incarnation, r.seq
                        ));
                    }
                    super::history::HistEvt::Return { rid: r, .. } if r == rid => break,
                    _ => {}
                }
            }
            seen.push(format!(
                "{rid:?}: answers={answers:?} tentative ops invoked before it returned={invoked:?}"
            ));
        }
        return Err(lin_context(format!(
            "own_stream_observed_rolled_back: {} Final answer(s) of the root's own stream \
             observed an effect that was later rolled back (ADR-55 R-H: an own stream rests on \
             log rows plus the stream alone): {}",
            observed_own.len(),
            seen.join("; ")
        )));
    }
    let observed_by_protocol = witness.observed_tentative - witness.observed_dropped;
    if strict_durability && observed_by_protocol > 0 {
        let acks = oracles.acks.lock().unwrap();
        let mut seen: Vec<String> = witness
            .observers
            .iter()
            .map(|rid| {
                let answers: Vec<String> = acks
                    .iter()
                    .filter(|a| a.rid == *rid)
                    .map(|a| {
                        format!(
                            "n{} {:?} reply={} relay={} class={:?} at {}ms",
                            a.node,
                            a.kind,
                            a.reply,
                            a.is_relay(),
                            a.judged.as_ref().and_then(|j| j.class),
                            a.at_ms
                        )
                    })
                    .collect();
                format!("{rid:?}: answers={answers:?}")
            })
            .collect();
        seen.sort();
        return Err(lin_context(format!(
            "{} refusal(s) observed an acknowledged effect that was later rolled back \
             (impossible under a durable acknowledgement policy); the refusing ops' \
             rids observed: {}",
            observed_by_protocol,
            seen.join("; ")
        )));
    }
    // The generic tester enforces the same contract: a refusal that
    // observed a tentative effect (allowed above unless
    // `strict_durability`) is in flight forever, like that effect.
    let in_flight: HashSet<Rid> = tentative.union(&witness.observers).copied().collect();
    if events.len() <= STATERIGHT_EVENT_BOUND && in_flight.len() <= STATERIGHT_TENTATIVE_BOUND {
        for proj in &projections {
            if let Err(e) = check_linearizable(proj, &in_flight) {
                history_err.get_or_insert(lin_context(e));
            }
        }
        report.stateright_checked = true;
    }
    // Plan 46 M1.2 step 4: the root appends a delegate's row verbatim; a
    // record its tolerant apply skipped is a divergence (any fails), except
    // under `speculate_on_stale_base`, the knob that installs replies on a
    // base the requester lacks to show the divergence it causes.
    // (The knob is uniform across nodes, so node 1's config speaks for all.)
    let stale_base = (cfg.core)(1, 1).speculate_on_stale_base;
    for (id, stats) in &report.stats {
        if stats.deleg_append_uncompleted > 0 {
            return Err(format!(
                "node {id}: {} appended delegate row(s) that complete no rid\n  stats: {:#?}",
                stats.deleg_append_uncompleted, report.stats
            ));
        }
        if stats.deleg_append_skipped > 0 && !stale_base {
            return Err(format!(
                "node {id}: {} record(s) of a delegate's row skipped by the root's verbatim append\n  stats: {:#?}",
                stats.deleg_append_skipped, report.stats
            ));
        }
        // A reply's records that skip on the requester's replica mean the
        // reply's base did not cover what they need: with production rules a
        // base bug (the knob installs on a base the requester lacks, and the
        // skipping shadow or hint is refused, never trusted).
        if (stats.shadows_unapplied > 0 || stats.hints_unapplied > 0) && !stale_base {
            return Err(format!(
                "node {id}: {} shadow(s) and {} hint(s) whose records skipped on the requester's replica\n  stats: {:#?}",
                stats.shadows_unapplied, stats.hints_unapplied, report.stats
            ));
        }
        // Installed on a base the requester had not applied is the knob's
        // doing alone: `base_ok` is `base_held` without it.
        if stats.stale_base_uncovered > 0 && !stale_base {
            return Err(format!(
                "node {id}: {} shadow(s) or hint(s) installed on a base the requester had not applied, without the stale-base knob\n  stats: {:#?}",
                stats.stale_base_uncovered, report.stats
            ));
        }
    }
    // ADR-76 tripwires: a promise a forward made that a path then did not
    // honour (`finish_in_doubt` held the op to it), and an echo no honest
    // requester sends (an elapsed time longer than the holder's clock shows,
    // a budget above the settle window), are requester bugs. Any fails.
    for (id, stats) in &report.stats {
        if stats.echo_promise_held > 0
            || stats.echo_elapsed_impossible > 0
            || stats.echo_budget_invalid > 0
            || stats.echo_exec_unbound > 0
        {
            return Err(format!(
                "node {id}: the echo's promise broke (held {}, elapsed impossible {}, budget invalid {})\n  stats: {:#?}",
                stats.echo_promise_held,
                stats.echo_elapsed_impossible,
                stats.echo_budget_invalid,
                report.stats
            ));
        }
    }
    // B128 tripwire: the root's move of grants into a generation never takes
    // a record from an inode the node's own stream already serves (the
    // shared table's records of the stream stay where they are). Any fails.
    for (id, stats) in &report.stats {
        if stats.lock_move_took_served > 0 {
            return Err(format!(
                "node {id}: {} lock record(s) taken from inodes its own stream serves (lock_move_took_served)\n  stats: {:#?}",
                stats.lock_move_took_served, report.stats
            ));
        }
    }
    // Plan 46 M1.2 step 14: a root's append of a delegate's row is dropped or
    // kept as a member copy by every stranding pass, never queued for replay
    // (`Stranded::deleg_append_queued`, also a debug assertion). Any fails.
    for (id, stats) in &report.stats {
        if stats.deleg_append_queued > 0 {
            return Err(format!(
                "node {id}: {} root append(s) of a delegate's row queued for replay\n  stats: {:#?}",
                stats.deleg_append_queued, report.stats
            ));
        }
    }
    // Plan 46 M1.2 step 5 (c3-spec D3): a successor re-ships its sealed
    // tail verbatim; a record that does not apply is a broken premise and a
    // closed gate (`TailDiverged`), never a skip. Any fails the seed.
    // ADR-59 part B (B0): no two creates of the log carry one inode number.
    check::inode_numbers_unique(
        oracle
            .unfenced
            .iter()
            .map(|(seq, seg)| (*seq, seg.records.as_slice())),
    )?;
    for (id, stats) in &report.stats {
        if stats.tail_diverged > 0 {
            return Err(format!(
                "node {id}: the sealed tail did not apply ({} gate pass(es), TailDiverged; {} of them TailRowUnproven)\n  stats: {:#?}",
                stats.tail_diverged, stats.tail_row_unproven, report.stats
            ));
        }
        // S1 tripwire: an own committed row of a self-reclaimed tail lay
        // past the sealed hold and was not re-shipped. Any fails the seed.
        if stats.tail_own_gated_beyond_gap > 0 {
            return Err(format!(
                "node {id}: {} own committed row(s) of a self-reclaimed tail lay past the sealed hold (tail_own_gated_beyond_gap)\n  stats: {:#?}",
                stats.tail_own_gated_beyond_gap, report.stats
            ));
        }
        // W6 (the oracle's own sum, `oracles.gate`, is checked below as well).
        if stats.tail_beyond_gap_cut > 0 {
            return Err(format!(
                "node {id}: {} committed row(s) of a sealed tail cut at the gate (tail_beyond_gap_cut)\n  stats: {:#?}",
                stats.tail_beyond_gap_cut, report.stats
            ));
        }
        // A tail answer (a self-sealed claim's member copy, a fetched tail)
        // whose contiguous hold stops below its tip: the gate would drop the
        // rows past the gap. Any fails the seed.
        if stats.tail_answer_gaps > 0 {
            return Err(format!(
                "node {id}: {} tail answer(s) were not contiguous (tail_answer_gaps)\n  stats: {:#?}",
                stats.tail_answer_gaps, report.stats
            ));
        }
        // b677 tripwire: a holder about to ship a segment of an epoch whose
        // member copy it holds (a tenure a deposition or a seal ended,
        // revived). Any fails the seed.
        if stats.ship_over_own_member_copy > 0 {
            return Err(format!(
                "node {id}: {} segment(s) of an epoch this node holds the member copy of were about to ship (ship_over_own_member_copy)\n  stats: {:#?}",
                stats.ship_over_own_member_copy, report.stats
            ));
        }
        // (The sim injects no store read fault: an unreadable store here is a
        // bug, not a fault.)
        if stats.kept_install_unreadable > 0 || stats.kept_readopt_unreadable > 0 {
            return Err(format!(
                "node {id}: a kept union's stored tail was unreadable (kept_install_unreadable {}, kept_readopt_unreadable {})\n  stats: {:#?}",
                stats.kept_install_unreadable, stats.kept_readopt_unreadable, report.stats
            ));
        }
        if stats.kept_install_gaps > 0 {
            return Err(format!(
                "node {id}: {} kept union(s) would be stored below their tip (kept_install_gaps)\n  stats: {:#?}",
                stats.kept_install_gaps, report.stats
            ));
        }
        // Brehold (F-c): a tail row that executed was skipped because its rid
        // already has an `Abandoned` refusal here: a settle was answered
        // ahead of the tail's re-ship. Fails every configuration (a refusal
        // over an executed row by a repair drop is designed and not counted).
        if stats.tail_abandoned_over_executed > 0 {
            return Err(format!(
                "node {id}: {} executed row(s) of the sealed tail met an Abandoned refusal of their rid (tail_abandoned_over_executed)\n  stats: {:#?}",
                stats.tail_abandoned_over_executed, report.stats
            ));
        }
        // Brehold tripwires (all configurations): an execution or settle on an
        // epoch hold whose takeover gate is owed; a settle refused for good
        // over a row this node holds in a tail it owes; a re-claim that lost
        // its predecessor's tail.
        if stats.ungated_exec_on_gated_hold > 0
            || stats.settle_refused_with_row_in_unshipped_tail > 0
            || stats.reclaim_gate_lost_tail > 0
        {
            return Err(format!(
                "node {id}: brehold tripwire (ungated_exec_on_gated_hold {}, settle_refused_with_row_in_unshipped_tail {}, reclaim_gate_lost_tail {})\n  stats: {:#?}",
                stats.ungated_exec_on_gated_hold,
                stats.settle_refused_with_row_in_unshipped_tail,
                stats.reclaim_gate_lost_tail,
                report.stats
            ));
        }
        // A row of the tail whose rid the log had already carried is skipped,
        // not re-shipped (`tail_rid_done`, c3-spec §4.3): under strict
        // identity or verbatim the seed fails. It is a benign overlap, not a
        // divergence (the row's effect is in the log; seen on the step's
        // parent too, `backup-crash` seed 1004: the log held the row while
        // the backup still listed it), so `strict_commit` alone does not
        // fail on it.
        if stats.tail_done_skipped > 0 && (cfg.strict_identity || cfg.strict_verbatim) {
            return Err(format!(
                "node {id}: {} row(s) of the sealed tail were skipped for an outcome already here\n  stats: {:#?}",
                stats.tail_done_skipped, report.stats
            ));
        }
    }
    // W6: the sealed-tail gates over every incarnation, in every configuration
    // and for every kind of gate (`check::gate_verdict`).
    oracles.gate.verdict(
        |epoch, first, last| check::log_carries_row(&oracle, epoch, first, last),
        |rid| oracle.completed.contains_key(&rid) || oracle.refused_at.contains_key(&rid),
        cfg.abandon_after_ms.is_some(),
    )?;
    // ADR-55's append rule: an own op it holds has a deadline that ends it.
    if let Some((node, st)) = report.stats.iter().find(|(_, st)| st.deps_cap_undated > 0) {
        return Err(format!(
            "append rule: node {node} held an op of its own past its deadline, {} time(s)",
            st.deps_cap_undated
        ));
    }
    // The causal cut: a refusal for lacking deps at the current root (see
    // `Oracles::note_deps_refused`; a deposed root's refusal is no
    // violation, `long-delegated-late-answers` seed 4947).
    if let Some(why) = oracles.causal_cut.lock().unwrap().first() {
        return Err(format!("causal cut: {why}\n  stats: {:#?}", report.stats));
    }
    if report.marker_violations > 0 {
        return Err(format!(
            "marker order violated {} times (of {} checks)\n  faults: {:?}",
            report.marker_violations, report.marker_checks, report.faults
        ));
    }
    // Fix "capture under an epoch hold": the chunk rule and the log's
    // liveness behind a deferred transaction.
    {
        let violations = world.violations.lock().unwrap().clone();
        if let Some(what) = violations.first() {
            return Err(format!(
                "a segment named a chunk S3 does not hold: {what} ({} violation(s))\n  faults: {:?}",
                violations.len(),
                fault_log.lock().unwrap()
            ));
        }
        if cfg.proof_ms > 0 {
            let log = constellation_store_s3::LogStore::new(bucket.raw());
            let ahead = super::chunks::grants_ahead_of_rows(&log).await;
            if let Some(what) = ahead.first() {
                return Err(format!(
                    "a grant overtook a change under its directory: {what} ({} in all)\n  \
                     faults: {:?}",
                    ahead.len(),
                    fault_log.lock().unwrap()
                ));
            }
        }
        sampler_stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let stall_violations = stall_violations.lock().unwrap().clone();
        if let Some(what) = stall_violations.first() {
            return Err(format!(
                "the log stalled behind a deferred transaction: {what}\n  faults: {:?}",
                fault_log.lock().unwrap()
            ));
        }
        let ord = std::sync::atomic::Ordering::Relaxed;
        report.chunk_writes = world.writes.load(ord);
        report.chunks_uploaded = world.uploaded.load(ord);
        report.remote_enrolled = world.remote_enrolled.load(ord);
        report.remote_acked = world.remote_acked.load(ord);
        report.deferred_seen = world.deferred_seen.load(ord);
        report.proofs_expired = world.proofs_expired.load(ord);
        report.grants_kept_seen = world.grants_kept_seen.load(ord);
        report.remote_dropped = world.remote_dropped.load(ord);
        report.drop_counts = *world.drop_counts.lock().unwrap();
        report.drop_rolled_back = world.dropped_rids.lock().unwrap().iter().copied().collect();
        report.member_gone = !world.gone.lock().unwrap().is_empty();
        report.held_back = world.held_back.load(ord);
        report.awaited_uploaded = world.awaited_uploaded.load(ord);
    }
    let counts = bucket.counts();
    report.s3_puts = counts.puts;
    report.probe_races = bucket
        .probe_races
        .load(std::sync::atomic::Ordering::Relaxed);
    report.s3_gets = counts.gets;
    report.p2p_sent = *bus.sent.lock().unwrap();
    report.hold_answers_lost = *bus.hold_answers_lost.lock().unwrap();
    let context = format!(
        "\n  faults: {:?}\n  log: {:#?}\n  stats: {:#?}",
        report.faults, oracle.describe, report.stats
    );
    // A convergence miss names an inode; the history says which ops
    // made it (M12 round 2, seed 10146 of the long-sessions configuration).
    check::check_commits(&commit_list, &oracle).map_err(|e| format!("{e}{context}"))?;
    super::facts::check(
        constellation_store_s3::LogStore::new(bucket.raw()),
        &commit_list,
    )
    .await
    .map_err(|e| format!("{e}{context}"))?;

    let lease = read_lease(&bucket).await;
    let failover_pending = lease.as_ref().is_some_and(|l| {
        l.holder != 0
            && !l.released
            && !(cluster.ids().contains(&l.holder) && cluster.get(l.holder).alive())
    });
    let converged_checkable = quiescent && !failover_pending;
    if !converged_checkable {
        let claim_drops = oracles.claim_drops.lock().unwrap().clone();
        super::oracle::claim_drops_verdict(&oracle, &claim_drops, None)
            .map_err(|e| format!("{e}\n  faults: {:?}", report.faults))?;
    }
    if converged_checkable {
        let (log, replicas) = replicas_level_with_log(&cluster, &bucket)
            .await
            .map_err(&lin_context)?;
        check::check_convergence(&replicas, &log).map_err(|e| lin_context(e.to_string()))?;
        report.converged_checked = true;
        // Plan 46 M0.3: the overwrites' final state (`tloss-two-node`).
        if cfg.trunc_commit_ratio > 0.0 {
            let recs = cluster.trunc.lock().unwrap().clone();
            let node = cluster
                .ids()
                .into_iter()
                .map(|id| cluster.get(id))
                .find(|n| n.alive());
            if let Some(n) = node {
                let mut finals = BTreeMap::new();
                for r in &recs {
                    let (parent, leaf) = split_name(&n.meta, &r.name);
                    let file = n
                        .meta
                        .child_ino(parent, &leaf)
                        .ok()
                        .flatten()
                        .and_then(|ino| {
                            let size = constellation_meta::MetaStore::getattr(&*n.meta, ino)
                                .ok()
                                .flatten()?
                                .size;
                            let manifest = n
                                .meta
                                .subtree_manifests(parent)
                                .ok()?
                                .into_iter()
                                .find(|(i, _, _)| *i == ino)
                                .map(|(_, m, _)| m);
                            Some((size, manifest))
                        });
                    finals.insert(r.name.clone(), file);
                }
                report.trunc_files_checked =
                    super::history::check_trunc_commits(&recs, &finals, CHUNK_SIZE as u64)
                        .map_err(&lin_context)?;
            }
        }
        // Plan 43 C1-4 (`member_copies_drained`): at convergence every row a
        // node kept as a member of a group the archive carries is gone. A
        // row of a group-committed transaction left over is either a commit
        // that was lost or a drop the rules missed; both fail.
        let mut left: Vec<String> = Vec::new();
        for id in cluster.ids() {
            let n = cluster.get(id);
            if !n.alive() {
                continue;
            }
            let rows = constellation_authority::Replica::member_copy_rows(&*n.meta);
            if rows > 0 {
                let epochs = constellation_authority::Replica::member_copy_epochs(&*n.meta);
                // Which rows: their journal place, origin and records.
                let what: Vec<String> = epochs
                    .iter()
                    .filter_map(|e| n.meta.member_copy_rows(*e).ok().flatten())
                    .flat_map(|(_, rows)| rows)
                    .map(|m| {
                        // Where each node's log carries the row's rid (`Some(Some(pos))`):
                        // carried everywhere it should be is a drop the rules missed;
                        // carried nowhere is a commit that was lost.
                        let carried: Vec<String> = cluster
                            .ids()
                            .into_iter()
                            .filter_map(|other| {
                                let o = cluster.get(other);
                                let rid = m.rid.or_else(|| {
                                    m.tx.records.iter().find_map(|r| match r {
                                        LogRecord::Completed { rid }
                                        | LogRecord::Refused { rid, .. } => Some(*rid),
                                        _ => None,
                                    })
                                })?;
                                o.alive().then(|| {
                                    format!(
                                        "{other}:{:?}/{:?}",
                                        o.meta.completed_position(rid).ok().flatten(),
                                        o.meta.refused_code(rid).ok().flatten()
                                    )
                                })
                            })
                            .collect();
                        format!(
                            "rows {}..={} origin {:?} class {:?} {:?} rid {:?} carried [{}]",
                            m.tx.first,
                            m.tx.last,
                            m.tx.origin,
                            m.class,
                            m.tx.records,
                            m.rid,
                            carried.join(" ")
                        )
                    })
                    .collect();
                left.push(format!(
                    "node {id}: {rows} row(s) of epoch(s) {epochs:?}: {}",
                    what.join("; ")
                ));
            }
        }
        // ADR-57 (`read_holds_gone`): a read hold is a pending acknowledged
        // row; at convergence every row is back or final, so none is left.
        let mut holds: Vec<String> = Vec::new();
        for id in cluster.ids() {
            let n = cluster.get(id);
            if n.alive() {
                let h = n.meta.read_holds();
                if !h.is_empty() {
                    // What the copies hold meanwhile: a hold whose row is no
                    // longer in a copy is a release that was missed.
                    let copies: Vec<String> =
                        constellation_authority::Replica::member_copy_epochs(&*n.meta)
                            .iter()
                            .filter_map(|e| {
                                n.meta.member_copy_rows(*e).ok().flatten().map(|r| (e, r))
                            })
                            .map(|(e, (info, rows))| {
                                format!(
                                    "epoch {e} {info:?}: {:?}",
                                    rows.iter()
                                        .map(|m| (
                                            m.tx.first,
                                            m.tx.last,
                                            m.tx.origin,
                                            m.rid,
                                            // Where the log has the rid (position 0: carried).
                                            m.rid.map(|r| n
                                                .meta
                                                .completed_position(r)
                                                .ok()
                                                .flatten()),
                                        ))
                                        .collect::<Vec<_>>()
                                )
                            })
                            .collect();
                    holds.push(format!(
                        "node {id}: {} hold(s) (slot, first) {h:?}; copies {copies:?}",
                        h.len()
                    ));
                }
            }
        }
        report.read_holds_left = holds.len();
        report.read_holds_abandoned = cluster
            .ids()
            .into_iter()
            .map(|id| cluster.get(id))
            .filter(|n| n.alive())
            .map(|n| n.meta.read_hold_stats().abandoned)
            .sum();
        if !holds.is_empty() {
            findings.push(lin_context(format!(
                "read_holds_gone: read holds outlive the run at convergence: {holds:?}"
            )));
        }
        report.member_copy_rows_left = left.len();
        if !left.is_empty() && (cfg.strict_durability || cfg.strict_verbatim) {
            findings.push(lin_context(format!(
                "member_copies_drained: member copies outlive the archive at convergence: {left:?}"
            )));
        }
        if !findings.is_empty() {
            // (Printed here too: a panic in a check below would hide them.)
            for finding in findings.iter().filter_map(|f| f.lines().next()) {
                eprintln!("SWEEP-FINDING seed {seed}: {finding}");
            }
            // (A log check below may end the run before it says this.)
            findings.push(match history_err.take() {
                Some(e) => e,
                None => "the history is in order so far".into(),
            });
        }
    } else if !quiescent {
        // What keeps each node from quiescence (phase 2b diagnostics).
        let why: Vec<String> = cluster
            .ids()
            .into_iter()
            .map(|id| cluster.get(id))
            .filter(|n| n.alive())
            .map(|n| {
                let rows = constellation_authority::Replica::take_journal(&*n.meta, 12)
                    .map(|b| {
                        b.into_iter()
                            .map(|(s, r)| format!("{s}:{r:?}"))
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                // The chunk model: pending rows (hash, in S3, inode),
                // remote marks, chunks only this node's disk holds.
                let pending: Vec<_> = n
                    .meta
                    .pending_uploads()
                    .unwrap_or_default()
                    .iter()
                    .map(|(h, i)| (format!("{h}"), world.in_s3(h), *i))
                    .collect();
                let remote: Vec<_> = n
                    .meta
                    .remote_chunks()
                    .unwrap_or_default()
                    .iter()
                    .map(|c| format!("{c:?}"))
                    .collect();
                let empty_streams: Vec<String> = usable_root_empty_streams(&n)
                    .iter()
                    .map(|st| {
                        format!(
                            "(node {}, {})",
                            st.node,
                            constellation_meta::delegation::GenLabel::of(st.gen)
                        )
                    })
                    .collect();
                format!(
                    "node {}: pending {:?} remote {:?} dirty {} job {:?} journal {:?} held {:?} \
                     speculation {:?} live {:?} replays {} empty streams {:?}",
                    n.id,
                    pending,
                    remote,
                    world.dirty_on(n.id),
                    n.view().job_phase,
                    rows,
                    n.meta.held_summary(),
                    n.meta.speculation_counts().ok(),
                    n.meta.speculation_live_debug(),
                    n.meta.pending_replays().map(|q| q.len()).unwrap_or(0),
                    empty_streams
                )
            })
            .collect();
        return Err(format!(
            "the cluster did not reach quiescence within {}ms of simulated time\n  why: {:#?}\n  faults: {:?}\n  views: {:?}",
            cfg.settle_ms,
            why,
            report.faults,
            cluster
                .ids()
                .into_iter()
                .map(|id| (id, cluster.get(id).alive(), cluster.get(id).view()))
                .collect::<Vec<_>>()
        ));
    }
    // Plan 30 §M6: per-node read-your-writes and monotonic reads, with the
    // log as the witness (see `session.rs`). Enforced when reads wait.
    // An op answered `Abandoned` (plan 43 C2: settled at its deadline, no
    // effect in the log, ever) was in doubt until then, like a tentative
    // one: a deposed holder that executed it before it learned of the seal
    // showed its effect to its own readers until the successor's segment
    // rolled it back (`long-delegated-late-answers` 7211: node 2's create,
    // forwarded to the sealed root node 1, seen by a read there 70 ms
    // before the strand). Its effect explains a read the way a rolled-back
    // op's does.
    let session_tentative: HashSet<Rid> = tentative
        .iter()
        .copied()
        .chain(
            history
                .returned()
                .into_iter()
                .filter(|(_, ret)| *ret == NsRet::Abandoned)
                .map(|(rid, _)| rid),
        )
        .collect();
    report.sessions = super::session::check_sessions(
        &events,
        &history.ticks(),
        &history.reads(),
        &session_tentative,
        &oracle.completed_at,
        &oracle.refused_at,
        &journal,
        &refused_journal_order(&oracle),
        &sequencer_order(&oracle),
        &exec_identity(&oracle),
        // The fallback window's scope (above).
        if per_dir {
            super::session::Scope::Dir
        } else {
            super::session::Scope::Global
        },
    );
    if cfg.session_wait {
        if let Some((checker, what)) = report.sessions.violations.first() {
            return Err(lin_context(format!(
                "session guarantee violated ({checker}): {what}"
            )));
        }
    }
    // ADR-57 P5 (`recall_dropped_acked`): a recall drops the delegate rows a
    // deposed root appended past the generation's cut, which nobody was
    // told were committed. A dropped row whose rid the history shows
    // acknowledged `Ok` and the log never carried is an acknowledged row
    // lost (the fix is in the seal, not a hold).
    {
        report.hold_lifetimes_ms = hold_lifetimes.lock().unwrap().clone();
        let drops = recall_drops.lock().unwrap().clone();
        report.recall_dropped = drops.len();
        let acked: HashSet<Rid> = history
            .returned()
            .into_iter()
            .filter(|(_, ret)| *ret == NsRet::Ok)
            .map(|(rid, _)| rid)
            .collect();
        let lost: Vec<_> = drops
            .iter()
            .filter(|(_, _, _, rid)| acked.contains(rid) && !oracle.completed_at.contains_key(rid))
            .collect();
        report.recall_dropped_acked = lost.len();
        if !lost.is_empty() {
            return Err(lin_context(format!(
                "recall_dropped_acked: a recall dropped delegate rows (node, gen, idx, rid) \
                 whose rid was acknowledged and never reached the log: {lost:?}"
            )));
        }
    }
    // Plan 30 §M8: close-to-open across nodes (see `cto.rs`); enforced
    // under `strict`, reported otherwise.
    // Plan 43 C7-F F-a: a holder's beat guard is meant to be fixed once its
    // takeover is over, save for what protects a lease-capped right (a
    // subtree grace, a hold-era grant): a base that rose after a successor
    // may have heard the lower value would let it cap its floor below what
    // the holder waits out.
    if report.guard_base_rises > 0 {
        return Err(format!(
            "a beat guard's base (floor, quarantines) rose after it was published \
             {} time(s)\n  faults: {:?}",
            report.guard_base_rises, report.faults
        ));
    }
    report.cto = super::cto::check_cto(
        &events,
        &history.ticks(),
        &history.reads(),
        &tentative,
        &oracle.completed_at,
    );
    // With P2P off there is no ReadIndex: a strict read tails S3, which
    // covers closes whose records are in the log (inbox writes) but not a
    // holder's own acked-unshipped writes (see `core::readindex`, "P2P
    // off"). Reported there, enforced with P2P.
    let p2p = (cfg.core)(1, 1).p2p;
    if cfg.strict && p2p {
        if let Some(what) = report.cto.violations.first() {
            return Err(format!(
                "close-to-open violated (cto=strict): {what}\n  faults: {:?}\n  stats: {:#?}",
                report.faults, report.stats
            ));
        }
    }
    report.in_doubt_answers = in_doubt.lock().unwrap().len();
    check::check_in_doubt_answers(&in_doubt.lock().unwrap(), &oracle).map_err(|e| {
        format!(
            "{e}\n  faults: {:?}\n  log: {:#?}\n  stats: {:#?}",
            report.faults, oracle.describe, report.stats
        )
    })?;
    let power_lost = cluster.power_lost_rids.lock().unwrap().clone();
    report.power_loss_excused = check::check_exactly_once(
        &history.returned(),
        &tentative,
        &power_lost,
        &oracle,
        converged_checkable,
    )
    .map_err(|e| {
        format!(
            "{e}\n  faults: {:?}\n  log: {:#?}\n  stats: {:#?}",
            report.faults, oracle.describe, report.stats
        )
    })?;
    // Plan 43 C0: the commit-rule oracles. Always counted; each fails the
    // run only under its strict flag (the counters of a violating seed are
    // in the report's failure text).
    let in_doubt_answers = in_doubt.lock().unwrap().clone();
    // Each rolled-back rid's latest rollback (I5 judges the answers before
    // it); one the replay queue never named (a journaled refusal's) is
    // judged against every answer.
    let rolled_back_at: HashMap<Rid, u64> = {
        let mut at: HashMap<Rid, u64> = rolled_back.iter().map(|r| (*r, 0)).collect();
        let mut named: HashSet<Rid> = HashSet::new();
        for id in cluster.ids() {
            for (rid, tick) in cluster.get(id).shared.rolled_back_at.lock().unwrap().iter() {
                if let Some(t) = at.get_mut(rid) {
                    *t = (*t).max(*tick);
                    named.insert(*rid);
                }
            }
        }
        for (rid, t) in at.iter_mut() {
            if !named.contains(rid) {
                *t = u64::MAX;
            }
        }
        at
    };
    let mut found = super::oracle::end_of_run(
        &oracles,
        &oracle,
        &in_doubt_answers,
        &rolled_back_at,
        &world.dropped_head.lock().unwrap().clone(),
        &operator_lost_rids,
        &abandon_rerun_rids,
        &cluster.abandoned_at.lock().unwrap().clone(),
        converged_checkable,
    );
    let operator_gave_up: BTreeSet<Rid> = world
        .dropped_head
        .lock()
        .unwrap()
        .keys()
        .copied()
        .chain(operator_lost_rids.iter().copied())
        .collect();
    // One settle window and the classifier's root floor (`F`): what an op that
    // waited on an abandoned generation may last after the abandon.
    let (abandon_bound_ms, abandon_run_floor_ms, abandon_read_window_ms) = {
        let node = cluster.ids().into_iter().next().unwrap_or(1);
        let cfg = (cluster.env.config)(node, 1);
        let dl = constellation_authority::deadlines::Deadlines::new(&cfg);
        // ADR-90: the end of a non-stealable stream waits for the holder's last
        // renewal's read window: up to the reclaim horizon (`d + m`) after the
        // renewal, and a takeover's slack more (`inherit_slack_ms`, at most
        // `backup_takeover_ms`; the fallback floor of a stream with no window
        // slot, `now + H + slack`, is no more). It applies to a non-stealable
        // stream only; a placed or manual one ends as it did.
        let read_window = if cfg.holder_reads_unbounded {
            0
        } else {
            dl.reclaim_horizon + cfg.backup_takeover_ms
        };
        // (The probe alternates the holder and the root: a send that nobody
        // answers waits out the forward timeout and the back-off, and the
        // root's `HolderUnreachable` backs the op off by the forward timeout.)
        let cycle =
            2 * (dl.base.forward_timeout + dl.base.forward_backoff) + 2 * oracles.reach.p2p_hi_ms();
        (
            dl.settle_window + oracles.reach.root_floor_ms(),
            cycle,
            read_window,
        )
    };
    let abandoned_non_stealable = cluster.abandoned_non_stealable.lock().unwrap().clone();
    let abandoned_gens = cluster.abandoned_at.lock().unwrap().clone();
    let ackfix = oracles.ackfix.findings(
        &oracles,
        &super::ackfix::EndOfRun {
            log: &oracle,
            in_doubt: &in_doubt_answers,
            operator_gave_up: &operator_gave_up,
            converged: converged_checkable,
            abandoned_at: &abandoned_gens,
            abandon_bound_ms,
            abandon_read_window_ms,
            abandoned_non_stealable: &abandoned_non_stealable,
            abandon_run_floor_ms,
            alive: &|n| cluster.ids().contains(&n) && cluster.get(n).alive(),
            linked: &|a, b| cluster.env.bus.linked(a, b),
        },
    );
    report.ackfix_violations = [
        ackfix.i1r.len(),
        ackfix.acked_in_log.len(),
        ackfix.acked_never_replayed.len(),
        ackfix.no_eio_ran_nowhere.len(),
        ackfix.positions.len(),
        ackfix.barrier.len(),
        ackfix.abandon_waits.len(),
    ];
    report.eio_after_awaiting = ackfix.eio_after_awaiting;
    report.unsettled_eio_landed = ackfix.unsettled_eio_landed;
    report.peer_answers_checked = ackfix.peer_answers_checked;
    report.held_archive_answers = ackfix.held_archive_answers;
    report.indexes_reused = cluster
        .power_losses
        .lock()
        .unwrap()
        .iter()
        .filter(|(node, ..)| cluster.ids().contains(node))
        .map(|(node, gen, kept, top)| {
            let now = cluster.get(*node).meta.delegate_idx(*gen).unwrap_or(0);
            now.min(*top).saturating_sub(*kept)
        })
        .sum();
    report.positions_recorded = ackfix.positions_recorded;
    let outcome_conflicts = bucket.archive.conflicting_outcomes();
    let mut o7_violations = cluster.env.bus.o7_violations();
    o7_violations.extend(bucket.archive.skipped_journal_replays());
    let stream_holes = bucket.archive.stream_holes();
    // `AUTHORITY_SIM_ORACLE_DEBUG=1`: what the end of the run found (the
    // relays no judged answer backs, the unjournaled refusals that landed).
    if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some() {
        if found.i2c_operator_lost > 0 {
            eprintln!(
                "ORACLE-END i2c operator-lost exempt: {}",
                found.i2c_operator_lost
            );
        }
        for text in found
            .i1
            .iter()
            .filter(|t| t.contains("relay of rid"))
            .chain(&found.unjournaled_landed)
        {
            eprintln!("ORACLE-END {text}");
        }
        // What became of each rid an operator's drop rolled back.
        for rid in world.dropped_rids.lock().unwrap().iter() {
            let fate: Vec<String> = oracle
                .unfenced
                .iter()
                .flat_map(|(seq, seg)| {
                    seg.records
                        .iter()
                        .enumerate()
                        .filter_map(move |(i, rec)| match rec {
                            constellation_meta::LogRecord::Completed { rid: r } if r == rid => {
                                Some(format!("completed seg{seq}#{i}"))
                            }
                            constellation_meta::LogRecord::Refused { rid: r, code } if r == rid => {
                                Some(format!("refused({code:?}) seg{seq}#{i}"))
                            }
                            _ => None,
                        })
                })
                .collect();
            eprintln!("ORACLE-END dropped {rid:?}: {fate:?}");
        }
    }
    report.acks_by_class = found.acks_by_class.clone();
    report.uncommitted_acks = found.uncommitted_acks.clone();
    report.unjournaled_refusals = found.unjournaled_refusals.clone();
    report.mismatched_acks = found.mismatched_acks.clone();
    report.unverified_relays = found.unverified_relays;
    report.root_group_by_epoch_config = found.root_group_by_epoch;
    report.root_group_by_epoch_member_copy = found.root_group_by_epoch_member_copy;
    report.older_rows = *oracles.older_rows.lock().unwrap();
    report.root_group_by_epoch_unarchived = found.root_group_by_epoch_unarchived.len();
    report.class_claim_mismatch = found.class_claim.len();
    report.row_version_mismatch = found.row_version.len();
    report.row_versions_checked = oracles.row_versions.lock().unwrap().checked;
    report.row_versions_retags = oracles.row_versions.lock().unwrap().retags;
    report.unjournaled_landed = found.unjournaled_landed.len();
    report.acks_unsourced = oracles
        .acks_unsourced
        .load(std::sync::atomic::Ordering::Relaxed) as usize;
    report.acks_unmapped = oracles
        .acks_unmapped
        .load(std::sync::atomic::Ordering::Relaxed) as usize;
    report.journal_scan = oracles.journal_scan.lock().unwrap().clone();
    report.identity_copies = found.i2.len();
    report.identity_copies_ungated = found.i2_ungated.len();
    report.identity_foreign_gated = found.i2_foreign_gated.len();
    report.non_verbatim = found.i2c.len();
    report.i2c_abandon_rerun = found.i2c_abandon_rerun;
    report.acked_past_cut = found.cut.len();
    report.cut_rows_judged = found.cut_judged;
    report.cut_abandoned = found.cut_abandoned;
    report.sticky_granted = found.sticky_granted;
    report.sticky_ended_released = found.sticky_released;
    report.sticky_ended_abandoned = found.sticky_abandoned;
    let mut sticky_recalled_other = 0u64;
    let mut leave_acquires = 0u64;
    let (mut claim_halted, mut claim_drop_cancelled) = (0u64, 0u64);
    for s in report.stats.values() {
        for (t, v) in report.ll_core.iter_mut().zip([
            s.settles_withdrawn_first,
            s.inbox_resubmitted_ops,
            s.inbox_stale_reads_discarded,
            s.inbox_stale_relists,
            s.stale_parks_dropped,
            s.unacked_replay_settles_sent,
            s.foreign_settles_deferred,
            s.settle_withdraw_failed,
            s.bg_tombstones_dropped,
            s.inbox_multi_batch_withdrawals,
            s.inbox_withdrawn_ops,
            s.settle_withdraw_takeovers,
            s.settles_withdraw_nothing_in_flight,
        ]) {
            *t += v;
        }
        for (t, v) in report.hold_core.iter_mut().zip([
            s.epoch_hold_gives,
            s.epoch_hold_reoffers,
            s.epoch_hold_transfers_taken,
            s.epoch_hold_reoffers_taken,
            s.epoch_hold_answers_dropped,
            s.epoch_hold_offers_refused_closed
                + s.epoch_hold_offers_refused_not_member
                + s.epoch_hold_offers_refused_key
                + s.epoch_hold_offers_refused_stale
                + s.epoch_hold_offers_refused_held
                + s.epoch_hold_offers_refused_record
                + s.epoch_hold_offers_refused_unfit
                + s.epoch_hold_offers_refused_mode
                + s.epoch_hold_released_refused,
            s.epoch_hold_nudges,
            s.epoch_hold_nudges_ignored_stale
                + s.epoch_hold_nudges_ignored_busy
                + s.epoch_hold_nudges_ignored_state
                + s.epoch_hold_nudges_ignored_not_member
                + s.epoch_hold_nudges_ignored_key
                + s.epoch_hold_nudges_ignored_unfit,
            s.epoch_hold_give_persist_failed
                + s.epoch_hold_take_persist_failed
                + s.epoch_hold_end_persist_failed
                + s.epoch_hold_adopt_persist_failed,
            s.epoch_hold_record_unreadable + s.epoch_hold_rollback_failed,
            s.epoch_gives_declined_record
                + s.epoch_gives_declined_not_member
                + s.epoch_gives_declined_journal
                + s.epoch_gives_declined_journal_err
                + s.epoch_gives_declined_retired
                + s.epoch_gives_declined_exhausted,
            s.epoch_hold_reoffers_declined_state
                + s.epoch_hold_reoffers_declined_not_member
                + s.epoch_hold_reoffers_declined_retired
                + s.epoch_hold_reoffers_declined_behind
                + s.epoch_hold_reoffers_declined_journal
                + s.epoch_hold_reoffers_declined_journal_err,
        ]) {
            *t += v;
        }
        report.root_own_core[0] += s.place_root_own_granted;
        report.root_own_core[1] += s.root_own_answers;
        report.root_own_core[2] += s.root_own_holds;
        report.root_own_core[3] = report.root_own_core[3].max(s.root_own_commit_wait_ms_max);
        report.root_own_core[4] += s.self_sends;
        report.root_own_core[5] += s.place_skipped_root_own;
        report.root_own_core[6] += s.place_root_own_released;
        report.root_own_core[7] += s.self_send_overflow;
        report.root_own_core[8] += s.root_own_resumed;
        report.root_own_core[9] += s.holder_inbox_refusals_own_root;
        report.root_own_core[10] += s.root_own_released_for_cross_own;
        report.root_own_core[11] += s.root_own_released_for_cross_forwarded;
        report.root_own_core[12] += s.root_own_archive_waits_elsewhere;
        report.root_own_core[13] = report.root_own_core[13].max(s.root_own_honour_wait_ms_max);
        report.root_own_core[14] += s.root_own_released_unhonoured;
        report.root_own_core[15] += s.root_own_final_beside_backup;
        report.sticky_core[0] += s.deleg_sticky;
        report.sticky_core[1] += s.deleg_sticky_ended_released;
        report.sticky_core[2] += s.deleg_sticky_ended_abandoned;
        report.sticky_core[3] += s.deleg_sticky_ended_other;
        report.sticky_core[4] += s.deleg_sticky_ended_operator;
        report.sticky_core[5] += s.deleg_sticky_ended_recalled;
        report.sticky_core[6] += s.deleg_sticky_recalled_epoch;
        report.sticky_core[7] += s.deleg_sticky_releases;
        report.sticky_core[8] += s.deleg_sticky_releases_partial;
        report.sticky_core[9] += s.deleg_sticky_release_held;
        report.sticky_core[10] += s.deleg_sticky_releases_given_up;
        report.sticky_core[11] += s.deleg_abandons;
        report.sticky_core[12] += s.deleg_abandon_read_waits;
        report.sticky_core[13] += s.deleg_abandon_reads_recalled;
        report.sticky_core[14] += s.deleg_abandon_reads_expired;
        report.sticky_core[15] += s.deleg_abandon_superseded;
        report.unapplied_core[0] += s.shadows_unapplied;
        report.unapplied_core[1] += s.hints_unapplied;
        report.unapplied_core[2] += s.stale_base_uncovered;
        report.quarantine_core[0] += s.deleg_restart_quarantines;
        report.quarantine_core[1] += s.deleg_restart_q_parks;
        report.quarantine_core[2] += s.deleg_restart_q_held;
        report.quarantine_core[3] += s.deleg_restart_q_waited_out;
        report.quarantine_core[4] += s.deleg_read_grants_quarantined;
        report.quarantine_core[5] += s.deleg_restart_q_voided;
        report.release_wait_core[0] += s.release_unresolved;
        report.release_wait_core[1] += s.release_unresolved_kept_by_peer;
        report.release_wait_core[2] += s.release_unresolved_gave_up;
        report.release_wait_core[3] += s.release_unresolved_inconclusive;
        report.release_wait_core[4] += s.release_unresolved_held;
        report.release_wait_core[5] += s.release_unresolved_renewals;
        report.release_wait_core[6] += s.lease_probes_answered;
        report.release_wait_core[7] += s.release_record_waits;
        report.release_wait_core[8] += s.release_unresolved_settles_held;
        sticky_recalled_other += s.deleg_sticky_recalled_other;
        leave_acquires += s.leave_acquires;
        report.claim_core[0] += s.claim_released;
        report.claim_core[1] += s.claim_release_rowless;
        report.claim_core[2] += s.claim_end_waits;
        claim_halted += s.claim_own_rows_halted_non_stealable;
        report.claim_core[3] += s.claim_end_rows_outrun;
        report.claim_core[4] += s.deleg_inherited_released;
        report.claim_core[5] += s.deleg_released_refused + s.deleg_released_no_row;
        claim_drop_cancelled += s.claim_end_drop_cancelled;
        for (t, v) in report.handover_core.iter_mut().zip([
            s.deleg_handovers_requested,
            s.place_handover_granted,
            s.place_handover_expired,
            s.place_handover_tenure,
            s.place_handover_ineligible,
            s.place_handover_grant_dropped,
            s.deleg_handover_waits,
            s.deleg_handover_released,
            s.deleg_handover_ignored,
            s.deleg_handover_expired,
            s.deleg_handover_given_up,
        ]) {
            *t += v;
        }
    }
    // ADR-56 (`handover_tenure`, `one_off_no_handover`): judged from what the
    // run saw the root ask and grant, dated by the run's clock.
    let handover = judge_handover(
        &oracles.hand_events.lock().unwrap(),
        (cfg.core)(1, 1).handover_min_tenure_ms,
        &cfg.one_off_nodes,
        cfg.fast_inflight_ms,
    );
    report.handover_core[11] = handover.handovers;
    report.unmount_copies = *cluster.unmount_copies.lock().unwrap();
    report.unmount_ms = cluster.unmount_ms.lock().unwrap().clone();
    report.unmounts_with_rows = cluster
        .unmounts_with_rows
        .load(std::sync::atomic::Ordering::Relaxed);
    report.chunks_lost = cluster.env.world.chunks_lost();
    report.trimmed_rows_behind =
        (cluster.env.trimmed_rows_behind).load(std::sync::atomic::Ordering::Relaxed);
    report.handovers_over_held = oracles
        .handovers_over_held
        .load(std::sync::atomic::Ordering::Relaxed);
    report.handover_min_gap_ms = handover.min_gap_ms;
    report.sticky_driver = *cluster.sticky_driver.lock().unwrap();
    report.leave_driver = *cluster.leave_driver.lock().unwrap();
    report.leave_driver.acquires = leave_acquires;
    // The holder's release waits for its drain (plan 46 M1.3 step 5), judged
    // from the root's side: the root had appended the stream through the row
    // before the release row when the holder journaled it
    // (`Oracles::note_release_rows`), not from the core's own counter
    // (`deleg_sticky_release_undrained`, which only the knob's branch bumps).
    {
        let drain = oracles.release_drain.lock().unwrap();
        report.sticky_release_rows_judged = drain.rows;
        if !drain.violations.is_empty() {
            found.sticky.push(format!(
                "sticky_release_after_drain: {} release row(s) journaled before the root had \
                 appended the rows of the stream before them, e.g. {}",
                drain.violations.len(),
                drain.violations[0]
            ));
        }
    }
    // The root's recalls of a sticky stream (all but the operator's and a
    // continuation epoch's are the root taking a grant back).
    if sticky_recalled_other > 0 {
        found.sticky.push(format!(
            "sticky_ends_only_by_holder_or_operator: the root started {sticky_recalled_other} \
             recall(s) of a sticky stream for a cause other than the operator's undelegate or \
             a continuation epoch"
        ));
    }
    // Plan 46 M1.3 step 14: a retired node holds no live grant, at its
    // retirement (judged there) and at the end of the run.
    // (The generations the run ends with that name a retired node and have
    // not ended, as the roster-only singleton test counts them, whether or not
    // they hold a subtree: at the root the lease names, else at every node
    // that is up.)
    let retired_nodes: BTreeSet<u64> = cluster.retired.lock().unwrap().keys().copied().collect();
    if !retired_nodes.is_empty() {
        let lease_root = read_lease(&cluster.env.bucket)
            .await
            .map(|l| l.holder)
            .filter(|h| *h != 0 && cluster.ids().contains(h) && cluster.get(*h).alive());
        let witnesses: Vec<NodeId> = match lease_root {
            Some(r) => vec![r],
            None => cluster
                .ids()
                .into_iter()
                .filter(|n| cluster.get(*n).alive())
                .collect(),
        };
        for id in witnesses {
            for g in cluster.get(id).view().delegation.gens.iter() {
                if retired_nodes.contains(&g.1) && !g.6 {
                    cluster.leave_violations.lock().unwrap().push(format!(
                        "no_live_grant_off_roster: node {} was retired from the roster, and node \
                         {id} ends the run with its generation {} live (subtrees {:?})",
                        g.1, g.2, g.0
                    ));
                }
            }
        }
    }
    // A stream the log lists with no subtree left (its holder released them
    // all) is ended by the root that holds the lease, once it is usable: the
    // one that appended the release row may be gone, and the gate that
    // appended it ends nothing (`orphan_empty_stream`). Judged at the end of
    // the run, from the usable root's own table (which is the log's fold plus
    // its journal): a retired node's listed stream is one too. Quiescence
    // waits for these streams to end (a release parked on read grants ends
    // its stream within the read TTL), so a stream that never ends fails the
    // run as non-quiescent before this point, and this check fires only for
    // one that appears after quiescence was judged. A run that ends with no
    // usable root (a gate still open, the lease lost) judges nothing: the
    // open ends the stream.
    {
        let mut orphans = Vec::new();
        for id in cluster.ids() {
            let n = cluster.get(id);
            for st in usable_root_empty_streams(&n) {
                orphans.push(format!(
                    "orphan_empty_stream: node {id} ends the run as a usable root with the \
                     log listing node {}'s stream {} with no subtree left (retired: {})",
                    st.node,
                    constellation_meta::delegation::GenLabel::of(st.gen),
                    retired_nodes.contains(&st.node)
                ));
            }
        }
        report.claim_core[6] = orphans.len() as u64;
        cluster.leave_violations.lock().unwrap().extend(orphans);
    }
    found
        .sticky
        .extend(cluster.leave_violations.lock().unwrap().iter().cloned());
    // Plan 46 M1.3 step 12: a claim ends a non-stealable stream after its
    // release row, and after the stream's rows.
    if claim_halted > 0 {
        found.sticky.push(format!(
            "claim_is_release: a claim replayed {claim_halted} non-stealable stream(s)' own rows by \
             rid at the takeover gate: no release row follows rows the log lacks"
        ));
    }
    if claim_drop_cancelled > 0 {
        found.sticky.push(format!(
            "claim_is_release: {claim_drop_cancelled} claimed own stream(s) ended with a drop \
             pending (ADR-59 D1 cancels it and the rows it names stay stranded)"
        ));
    }
    report.sticky_ended_unexcused = found.sticky.len();
    report.acked_past_cut_refusals = found.cut_refusals;
    report.late_landings = found.i4.len();
    report.no_overtake = found.i4_no_overtake.clone();
    {
        let mut probe = oracles.r2.lock().unwrap().clone();
        if let Some(fire) = probe.fire {
            probe.landed = oracle.completed_at.get(&fire.rid).copied();
            let named = format!("rid {:?} ", fire.rid);
            probe.late = found.i4.iter().any(|m| m.contains(&named));
            probe.late_no_overtake = found.i4_no_overtake.iter().any(|m| m.contains(&named));
            let class = found.r2_classes.get(&fire.rid);
            probe.classified = class.is_some();
            probe.f_tail = class.is_some_and(|c| c.f_tail);
            probe.miss = found.r2_misses.get(&fire.rid).cloned();
            // (One line per seed whose probe fired, printed before the
            // verdict: a failing seed shows it too.)
            eprintln!(
                "SWEEP-R2 seed {seed}: rid {:?} dark {} ms executed {} fired {} eio {:?} later {:?} \
                 visible {:?} landed {:?} late {} classified {} f-tail {} miss {:?}",
                fire.rid,
                fire.ms,
                fire.executed,
                probe.fired_at_ms,
                probe.eio_at_ms,
                probe.later_op.map(|(_, at, done)| (at, done)),
                probe.visible_ms,
                probe.landed,
                probe.late,
                probe.classified,
                probe.f_tail,
                probe.miss.as_deref()
            );
        }
        report.r2 = probe;
    }
    report.settled_landings = found.i4.iter().filter(|m| m.starts_with("I4: rid")).count();
    report.landings_isolated_from_s3 = found.i4_isolated_from_s3;
    report.runs_behind_copy = found.i4_runs_behind_copy;
    report.landings_r2_dark_holder = found.i4_r2_dark_holder;
    report.landings_r2_f_tail = found.i4_r2_f_tail;
    report.r2_misses = found.r2_misses.clone();
    // R2X (review S4, code review SHOULD-2): the class is the fault's
    // alone. Every classified late landing must be the rid a fired
    // `DarkOnAnswer` took; one in a run where it did not fire, or of
    // another rid (an unforced R2, a misclassification), fails the run: a
    // ceiling of 0 (the unforced census: 0 in about 38k seeds).
    let fired = oracles.r2.lock().unwrap().fire.map(|f| f.rid);
    let stray: Vec<Rid> = found
        .r2_late
        .iter()
        .filter(|r| Some(**r) != fired)
        .copied()
        .collect();
    let r2_unarmed: Vec<String> = if stray.is_empty() {
        Vec::new()
    } else {
        vec![format!(
            "r2_dark_holder_unarmed: landing(s) of {stray:?} classified r2-dark-holder that no \
             DarkOnAnswer fired on (fired: {fired:?}): {:?}",
            found.r2_classes
        )]
    };
    let unsettled_violations = count_unsettled(
        &oracles,
        &mut report,
        &cluster.env.world,
        &bucket.archive,
        seed,
    );
    unsettled_end_checks(
        &oracles,
        &bucket.reach(),
        &report,
        unsettled_violations.len(),
        seed,
    )?;
    report.non_lone_rollbacks = found.i5.len();
    report.i5_operator = found.i5_operator.len();
    report.i5_after_end = found.i5_after_end.len();
    report.i5_drop_named = found.i5_drop_named.len();
    report.drop_decided_unapplied = super::oracle::drop_decided_unapplied(&oracle)
        .into_iter()
        .collect();
    {
        let ord = std::sync::atomic::Ordering::Relaxed;
        report.lease_ttl_claims = oracles.leases.ttl_claims.load(ord);
        report.lease_live_claims = oracles.leases.live_claims.load(ord);
        {
            let audit = oracles.echo_audit.lock().unwrap();
            report.echo_bounds_checked = audit.checked;
            report.echo_bounds_unmatched = audit.unmatched;
            report.echo_min_slack_ms = audit.min_slack_ms;
        }
        report.seals_of_a_live_holder = oracles.leases.seals_of_a_live_holder.load(ord);
        report.permitted_claims = oracles.leases.permitted_claims.load(ord);
    }
    report.oracle_examples = found.examples();
    let counters = format!(
        "oracle counters: acks by class {:?}, uncommitted {:?}, unjournaled refusals {:?}, \
         mismatched {:?}, unverified relays {}, identity copies {}, non-verbatim {}, \
         late landings {}, non-lone rollbacks {}, sticky core (grants, released, abandoned, other) {:?}",
        report.acks_by_class,
        report.uncommitted_acks,
        report.unjournaled_refusals,
        report.mismatched_acks,
        report.unverified_relays,
        report.identity_copies,
        report.non_verbatim,
        report.late_landings,
        report.non_lone_rollbacks,
        report.sticky_core
    );
    // Plan 46 M1.3 step 13 (C11): no read is served under a read delegation
    // of a stream after the operator's abandon ended it. A strict read of a
    // reader that served under `held` (epoch DELEG_READ_EPOCH_BASE + gen) at
    // `ms` after the answer of the abandon of `gen` at `t0` is a violation.
    let abandoned_at = cluster.abandoned_at.lock().unwrap().clone();
    let read_violations: Vec<String> = history
        .deleg_reads()
        .into_iter()
        .filter_map(|(node, gen, ms)| {
            let t0 = *abandoned_at.get(&gen)?;
            (ms > t0).then(|| {
                format!(
                    "no_read_under_an_abandoned_stream: a read on node {node} was served at t={ms} ms \
                     under a read delegation of abandoned generation {gen}, after the abandon ended \
                     it at t={t0} ms"
                )
            })
        })
        .collect();
    if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some() {
        eprintln!(
            "ORACLE-READS strict reads under a stream holder's read delegation: {:?}; abandoned at {abandoned_at:?}",
            history.deleg_reads()
        );
    }
    for (strict, what, list) in [
        (true, "no_read_under_an_abandoned_stream", &read_violations),
        // Plan 46 M1.3 step 4: strict on every configuration (it judges
        // nothing without a sticky grant). First: the strict table checks
        // (`no_grant_on_root_dir`, ADR-55) are the first to speak when a
        // grant is wrong, whatever else that breaks in the run.
        (
            true,
            "sticky_ends_only_by_holder_or_operator",
            &found.sticky,
        ),
        // ADR-56: strict on every configuration (they judge nothing without
        // a handover).
        (true, "handover_tenure", &handover.tenure),
        (true, "one_off_no_handover", &handover.one_off),
        (true, "handover_inflight", &handover.inflight),
        // ADR-87: strict on every configuration (they judge nothing without
        // a non-stealable stream or an epoch hold).
        (!cfg.peer_answer_oracles_report_only, "I1r", &ackfix.i1r),
        (!cfg.peer_answer_oracles_report_only, "acked_in_log", &ackfix.acked_in_log),
        (!cfg.peer_answer_oracles_report_only, "acked_never_replayed", &ackfix.acked_never_replayed),
        (true, "no_eio_ran_nowhere", &ackfix.no_eio_ran_nowhere),
        (true, "barrier_forwarded_in_log", &ackfix.barrier),
        (true, "abandon_ends_waits", &ackfix.abandon_waits),
        (!cfg.peer_answer_oracles_report_only, "positions_name_log_rows", &ackfix.positions),
        (cfg.strict_commit, "I1", &found.i1),
        // Plan 43 §4 (maintainer, 2026-11-14): an answer committed by its
        // epoch's group after the lease moved on reaches the archive, unless
        // the operator abandoned that group. Strict on every configuration.
        (
            true,
            "root_group_by_epoch_archived",
            &found.root_group_by_epoch_unarchived,
        ),
        (cfg.strict_commit, "class claim", &found.class_claim),
        (cfg.strict_commit, "row version", &found.row_version),
        // Plan 43 C1-4: a durable acknowledgement policy is a commit: its
        // rows are never queued twice (I2 (b), for rows standing for a
        // committed answer), complete verbatim (I2 (c)), and are rolled back
        // only if the node answered them as a lone one's (I5).
        (
            cfg.strict_identity || cfg.strict_durability,
            "I2",
            &found.i2,
        ),
        (
            cfg.strict_identity || cfg.strict_durability || cfg.strict_verbatim,
            "I2c",
            &found.i2c,
        ),
        // Plan 46 M1.2 step 3 (`cut.rs`): report mode on main.
        (
            cfg.cut_mode.is_strict(),
            "acked_at_or_below_cut",
            &found.cut,
        ),
        // Plan 46 M1.3 step 5: strict on every configuration. A refusal
        // journaled for an op that another sequencer ran (an inbox refusal
        // beside the sticky holder's row), whatever answer the client heard.
        (true, "refused_and_completed", &outcome_conflicts),
        // ADR-55 (M3): a delegation stream's indexes reach the log in order
        // and without a gap, on every configuration (`held::plan` keeps a
        // stream contiguous): the successor's cursor takes the highest index
        // it sees, so a gap is skipped for good.
        (true, "stream_log_contiguous", &stream_holes),
        // ADR-47, check 1: strict on every configuration (it judges nothing
        // without a refusal under a non-stealable grant).
        (true, "nonholder_refused_a_designee_ran", &found.fence),
        (cfg.strict_settle, "I4", &found.i4),
        (cfg.strict_settle, "I4", &found.unjournaled_landed),
        // ADR-88 O2 (strict on every configuration): a final refusal a
        // requester is sent has the decider's row before it leaves.
        (true, "O2", &found.o2),
        // ADR-88 O7 (strict on every configuration): a journal replay of a
        // row that executed is never fenced. (O6, a rid with both an executed
        // and a refusal row, is `refused_and_completed` above.)
        (true, "O7", &o7_violations),
        (true, "r2_dark_holder_unarmed", &r2_unarmed),
        // ADR-64 (RC-3): an unsettled EIO that rests on a stream whose release
        // waited on read recalls is a violation in every configuration: row
        // releases hold nothing back with the cut, and the rowless ones
        // (RC-1) are what the tripwire is for.
        (
            true,
            "s4_release_read_recall (an unsettled EIO while the owning stream's release waited on read recalls)",
            &report.s4_strict,
        ),
        (
            cfg.strict_unsettled,
            "I4 (unsettled EIO of a requester that was not isolated)",
            &unsettled_violations,
        ),
        (cfg.strict_lone || cfg.strict_durability, "I5", &found.i5),
        // Last: a seed that also fails another check reports that one, so
        // the failing seeds without the oracle are the ones it does not
        // head.
        (cfg.strict_lease_claims, "I6", &found.i6),
        // ADR-88 (stamps before the first forward), strict everywhere: no
        // bound forward may run, in true time, past its requester's promise
        // less the margin.
        (true, "echo_bound_true_time", &found.echo_bound),
    ] {
        if strict {
            if let Some(first) = list.first() {
                return Err(format!(
                    "{first}\n  ({} {what} violation(s){})\n  {counters}\n  faults: {:?}",
                    list.len(),
                    s4_note(list, &unsettled_violations),
                    report.faults
                ));
            }
        }
    }
    if let Some(e) = history_err {
        return Err(e);
    }
    // Plan 43 C2 (§5.3): a requester's shadow stands for a committed answer;
    // one installed for an answer its sequencer did not say is committed is
    // an answer outside the commit rule that the I1 oracle judged at the
    // sequencer (or a non-stealable one's: none in a `strict_commit` run).
    report.settle_frozen_asks = (report.stats.values()).map(|s| s.settle_frozen_asks).sum();
    for stats in report.stats.values() {
        for (c, n) in report.resume_counts.iter_mut().zip(resume_counts_of(stats)) {
            *c += n;
        }
    }
    // (Printed before the verdict, so a failing seed shows them too.)
    {
        let [.., stream, renewal, resume, held, drop_epoch, drop_sent] = report.resume_counts;
        eprintln!(
            "SWEEP-LEASE-GUARD seed {}: root reads (stream refused {stream}, renewal refused {renewal}, resume {resume}), held by the slot {held}; guard drops (older epoch {drop_epoch}, sent before the cached holder {drop_sent})",
            report.seed
        );
    }
    report.ungated_shadows = report.stats.values().map(|s| s.ungated_shadows).sum();
    // Plan 46 M0.4: a delegate row of a generation the log never granted
    // reached the shipper (a takeover that missed its strand).
    report.unjustified_ships = cluster
        .ids()
        .into_iter()
        .map(|id| {
            let h = cluster.get(id);
            h.shared
                .unjustified_ships_before
                .load(std::sync::atomic::Ordering::Relaxed)
                + h.meta.unjustified_ships()
        })
        .sum();
    // ADR-64: the store fence refused no execution under a cut subtree.
    if report.exec_in_cut > 0 {
        return Err(format!(
            "I2 deleg_exec_in_cut: {} execution(s) under subtrees a holder's cut stopped reached \
             the store fence (a path that resolves ownership read the raw table)\n  {counters}\n  \
             faults: {:?}",
            report.exec_in_cut, report.faults
        ));
    }
    if report.unjustified_ships > 0 {
        return Err(format!(
            "I2c unjustified_ships: {} journal row(s) of a generation the log never granted              reached the shipper\n  {counters}\n  faults: {:?}",
            report.unjustified_ships, report.faults
        ));
    }
    // ADR-55 (R-I4): the root's own path never executed a key of its own live
    // sticky stream (`root_executes_under_own_grant` is the fault).
    let root_path_own: u64 = report
        .stats
        .values()
        .map(|s| s.root_path_own_stream_executions)
        .sum();
    if root_path_own > 0 {
        return Err(format!(
            "I2 root_path_executes_own_stream: the root's own path executed {root_path_own} op(s) \
             on keys of its own live sticky stream\n  {counters}\n  faults: {:?}",
            report.faults
        ));
    }
    // ADR-55 (S8): the lease was never released over a release row of the
    // root's own stream that had not shipped.
    let unshipped_release: u64 = report
        .stats
        .values()
        .map(|s| s.root_own_release_unshipped_at_lease_release)
        .sum();
    if unshipped_release > 0 {
        return Err(format!(
            "I2 root_own_release_unshipped: the lease was released {unshipped_release} time(s) \
             over a release row of the root's own stream still in its journal\n  {counters}\n  \
             faults: {:?}",
            report.faults
        ));
    }
    // ADR-132: the root's own stream confirms nothing on its disk alone while a
    // backup is in play.
    if report.root_own_core[15] > 0 {
        return Err(format!(
            "I1 root_own_final_beside_backup: the root answered {} op(s) of its own stream on \
             its disk alone while a backup was in play\n  {counters}\n  faults: {:?}",
            report.root_own_core[15], report.faults
        ));
    }
    if cfg.strict_commit && report.ungated_shadows > 0 {
        return Err(format!(
            "I1 acked_implies_committed: {} shadow(s) installed for an answer not said to be \
             committed\n  {counters}\n  faults: {:?}",
            report.ungated_shadows, report.faults
        ));
    }
    check_primary_indexes(&cluster)?;
    // Last, so that every older oracle reports first.
    if converged_checkable {
        let (mut stored, mut aside) = (HashSet::new(), HashSet::new());
        // What the nodes that run list, or will run again: one of them is enough. (Not what lies
        // in a tail or a copy: nobody is told of that. Nor in a journal: at rest, a row there that
        // has not shipped is a fault of its own. And nobody can ask a node that is gone for good.)
        let (mut found, mut listed) = (HashSet::new(), HashSet::new());
        // The same, with the change itself and not its request alone; and the changes that a
        // drop took out of a copy of theirs.
        let (mut content, mut copies) = (HashSet::new(), HashSet::new());
        for id in cluster.ids() {
            let node = cluster.get(id);
            let meta = &node.meta;
            let read = |e| format!("node {id:?}: reading what it stores: {e}");
            stored.extend(meta.stored_rids_for_tests().map_err(read)?);
            let kept = meta.aside_rids_for_tests().map_err(read)?;
            aside.extend(kept.iter().copied());
            if !node.alive() {
                continue;
            }
            // (Also one that a root refused since: it stays in the list, marked so.)
            listed.extend(kept.iter().copied());
            content.extend(kept);
            copies.extend(meta.dropped_copies_for_tests());
            let missing = meta.named_missing_for_tests().map_err(read)?;
            let wrong = missing.iter().filter(|rid| {
                oracle.completed.contains_key(rid) || oracle.refused_at.contains_key(rid)
            });
            if let Some(rid) = wrong.min() {
                return Err(format!(
                    "named_though_in_log: node {id:?} lists {rid:?} as missing, and the log has \
                     its outcome\n  faults: {:?}",
                    report.faults
                ));
            }
            listed.extend(missing.iter().copied());
            found.extend(missing);
            content.extend(meta.pending_replays().map_err(read)?.iter().map(|q| q.rid));
            let refused = meta.replays_set_aside().map_err(read)?;
            content.extend(refused.iter().map(|(rid, _, _)| *rid));
        }
        found.extend(content.iter().copied());
        let open = super::oracle::drop_decided_unapplied(&oracle);
        let bare = |rid: &&Rid| copies.contains(rid) && !content.contains(rid);
        if let Some(rid) = open.iter().find(bare) {
            return Err(format!(
                "dropped_content_not_listed: a drop took {rid:?} out, the log has no outcome, and \
                 a node that runs had a copy: no node lists its content or will run it again\n  \
                 faults: {:?}",
                report.faults
            ));
        }
        let claim_drops = oracles.claim_drops.lock().unwrap().clone();
        super::oracle::claim_drops_verdict(&oracle, &claim_drops, Some(&listed))
            .map_err(|e| format!("{e}\n  faults: {:?}", report.faults))?;
        if let Some(rid) = open.iter().find(|rid| !found.contains(rid)) {
            return Err(format!(
                "dropped_and_not_listed: a drop took {rid:?} out, the log has no \
                 outcome, and no node that runs lists it or will run it again\n  faults: {:?}",
                report.faults
            ));
        }
        let refused_replays = cluster.env.refused_replays.lock().unwrap().clone();
        report.dropped = check::check_dropped_are_kept(
            &history.events(),
            &power_lost,
            &oracle,
            &stored,
            &aside,
            &refused_replays,
            &|name| {
                let dir = super::history::dir_of(name);
                dir.is_empty()
                    || cluster.ids().into_iter().any(|id| {
                        let found = cluster.get(id).meta.child_ino(ROOT_INO, dir);
                        found.ok().flatten().is_some()
                    })
            },
        )
        .map_err(|e| {
            format!(
                "{e}\n  faults: {:?}\n  log: {:#?}\n  stats: {:#?}",
                report.faults, oracle.describe, report.stats
            )
        })?;
        // Counted and printed, not asserted: a rename or exchange that was
        // answered and is then refused on replay takes no effect, and no
        // copy is made of it. Main loses the same requests; ADR-105 keeps
        // them as records, and its commit turns this into an assertion.
        if !report.dropped.refused_without_copy.is_empty() {
            eprintln!(
                "seed {}: answered change(s) refused on replay with no copy made: {:?}",
                cluster.env.seed, report.dropped.refused_without_copy
            );
        }
        for id in cluster.ids() {
            let node = cluster.get(id);
            let rows = (node.meta.hidden_tail_rows_for_tests())
                .map_err(|e| format!("node {id:?}: reading its hidden rows: {e}"))?;
            check::check_hidden_rows(id, node.alive(), &rows, &oracle.unfenced).map_err(|e| {
                format!(
                    "{e}\n  faults: {:?}\n  stats: {:#?}",
                    report.faults, report.stats
                )
            })?;
        }
    }
    Ok(report)
}

/// ADR-42 (the per-inode primary row): at the end of a seed every live
/// node's `primaries` keyspace is exactly its first `0x04` keys.
fn check_primary_indexes(cluster: &Cluster) -> Result<(), String> {
    for id in cluster.ids() {
        cluster
            .get(id)
            .meta
            .check_primary_index()
            .map_err(|e| format!("primary index of node {id}: {e}"))?;
    }
    Ok(())
}

/// Plan 30 §M11: create `cfg.dirs` under the root through node 1 (it
/// takes the lease), then delegate `cfg.delegations` from it; wait until
/// every delegate has installed its generation.
async fn setup_dirs(cluster: &Arc<Cluster>, cfg: &SimConfig, failures: &Arc<Mutex<Vec<String>>>) {
    let handle = cluster.get(1);
    for d in cfg.dirs.iter().chain(&cfg.link_dirs) {
        let rid = handle.next_rid();
        let op = MutateOp::Mkdir {
            parent: ROOT_INO,
            name: d.clone(),
            ino: handle.meta.allocate_ino(ROOT_INO).expect("ino"),
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        let mut ok = false;
        for _ in 0..20 {
            match handle.submit(rid, op.clone()).await {
                Ok(ClientReply::Outcome(MutateOutcome::Accepted { .. })) => {
                    ok = true;
                    break;
                }
                Ok(ClientReply::Outcome(MutateOutcome::Errno(Code::Exists))) => {
                    ok = true;
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
        if !ok {
            failures
                .lock()
                .unwrap()
                .push(format!("setup: could not create directory {d}"));
            return;
        }
    }
    // Every node applies the directories before anything is delegated
    // (a delegate resolves ownership on its own replica).
    for _ in 0..200 {
        let all = cluster.ids().into_iter().all(|id| {
            let n = cluster.get(id);
            cfg.dirs
                .iter()
                .chain(&cfg.link_dirs)
                .all(|d| n.meta.child_ino(ROOT_INO, d).ok().flatten().is_some())
        });
        if all {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for (dir, node, sticky) in cfg
        .delegations
        .iter()
        .map(|(d, n)| (d, n, false))
        .chain(cfg.sticky_delegations.iter().map(|(d, n)| (d, n, true)))
    {
        let Some(ino) = handle.meta.child_ino(ROOT_INO, dir).ok().flatten() else {
            failures
                .lock()
                .unwrap()
                .push(format!("setup: directory {dir} missing on node 1"));
            return;
        };
        let mut done = false;
        for _ in 0..30 {
            match handle
                .control(constellation_authority::Control::Delegate {
                    dir: ino,
                    node: *node,
                    sticky,
                })
                .await
            {
                Ok(Ok(_)) => {
                    done = true;
                    break;
                }
                Ok(Err(e)) if e.contains("already holds") => {
                    done = true;
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(250)).await,
            }
        }
        if !done {
            failures
                .lock()
                .unwrap()
                .push(format!("setup: could not delegate {dir} to node {node}"));
            return;
        }
        if cfg.serial_delegations {
            for _ in 0..400 {
                let v = cluster.get(*node).view();
                if v.delegation
                    .mine
                    .iter()
                    .any(|(dirs, _, until, stopped, ..)| {
                        dirs.contains(&ino) && !*stopped && *until > 0
                    })
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    // Plan 30 §M11 phase 2b: the designations, through the root's sync.
    if !cfg.designations.is_empty() {
        let mut entries = Vec::new();
        for (dir, node) in &cfg.designations {
            match handle.meta.child_ino(ROOT_INO, dir).ok().flatten() {
                Some(ino) => entries.push((ino, *node)),
                None => {
                    failures
                        .lock()
                        .unwrap()
                        .push(format!("setup: directory {dir} missing on node 1"));
                    return;
                }
            }
        }
        let mut done = false;
        for _ in 0..30 {
            if let Ok(Ok(_)) = handle
                .control(constellation_authority::Control::SyncDesignations {
                    entries: entries.clone(),
                    damaged: Vec::new(),
                })
                .await
            {
                done = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        if !done {
            failures
                .lock()
                .unwrap()
                .push("setup: could not sync the designations".into());
            return;
        }
    }
    // Installed and renewed on every delegate.
    for _ in 0..400 {
        let all = cfg
            .delegations
            .iter()
            .chain(cfg.designations.iter())
            .chain(cfg.sticky_delegations.iter())
            .all(|(_, node)| {
                let v = cluster.get(*node).view();
                v.delegation
                    .mine
                    .iter()
                    .any(|(_, _, until, stopped, ..)| !*stopped && *until > 0)
            });
        if all {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // A root change inside the setup's window (a backup that sealed a live
    // holder, a crashed holder's takeover: the faults of the random-fault
    // configurations reach it, and which seeds do depends on how fast the
    // host runs the store's real writes against the simulated clock) ends
    // the delegations the setup made, and the workload goes on under the new
    // root; the setup's expectation holds only while the first root does.
    let failed_over = (1..=cfg.nodes as NodeId).any(|n| {
        cluster
            .get(n)
            .view()
            .held_epoch
            .is_some_and(|epoch| epoch > 1)
    });
    if failed_over {
        return;
    }
    failures
        .lock()
        .unwrap()
        .push("setup: delegations were not installed on the delegates".into());
}

/// Plan 30 §M14: lock file `i`'s name.
fn lock_file_name(cfg: &SimConfig, i: usize) -> String {
    match &cfg.lock_dir {
        Some(d) => format!("{d}/lk{i}"),
        None => format!("lk{i}"),
    }
}

/// Plan 30 §M14: create the lock files through node 1 (recorded in the
/// history like any client op), then wait until every node has them.
async fn setup_lock_files(
    cluster: &Arc<Cluster>,
    cfg: &SimConfig,
    history: &Arc<History>,
    abandoned: &Arc<Mutex<HashSet<Rid>>>,
    failures: &Arc<Mutex<Vec<String>>>,
) {
    let handle = cluster.get(1);
    let mut names: Vec<String> = (0..cfg.lock_files)
        .map(|i| lock_file_name(cfg, i))
        .collect();
    let data_dir = cfg.lock_data_dir.as_ref().filter(|_| cfg.lock_writes);
    if let Some(d) = data_dir {
        names.extend((0..cfg.lock_files).map(|i| {
            if d.is_empty() {
                format!("dk{i}")
            } else {
                format!("{d}/dk{i}")
            }
        }));
    }
    for (i, name) in names.iter().enumerate() {
        let thread = (1 << 21) + i as u64;
        let rid = handle.next_rid();
        let op = NsOp::Create(name.clone());
        let mop = mutate_op(&handle.meta, &op).expect("a create");
        history.invoke(thread, rid, op);
        let mut ok = false;
        for _ in 0..20 {
            match handle.submit(rid, mop.clone()).await {
                Ok(ClientReply::Outcome(o)) => {
                    if let Ok(ret) = ns_ret(&o) {
                        history.ret(thread, rid, ret);
                        ok = true;
                    }
                    break;
                }
                _ => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
        if !ok {
            abandoned.lock().unwrap().insert(rid);
            failures
                .lock()
                .unwrap()
                .push(format!("setup: could not create lock file {name}"));
            return;
        }
    }
    for _ in 0..200 {
        let inos: Option<Vec<u64>> = names
            .iter()
            .map(|name| {
                let (parent, leaf) = split_name(&handle.meta, name);
                handle.meta.child_ino(parent, &leaf).ok().flatten()
            })
            .collect();
        let everywhere = cluster.ids().into_iter().all(|id| {
            let n = cluster.get(id);
            names.iter().all(|name| {
                let (parent, leaf) = split_name(&n.meta, name);
                n.meta.child_ino(parent, &leaf).ok().flatten().is_some()
            })
        });
        if let (Some(inos), true) = (inos, everywhere) {
            let n = cfg.lock_files;
            let mut files: Vec<(String, u64)> = names.iter().cloned().zip(inos).collect();
            let data: Vec<u64> = files.split_off(n).into_iter().map(|(_, i)| i).collect();
            cluster.locks.set_files(files);
            cluster.locks.set_data(data);
            cluster.locks.set_by_ino(cfg.lock_unlink_ratio > 0.0);
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    failures
        .lock()
        .unwrap()
        .push("setup: the lock files never reached every node".into());
}

/// Plan 30 §M11: write `pairs` data names in `home`, each followed by a
/// marker in `other` registered for the watchers between the two writes.
#[allow(clippy::too_many_arguments)]
async fn marker_writer(
    cluster: Arc<Cluster>,
    history: Arc<History>,
    node: NodeId,
    thread: u64,
    home: String,
    other: String,
    pairs: u64,
    markers: Arc<Mutex<Vec<(String, String)>>>,
    abandoned: Arc<Mutex<HashSet<Rid>>>,
) {
    for k in 0..pairs {
        let data = format!("{home}/m{node}-{k}-data");
        let marker = format!("{other}/m{node}-{k}-marker");
        for name in [data.clone(), marker.clone()] {
            let handle = cluster.get(node);
            if !handle.alive() {
                return;
            }
            let rid = handle.next_rid();
            let op = NsOp::Create(name.clone());
            let mop = mutate_op(&handle.meta, &op).expect("a create");
            history.invoke(thread, rid, op);
            let mut acked = false;
            for _ in 0..MAX_RESUBMITS {
                let handle = cluster.get(node);
                if !handle.alive() {
                    break;
                }
                match handle.submit(rid, mop.clone()).await {
                    Ok(ClientReply::Outcome(outcome)) => {
                        if let Ok(ret) = ns_ret(&outcome) {
                            history.ret(thread, rid, ret);
                            acked = ret == NsRet::Ok;
                        }
                        break;
                    }
                    _ => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
            if !acked {
                abandoned.lock().unwrap().insert(rid);
                return;
            }
            if name == data {
                markers.lock().unwrap().push((marker.clone(), data.clone()));
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Plan 30 §M11: on `node`, every registered marker that is visible must
/// have its data visible in the same snapshot.
async fn marker_watcher(
    cluster: Arc<Cluster>,
    node: NodeId,
    markers: Arc<Mutex<Vec<(String, String)>>>,
    stats: Arc<Mutex<(u64, u64)>>,
    failures: Arc<Mutex<Vec<String>>>,
) {
    for _ in 0..600 {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let handle = cluster.get(node);
        if !handle.alive() {
            continue;
        }
        let pairs = markers.lock().unwrap().clone();
        for (marker, data) in pairs {
            let (mp, ml) = split_name(&handle.meta, &marker);
            let (dp, dl) = split_name(&handle.meta, &data);
            let marker_seen = handle.meta.child_ino(mp, &ml).ok().flatten().is_some();
            let data_seen = handle.meta.child_ino(dp, &dl).ok().flatten().is_some();
            // A read of the data waits while a stranded op queued for
            // replay touches it, as a FUSE read does (`session_wait`): a
            // stream-ahead transaction of a deposed holder is rolled back
            // here until its successor re-ships it from the backup tail,
            // and a reader never observes that gap (long-delegated-late-
            // answers seed 3498: the delegate executed the marker on the
            // streamed data; the takeover's marker segment stranded the
            // data, and the successor, paused, re-shipped it 4.5 s later;
            // main fails the seed the same way).
            let data_waits = !data_seen && {
                let key = [constellation_meta::ReadKey::Dentry(dp, dl.clone())];
                handle.meta.replay_touches(&key)
                    || handle.meta.read_admission(&key) == constellation_meta::Admission::Held
            };
            let mut s = stats.lock().unwrap();
            s.0 += 1;
            if marker_seen && !data_seen && !data_waits {
                s.1 += 1;
                failures.lock().unwrap().push(format!(
                    "node {node} saw marker {marker} without its data {data}"
                ));
            }
        }
    }
}

/// Plan 30 §M11: a client's home directory (see the workload loop).
fn home_dir(dirs: &[String], node: NodeId, client: u64) -> String {
    if dirs.is_empty() {
        return String::new();
    }
    let base = if node == 1 {
        None
    } else {
        Some(((node - 2) as usize) % dirs.len())
    };
    match (base, client) {
        (None, 0) => String::new(),
        (None, k) => dirs[((k - 1) as usize) % dirs.len()].clone(),
        (Some(b), 0) => dirs[b].clone(),
        (Some(b), k) => dirs[(b + k as usize) % dirs.len()].clone(),
    }
}

thread_local! {
    /// How many simulated milliseconds this thread's last `run_seed` took,
    /// whichever way it ended ([`last_run_sim_ms`]).
    static LAST_RUN_SIM_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// This thread's run start, for [`SimTime`].
    static SIM_START: std::cell::Cell<Option<tokio::time::Instant>> =
        const { std::cell::Cell::new(None) };
}

/// Log timestamps in simulated milliseconds since the run started.
struct SimTime;

impl tracing_subscriber::fmt::time::FormatTime for SimTime {
    fn format_time(&self, w: &mut tracing_subscriber::fmt::format::Writer<'_>) -> std::fmt::Result {
        match SIM_START.with(|t| t.get()) {
            Some(start) if tokio::runtime::Handle::try_current().is_ok() => {
                write!(w, "t={}", start.elapsed().as_millis())
            }
            _ => write!(w, "t=?"),
        }
    }
}

/// The acknowledged rids a run that ends with a claim waiting for a group's
/// tail finds in no log, journal, backup tail or member copy (plan 43 C1-3,
/// `acked_held_somewhere`): not an `Abandoned` answer (no row anywhere, by
/// the settle), not one the run's oracle saw complete, not one a node holds,
/// and not a lone root's singleton answer a takeover rolled back
/// (`lone_rolled_back`). Nor an `EROFS`: the op was refused before it ran, so
/// nothing of it exists to be held ([`refused_but_ran`] judges those).
fn acked_nowhere(
    returned: Vec<(Rid, NsRet)>,
    completed: impl Fn(Rid) -> bool,
    held: impl Fn(Rid) -> bool,
    lone_rolled_back: impl Fn(Rid) -> bool,
) -> Vec<Rid> {
    returned
        .into_iter()
        .filter(|(_, ret)| !matches!(ret, NsRet::Abandoned | NsRet::Erofs))
        .map(|(rid, _)| rid)
        .filter(|rid| !completed(*rid))
        .filter(|rid| !held(*rid))
        .filter(|rid| !lone_rolled_back(*rid))
        .collect()
}

/// The rids answered `EROFS` (refused, never executed) that completed all the
/// same, or that a node holds a row of.
fn refused_but_ran(
    returned: Vec<(Rid, NsRet)>,
    completed: impl Fn(Rid) -> bool,
    held: impl Fn(Rid) -> bool,
) -> Vec<Rid> {
    returned
        .into_iter()
        .filter(|(_, ret)| *ret == NsRet::Erofs)
        .map(|(rid, _)| rid)
        .filter(|rid| completed(*rid) || held(*rid))
        .collect()
}

#[cfg(test)]
mod acked_nowhere_tests {
    use super::*;

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 1,
            incarnation: 1,
            seq,
        }
    }

    /// The negative control of the `waiting_for_group` check: a singleton
    /// answer a takeover rolled back is excused, an acked rid that nothing
    /// excuses (a group-judged answer, an archive-judged one: not
    /// `lone_answered`, or `lone_answered` but never rolled back) still
    /// fails, and so does one a node merely lacks.
    #[test]
    fn only_a_rolled_back_singleton_answer_is_excused() {
        let returned = vec![
            (rid(1), NsRet::Eexist),
            (rid(2), NsRet::Ok),
            (rid(3), NsRet::Ok),
            (rid(4), NsRet::Abandoned),
            (rid(5), NsRet::Ok),
            (rid(6), NsRet::Ok),
        ];
        let lone: HashSet<Rid> = [rid(1), rid(3)].into_iter().collect();
        let rolled_back: HashSet<Rid> = [rid(1), rid(2)].into_iter().collect();
        let held: HashSet<Rid> = [rid(5)].into_iter().collect();
        let completed: HashSet<Rid> = [rid(6)].into_iter().collect();
        let nowhere = acked_nowhere(
            returned,
            |r| completed.contains(&r),
            |r| held.contains(&r),
            |r| lone.contains(&r) && rolled_back.contains(&r),
        );
        // 1: lone and rolled back (excused); 2: rolled back but judged by a
        // group (fails); 3: lone but never rolled back (fails); 4: settled
        // abandoned; 5: held; 6: completed.
        assert_eq!(nowhere, vec![rid(2), rid(3)]);
    }

    /// A refused op needs no row; one that has a row, or completed, fails.
    #[test]
    fn an_erofs_answer_needs_no_row_and_must_have_none() {
        let returned = || {
            vec![
                (rid(1), NsRet::Erofs),
                (rid(2), NsRet::Erofs),
                (rid(3), NsRet::Erofs),
                (rid(4), NsRet::Ok),
            ]
        };
        let nowhere = acked_nowhere(returned(), |_| false, |_| false, |_| false);
        assert_eq!(nowhere, vec![rid(4)]);
        let ran = refused_but_ran(returned(), |r| r == rid(2) || r == rid(4), |r| r == rid(3));
        assert_eq!(ran, vec![rid(2), rid(3)]);
    }
}

#[cfg(test)]
mod exec_identity_tests {
    use super::*;

    fn rid(node: u64, seq: u64) -> Rid {
        Rid {
            node,
            incarnation: 1,
            seq,
        }
    }

    fn create(name: &str) -> LogRecord {
        LogRecord::Create {
            parent: 1,
            name: name.into(),
            ino: 7,
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 0,
        }
    }

    fn seg(
        node: u64,
        epoch: u64,
        records: Vec<LogRecord>,
        rows: Vec<u64>,
        origins: Vec<(u64, u64)>,
    ) -> constellation_authority::segment::Segment {
        constellation_authority::segment::Segment {
            node,
            epoch,
            through: rows.last().copied().unwrap_or(0),
            records,
            rows,
            origins,
        }
    }

    fn oracle(
        segs: Vec<constellation_authority::segment::Segment>,
        completed: &[(Rid, (u64, usize))],
        refused: &[(Rid, (u64, usize))],
    ) -> check::Oracle {
        check::Oracle {
            head: segs.len() as u64,
            final_dump: Vec::new(),
            at: BTreeMap::new(),
            completed: HashMap::new(),
            completed_at: completed.iter().cloned().collect(),
            refused_at: refused
                .iter()
                .map(|(r, p)| (*r, (*p, NsRet::Eexist)))
                .collect(),
            segments: segs.len(),
            fenced: 0,
            unfenced: segs
                .into_iter()
                .enumerate()
                .map(|(i, s)| (i as u64 + 1, Arc::new(s)))
                .collect(),
            describe: Vec::new(),
        }
    }

    /// A takeover's segment: a rid-less re-shipped tail (`TailOf (1, 5)`,
    /// `create f`), the successor's own `create g` + `Completed(B)`, a
    /// re-shipped completed transaction (`TailOf (1, 3)`, `create h`,
    /// `Completed(A)`), one with the other layout (`TailOf (1, 9)`,
    /// `Completed(C)`, `create i`), a re-shipped refusal (`TailOf (1, 7)`,
    /// `Refused(R)`), and the successor's own refusal right behind a rid-less
    /// tail (`TailOf (1, 11)`, `create k`, `Refused(S)`). Each rid has the
    /// identity of its own transaction: B and S do not borrow a rid-less
    /// tail's `TailOf`.
    #[test]
    fn identity_is_the_transactions_own_tail_only() {
        let (a, b, c, r, sr) = (rid(3, 1), rid(4, 1), rid(6, 1), rid(2, 1), rid(5, 1));
        let records = vec![
            LogRecord::TailOf {
                epoch: 1,
                jseq: 5,
                last: 5,
            },
            create("f"),
            create("g"),
            LogRecord::Completed { rid: b },
            LogRecord::TailOf {
                epoch: 1,
                jseq: 3,
                last: 3,
            },
            create("h"),
            LogRecord::Completed { rid: a },
            LogRecord::TailOf {
                epoch: 1,
                jseq: 9,
                last: 9,
            },
            LogRecord::Completed { rid: c },
            create("i"),
            LogRecord::TailOf {
                epoch: 1,
                jseq: 7,
                last: 7,
            },
            LogRecord::Refused {
                rid: r,
                code: Code::Exists,
            },
            LogRecord::TailOf {
                epoch: 1,
                jseq: 11,
                last: 11,
            },
            create("k"),
            LogRecord::Refused {
                rid: sr,
                code: Code::Exists,
            },
        ];
        let rows = (20..35).collect();
        let o = oracle(
            vec![seg(9, 2, records, rows, Vec::new())],
            &[(b, (1, 3)), (a, (1, 6)), (c, (1, 8))],
            &[(r, (1, 11)), (sr, (1, 14))],
        );
        let id = exec_identity(&o);
        assert_eq!(id.get(&b), Some(&(2, 23)), "{id:?}");
        assert_eq!(id.get(&a), Some(&(1, 3)), "{id:?}");
        assert_eq!(id.get(&c), Some(&(1, 9)), "{id:?}");
        assert_eq!(id.get(&r), Some(&(1, 7)), "{id:?}");
        assert_eq!(id.get(&sr), Some(&(2, 34)), "{id:?}");
    }

    /// Identities assume one shipping node per epoch and no delegation:
    /// otherwise none (the witness order), as when a rid has no row.
    #[test]
    fn no_identities_when_the_assumptions_fail() {
        let a = rid(3, 1);
        let one = |node: u64, epoch: u64, origins: Vec<(u64, u64)>| {
            seg(
                node,
                epoch,
                vec![create("f"), LogRecord::Completed { rid: a }],
                vec![1, 2],
                origins,
            )
        };
        let ok = oracle(vec![one(9, 2, vec![(0, 0), (0, 0)])], &[(a, (1, 1))], &[]);
        assert_eq!(exec_identity(&ok).get(&a), Some(&(2, 2)));
        // Two nodes ship under one epoch.
        let two = oracle(
            vec![one(9, 2, Vec::new()), one(8, 2, Vec::new())],
            &[(a, (1, 1))],
            &[],
        );
        assert!(exec_identity(&two).is_empty());
        // A delegation's origin.
        let del = oracle(vec![one(9, 2, vec![(0, 0), (4, 1)])], &[(a, (1, 1))], &[]);
        assert!(exec_identity(&del).is_empty());
        // A completion without a row.
        let norow = oracle(
            vec![seg(
                9,
                2,
                vec![create("f"), LogRecord::Completed { rid: a }],
                vec![1],
                Vec::new(),
            )],
            &[(a, (1, 1))],
            &[],
        );
        assert!(exec_identity(&norow).is_empty());
    }
}

/// What the run's handover record says (ADR-56).
#[derive(Debug, Default)]
pub struct HandoverFindings {
    /// Grants made after a holder's release row.
    pub handovers: u64,
    /// The shortest gap between a grant of a directory and the handover grant
    /// that followed it (ms; `0`: none).
    pub min_gap_ms: u64,
    /// `handover_tenure`: a handover grant inside the minimum tenure of the
    /// grant before it.
    pub tenure: Vec<String>,
    /// `one_off_no_handover`: a handover requested for a one-off writer.
    pub one_off: Vec<String>,
    /// `handover_inflight` (H-I5): a holder released a subtree for a handover
    /// while an op of its own in it was still in flight (inside
    /// `fast_inflight_ms` of the op).
    pub inflight: Vec<String>,
}

/// Judge the root's handover record, in order.
///
/// `handover_inflight` (H-I5) is measured on the node's own wait clock, the
/// clock the core times an op's flight on (`Config::emulated_inflight_ms`),
/// for both instants; the run's milliseconds differ from it by the node's
/// clock rate, which made an exact release look one ms short. The bound is
/// otherwise exact. A boot starts that clock again, so a reading of another boot
/// says nothing about the time since; the op ended with the boot it ran on.
///
/// `handover_tenure` (H-I3): the grants of one directory; a grant that follows
/// its holder's release row (`handover`) comes at least the minimum tenure
/// after the previous grant of that directory, whoever made it. The clocks of
/// the nodes run within `rate_budget_ppm` of the run's (twice that between
/// two grants), so the bound is the tenure less that error; the request the
/// grant answers was itself a round trip later.
pub fn judge_handover(
    events: &[super::oracle::HandRecord],
    tenure_ms: u64,
    one_off: &[NodeId],
    inflight_ms: u64,
) -> HandoverFindings {
    use constellation_authority::HandEvent;
    let mut f = HandoverFindings::default();
    let bound = tenure_ms.saturating_sub(tenure_ms / 250);
    let mut last: BTreeMap<u64, u64> = BTreeMap::new();
    let mut own_op: BTreeMap<(NodeId, u64), (u64, i64)> = BTreeMap::new();
    let mut min_gap: Option<u64> = None;
    for (ms, (boot, wait), node, e) in events {
        match *e {
            HandEvent::OwnOp { dir } => {
                own_op.insert((*node, dir), (*boot, *wait));
            }
            HandEvent::HandoverReleased { dir } => {
                if let Some((_, at)) = own_op.get(&(*node, dir)).filter(|(b, _)| b == boot) {
                    let flown = *wait - *at;
                    if flown < inflight_ms as i64 {
                        f.inflight.push(format!(
                            "handover_inflight: node {node} released directory {dir} for a \
                             handover at t={ms} ms, {flown} ms after an op of its own in it \
                             (in flight for {inflight_ms} ms, on the node's wait clock)"
                        ));
                    }
                }
            }
            HandEvent::Requested { dir, to } => {
                if one_off.contains(&to) {
                    f.one_off.push(format!(
                        "one_off_no_handover: node {node} asked the holder of directory {dir} \
                         to hand it to node {to}, a one-off writer, at t={ms} ms"
                    ));
                }
            }
            HandEvent::Granted { dir, to, handover } => {
                if handover {
                    f.handovers += 1;
                    if let Some(prev) = last.get(&dir) {
                        let gap = ms.saturating_sub(*prev);
                        min_gap = Some(min_gap.map_or(gap, |m: u64| m.min(gap)));
                        if gap < bound {
                            f.tenure.push(format!(
                                "handover_tenure: directory {dir} was handed to node {to} at \
                                 t={ms} ms, {gap} ms after it was last granted (the minimum \
                                 tenure is {tenure_ms} ms)"
                            ));
                        }
                    }
                }
                last.insert(dir, *ms);
            }
        }
    }
    f.min_gap_ms = min_gap.unwrap_or(0);
    f
}

#[cfg(test)]
mod handover_inflight_tests {
    use super::judge_handover;
    use constellation_authority::HandEvent::{HandoverReleased, OwnOp};

    /// An op at 5 s of boot 1; the release, by the node's wait clock, 300 ms
    /// later on the same boot, or 300 ms into the next one.
    #[test]
    fn an_op_is_in_flight_on_its_own_boot_only() {
        for (release, found) in [((1, 5_300), 1), ((2, 300), 0), ((2, 5_300), 0)] {
            let events = [
                (5_000, (1, 5_000), 2, OwnOp { dir: 7 }),
                (5_300, release, 2, HandoverReleased { dir: 7 }),
            ];
            let f = judge_handover(&events, 1_000, &[], 800);
            assert_eq!(f.inflight.len(), found, "released at {release:?}");
        }
    }
}

#[cfg(test)]
mod s4_count_tests {
    use super::super::oracle::{ArchiveIndex, Oracles};
    use super::*;

    fn rid(seq: u64) -> Rid {
        Rid {
            node: 3,
            incarnation: 1,
            seq,
        }
    }

    /// Review MUST-1: the S4 tag is counted over the excused unsettled EIOs
    /// (`designation_held`, the sticky streams' own) apart from the
    /// classified ones, and not in either when absent.
    #[test]
    fn the_s4_tag_is_counted_over_the_excused_ones_apart() {
        let oracles = Oracles::new(Bucket::new(1, (0, 0)));
        for seq in 1..=4 {
            oracles.note_unsettled(
                3,
                rid(seq),
                0,
                1_000,
                None,
                false,
                false,
                false,
                false,
                false,
            );
        }
        {
            let mut all = oracles.unsettled.lock().unwrap();
            // 1: classified and tagged; 2: classified, untagged; 3: excused
            // and tagged; 4: excused, untagged.
            all[0].release_read_recall = true;
            all[2].designation_held = true;
            all[2].release_read_recall = true;
            all[3].designation_held = true;
        }
        let mut report = Report::default();
        count_unsettled(
            &oracles,
            &mut report,
            &ChunkWorld::default(),
            &ArchiveIndex::default(),
            0,
        );
        assert_eq!(report.unsettled_s4, 1);
        assert_eq!(report.unsettled_s4_excused, 1);
        assert_eq!(report.unsettled_nonstealable_holder, 2);
    }

    /// Review SHOULD-1: only the unsettled-I4 list says how many of its
    /// entries were tagged; another list says nothing of S4.
    #[test]
    fn only_the_unsettled_list_carries_the_s4_count() {
        let unsettled = vec![format!("a [{S4_MARK}]"), "b".to_string()];
        let other = vec!["x".to_string()];
        assert_eq!(
            s4_note(&unsettled, &unsettled),
            format!(", 1 of them {S4_MARK}")
        );
        assert_eq!(s4_note(&other, &unsettled), "");
    }
}

/// The counters of `Report::resume_counts`, in order.
fn resume_counts_of(s: &Stats) -> [u64; 11] {
    [
        s.deleg_stream_resumes_sent,
        s.deleg_stream_resumes,
        s.deleg_stream_resumes_stale,
        s.deleg_stream_resumes_received,
        s.deleg_inherited,
        s.deleg_root_reads_stream_refused,
        s.deleg_root_reads_renewal_refused,
        s.deleg_root_reads_resume,
        s.deleg_root_reads_held_by_slot,
        s.lease_guard_drops_epoch,
        s.lease_guard_drops_sent,
    ]
}
