//! One simulated node: the real `Core` driven over a real `Meta`, real
//! `LogStore`/`LeaseStore`/`CommitChain` on the simulated bucket, and the
//! simulated bus — the shape `node_runtime` takes in phase 2, minus FUSE
//! and everything the plan keeps out of scope.
//!
//! The driver obeys the one rule the core imposes: it never waits on an
//! action's completion while handling an event. S3 requests, sends,
//! timers and publishes are spawned; replica calls happen inside
//! `Core::handle`; results come back through the node's event queue.

use super::bus::Bus;
use super::chunks::ChunkWorld;
use super::clock::{Clock, NodeClockState};
use super::store::Bucket;
use constellation_authority::action::ControlOk;
use constellation_authority::{
    Action, AnswerSource, Carrier, CasFailure, ClientReply, Config, Control, Core, EpochClaimView,
    Event, NodeId, OpId, PeerLink, PeerMsg, Policy, Replica, S3Failure, S3Op, S3Result,
    SegmentRunFailure, Seq, Stats, UploadResult,
};
use constellation_meta::locks::LockTag;
use constellation_meta::store::EpochEnd;
use constellation_meta::{Meta, MutateOp, MutateOutcome, PublishBasis, Rid, TouchSet};
use constellation_store_s3::commits::{CommitChain, CommitPayload};
use constellation_store_s3::heartbeat::HeartbeatStore;
use constellation_store_s3::inbox::InboxStore;
use constellation_store_s3::{LogStore, StoreError};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::SeedableRng;
use replicix_objcas::{LeaseMode, LeaseStore};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

/// The period of the sim driver's directory ticker (the daemon's `probe_all`
/// and, with `roster_refresh_ms` 0, its registry poll), in ms.
pub const PEERS_TICK_MS: i64 = 500;

/// The most S3 requests a core may have in flight before the run fails
/// as a request loop (see `Driver::run`).
const S3_IN_FLIGHT_BOUND: usize = 10_000;

/// The most events one node's driver may handle at one simulated instant
/// before the run fails as an event storm (see `Driver::run`).
const EVENTS_PER_INSTANT_BOUND: u64 = 20_000;

/// The event each node's driver is handling right now, for the stall
/// watchdog (`AUTHORITY_SIM_WATCHDOG=1`): a `Core::handle` that never
/// returns blocks the whole current-thread runtime, so only another OS
/// thread can say where it stopped.
pub static IN_FLIGHT: Mutex<Option<(NodeId, String, std::time::Instant)>> = Mutex::new(None);
/// Event counts by kind and the last simulated time seen, for the same
/// watchdog: a loop that keeps simulated time from advancing shows up as
/// a rising count at a frozen clock.
pub static EVENT_HISTOGRAM: Mutex<Option<(u64, BTreeMap<String, u64>)>> = Mutex::new(None);
/// What the run and each client thread are waiting on, for the watchdog.
pub static WAITING: Mutex<Option<BTreeMap<String, String>>> = Mutex::new(None);

/// `AUTHORITY_SIM_WATCHDOG=1`: per `(node, timer kind)`, the last fire's
/// simulated clock, the count, and the smallest interval between fires
/// (a timer re-armed at no delay shows as 0 here).
pub type TimerGaps = BTreeMap<String, (i64, u64, i64)>;
pub static TIMER_GAPS: Mutex<Option<TimerGaps>> = Mutex::new(None);

pub fn note_waiting(who: &str, what: String) {
    if std::env::var_os("AUTHORITY_SIM_WATCHDOG").is_some() {
        WAITING
            .lock()
            .unwrap()
            .get_or_insert_with(BTreeMap::new)
            .insert(who.to_string(), what);
    }
}

/// A commit the sim recorded when a node published: what the checker
/// compares against the log replayed to `applied`.
#[derive(Debug, Clone)]
pub struct CommitRecord {
    pub node: NodeId,
    pub seq: u64,
    pub applied: Seq,
    pub dump: Vec<(Vec<u8>, Vec<u8>)>,
    /// What it says of the log beside the namespace (ADR-97).
    pub facts: super::facts::Facts,
}

/// What the tests can observe of a node's core, refreshed after every
/// event.
#[derive(Debug, Clone, Default)]
pub struct CoreView {
    pub stats: Stats,
    pub held_epoch: Option<u64>,
    pub lost: bool,
    pub gate_pending: bool,
    pub job: Option<constellation_authority::core::JobKind>,
    pub job_phase: Option<String>,
    pub clients_in_flight: usize,
    pub by_req_len: usize,
    /// Claimed own streams whose end waits (the run is not quiescent until it ends).
    pub claim_waits: usize,
    pub next_seq: Seq,
    pub events_handled: u64,
    pub applied_seq: Seq,
    pub journal_len: u64,
    pub speculation: constellation_meta::SpeculationCounts,
    /// Plan 30 §M9.
    pub ack: constellation_authority::core::AckView,
    /// Plan 30 §M10: what this node would claim in an epoch proposal, and
    /// the authority it has: a continuation-epoch hold, or an S3 lease
    /// (epoch, expiry) it believes it holds and has not lost.
    pub claim: EpochClaimView,
    pub epoch_held: bool,
    /// `(epoch, the lease's end on the node's honour clock, the same end on
    /// its wait clock)` of an S3 lease this node holds (the ends are 0 when
    /// its body is not this incarnation's: unusable).
    pub s3_held: Option<(u64, i64, i64)>,
    /// `Core::release_cas_out`: the lease's release CAS is out (or its
    /// outcome is being read back), so S3 may already have let go.
    pub release_cas_out: bool,
    /// `LeaseView::open_for_new_mutation` now: whether the node could take
    /// a new local mutation (read without moving the node's clock). With
    /// `plant_release_admits` the release fence is ignored.
    pub admits: bool,
    /// Plan 30 §M11.
    pub delegation: constellation_authority::core::DelegView,
    /// Plan 30 §M14: lock requests in flight (node side), waiters parked
    /// and recalls outstanding (owner side).
    pub lock_requests: usize,
    pub lock_waiters: usize,
    pub lock_recalls: usize,
}

/// Plan 30 §M10: a node's continuation-epoch state, as the sim's epoch
/// coordinator (`epochs.rs`) and the node's own `EpochClose` /
/// `EpochFlushed` actions move it (the daemon's `EpochManager`).
#[derive(Debug, Clone, Default)]
pub struct SimEpoch {
    /// The epoch's row in the node's meta (ADR-51).
    pub id: Option<String>,
    pub open: bool,
    pub active: bool,
    pub frozen: bool,
    pub flushing: bool,
    pub base: Seq,
    pub members: Vec<NodeId>,
    pub carrier: Option<Carrier>,
    pub stale_below: u64,
}

impl SimEpoch {
    pub fn control(&self) -> Control {
        Control::Epoch {
            epoch_id: self.id.clone(),
            open: self.open,
            active: self.active,
            frozen: self.frozen,
            flushing: self.flushing,
            base: self.base,
            members: self.members.clone(),
            // (While promised, it is the previous epoch's.)
            carrier: self.carrier,
            stale_below: self.stale_below,
        }
    }
}

/// See `Shared::cut_on_answer`.
type CutOnAnswer = (NodeId, u64, HashSet<Rid>, bool);

/// R2 (`FaultKind::DarkOnAnswer`): what an armed node waits for. The node
/// goes dark (cut from every node in `others`) at the step that sends `peer`
/// the `Accepted` answer of one of its non-settle forwards (`reqs`, by the
/// request's id), with probability `permille` per such answer (drawn from
/// the run's seed and the rid), for a length drawn from `ms`.
///
/// The controls of the classified exception (ADR-75) shape the darkness:
/// `blip` heals the link to one node for `len` ms, `after` ms into the
/// darkness; `leak_ms` delivers the lost answer anyway, that much later
/// than a normal delay, through the cut (an answer sent in the instant
/// before a cut).
#[derive(Debug)]
pub struct DarkArm {
    pub peer: NodeId,
    pub others: Vec<NodeId>,
    pub ms: (u64, u64),
    pub permille: u64,
    pub blip: Option<(NodeId, u64, u64)>,
    pub leak_ms: Option<u64>,
    reqs: HashMap<OpId, Rid>,
}

impl DarkArm {
    pub fn new(peer: NodeId, others: Vec<NodeId>, ms: (u64, u64), permille: u64) -> Self {
        Self {
            peer,
            others,
            ms,
            permille,
            blip: None,
            leak_ms: None,
            reqs: HashMap::new(),
        }
    }
}

/// R2: the answer a [`DarkArm`] took. `executed`: the node's store held the
/// rid's outcome when its answer was lost (the op ran here).
#[derive(Debug, Clone, Copy)]
pub struct DarkFire {
    pub rid: Rid,
    pub peer: NodeId,
    pub ms: u64,
    pub executed: bool,
}

/// ADR-87 (`FaultKind::LoseAfterPeerExec`): what an armed node waits for.
/// The first step of the node that runs a non-settle forward of `peer` (the
/// op ran) is let finish: its sends leave, except the frames of its
/// delegation streams (the rows never reach the root). The node then stops
/// handling events; the fault's task crashes it.
#[derive(Debug, Clone, Copy)]
pub struct LoseArm {
    pub peer: NodeId,
}

/// ADR-87: the step a [`LoseArm`] took: the rid of the forward that ran.
#[derive(Debug, Clone, Copy)]
pub struct LoseFire {
    pub rid: Rid,
    pub at_ms: u64,
}

/// R2: a deterministic draw in `0..n` from the run's seed and a rid. Each
/// input goes through its own round of splitmix64, so neighbouring seeds
/// and rids draw apart (one XOR of seed and seq made `(972, 54)`, `(979,
/// 41)` and `(986, 32)` one draw: review S2).
pub(crate) fn r2_draw(seed: u64, rid: Rid, salt: u64, n: u64) -> u64 {
    const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;
    fn mix(mut x: u64) -> u64 {
        // (splitmix64: the increment, then its finaliser.)
        x = x.wrapping_add(GOLDEN);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }
    let x = [salt, rid.node, u64::from(rid.incarnation), rid.seq]
        .into_iter()
        .fold(mix(seed), |x, v| mix(x ^ v));
    x % n.max(1)
}

pub struct Shared {
    /// The run's seed: a crash derives its own wake-order RNG from it.
    seed: u64,
    replies: Mutex<BTreeMap<Rid, oneshot::Sender<ClientReply>>>,
    controls: Mutex<BTreeMap<OpId, oneshot::Sender<Result<ControlOk, String>>>>,
    next_control: AtomicU64,
    view: Mutex<CoreView>,
    pub incarnation: AtomicU32,
    next_seq: AtomicU64,
    pub alive: AtomicBool,
    paused_until: Mutex<Option<tokio::time::Instant>>,
    /// When the last pause began.
    paused_since: Mutex<Option<tokio::time::Instant>>,
    /// Until when the node's host is suspended (`FaultKind::Suspend`): no
    /// thread of it runs, the lock clients included (`suspend_until`).
    suspended_until: Mutex<Option<tokio::time::Instant>>,
    /// A runtime lag (`FaultKind::RuntimeLag`): until when the node's
    /// runtime is held up, and until when what peers send it is not yet
    /// stamped.
    lag: Mutex<Option<(tokio::time::Instant, tokio::time::Instant)>>,
    /// When the current runtime lag began.
    lag_since: Mutex<Option<tokio::time::Instant>>,
    /// I1 class 2: how many `Event::OwnLag` this incarnation's driver has
    /// handed its core. The directory ticker reads it before it takes a
    /// snapshot (`Event::Peers`'s `lapses`), as the daemon's
    /// `peer_links_task` does.
    lapses_handed: AtomicU64,
    /// The number of the latest registry read issued (`Event::Roster::seq`):
    /// one counter for the ticker and `Action::RefreshRoster`, as the daemon's.
    roster_seq: AtomicU64,
    /// What the off-core heartbeat beats to (the daemon's
    /// `AliveTargets`): the epoch and end of the lease this node
    /// holds, `Core::beat_guard_wait_ms` and `Core::liveness_targets`,
    /// after every event.
    liveness: Mutex<Option<Liveness>>,
    pub conflict_copies: AtomicU64,
    /// `NodeEnv::refused_replays`.
    refused_replays: Arc<Mutex<HashSet<Rid>>>,
    /// Plan 43 C7-F: the length of every takeover floor this node armed
    /// (simulated ms from the event that set it to its end), and the end
    /// last seen.
    pub floor_ms: Mutex<Vec<u64>>,
    floor_seen: AtomicI64,
    /// Plan 43 C7-F F-a: the beat guard published last, per epoch of this
    /// node's tenure `(epoch, guard, base)`, and how many times a finite
    /// guard rose after it had been published as a finite non-zero one (it
    /// may rise by what protects a lease-capped right: a subtree grace, a
    /// hold-era grant; `guard_base_rises` counts the rest, which must not).
    /// 0 → value is the acquisition setting a quarantine, not a rise.
    guard_seen: Mutex<(u64, i64, i64)>,
    pub guard_rises: AtomicU64,
    /// Rises of the guard's *base* (`Core::beat_guard_parts`: the floor and
    /// the quarantines), which are not explained by a subtree grace or a
    /// hold-era grant: must stay 0.
    pub guard_base_rises: AtomicU64,
    /// Rids whose effects were rolled back at some point (see
    /// `history.rs`): read from the replay queue whenever the core's
    /// rollback counters move.
    pub tentative: Mutex<BTreeSet<Rid>>,
    /// The oracle tick (`Oracles::tick`) of each rid's latest rollback: the
    /// first event after which it is in the replay queue again. I5 judges
    /// the answers given before it (a lone row's replay answered by the
    /// group afterwards was not rolled back).
    pub rolled_back_at: Mutex<BTreeMap<Rid, u64>>,
    /// The replay queue's entries (`(rid, queue_seq)`) the oracle has dated
    /// in `rolled_back_at`, carried with it across this node's incarnations
    /// (`Cluster::restart`): a restart that keeps its journal keeps its
    /// queue, and an entry queued before it is dated when it was queued,
    /// not again at the restart's first scan (plan
    /// 43 C2f: a rebooted delegate's stranded rows, replayed through a root
    /// that answers them from the archive, read as rolled back after that
    /// answer).
    pub queued_seen: Mutex<BTreeSet<(Rid, u64)>>,
    /// The counters of this node's earlier incarnations (`NodeHandle::stats`):
    /// a restarted node starts its own from zero.
    pub stats_before: Mutex<Stats>,
    /// A release of this node is held on read recalls, or cut and waiting
    /// for them (`FaultKind::SuspendWhenReleaseHeld` watches it).
    pub release_open: AtomicBool,
    /// `Meta::unjustified_ships` of this node's earlier incarnations (a meta
    /// that did not survive the restart; plan 46 M0.4).
    pub unjustified_ships_before: AtomicU64,
    /// The rids whose `Refused` rows this node's unshipped journal held
    /// after its last event. A rollback drops a stranded refusal (its
    /// `completed` row goes with it; it is never replayed), so one that
    /// is gone after a rollback was answered from a decision the log
    /// never carried — tentative, like a rolled-back write (`locks-faults`
    /// seeds 196041, 204913: `Local` holders cut off or crashed past
    /// their lease; the generic tester could not place their refusals).
    /// (Plan 43 C2: a refusal whose rid the log carries executed is no
    /// longer one of these; a delegate's refusal to a remote waits for its
    /// group, and a `Lone` refusal is answered only to the delegate's own
    /// client.)
    pub journaled_refusals: Mutex<BTreeSet<Rid>>,
    pub commits: Arc<Mutex<Vec<CommitRecord>>>,
    /// Plan 30 §M10.
    pub epoch: Mutex<SimEpoch>,
    /// M12 round 2: ops the modelled FUSE fast path executed here.
    pub fast_path_executed: AtomicU64,
    /// Every `InDoubt` reply of any incarnation (see `NodeEnv`).
    pub in_doubt: InDoubtLog,
    /// Plan 43 C0: deposition rebuilds (`Action::RebuildReplica`) this
    /// incarnation ran, and how many of them failed.
    pub rebuilds_ok: AtomicU64,
    pub rebuilds_failed: AtomicU64,
    /// The most backups this node's lease listed at once (`backup-two`).
    pub max_backups: AtomicU64,
    /// F1 (`StallStep`): the next event this node handles takes its `now`,
    /// then waits this long (ms) before the core handles it — a step that
    /// waited in the store, or a process stopped between its clock read
    /// and its writes.
    stall_next: Mutex<Option<u64>>,
    /// Plan 46 M0.3: `stall_next` is armed (for the stated ms) once this
    /// node handles an event of the kind: `FaultKind::StallStep`'s
    /// `after_event`.
    stall_after: Mutex<Option<(EventKind, u64)>>,
    /// F1 (`WriterLockHold`): the next fast-path write here carrying a
    /// fencing token passes its check and then waits `(.1)` ms for the
    /// store's writer lock, while the core's next step waits `(.0)` ms
    /// behind the same slow writer (and goes first after it: priority
    /// writes).
    hold_next: Mutex<Option<(u64, u64)>>,
    /// Writes held that way, and those of them then refused at the write
    /// (`LockLapsed`) or executed (`Accepted`).
    pub held_writes: AtomicU64,
    pub held_refused: AtomicU64,
    pub held_accepted: AtomicU64,
    /// Plan 43 C2d: delegate fast-path writes whose answer waited for the
    /// group (`Driver::delegate_done`), and those answered once it held the
    /// row.
    pub fast_waited: AtomicU64,
    pub fast_answered: AtomicU64,
    /// F1 (a held delegate write): the write parked inside its
    /// transaction, pinned, with the store's writer lock, until a writer
    /// that waits for that lock (`Meta::set_writer_wait_hook_for_tests`)
    /// or its time lets it go.
    held_ctl: Mutex<Option<HeldCtl>>,
    /// F1: when (simulated ms) a delegate's held write committed, once a
    /// writer on another thread forced it before its time
    /// (`release_held_ctl`); taken by the driver when it processes the
    /// outcome (`Driver::next_event`), as the engine does as its commit
    /// returns. `held_wake` wakes the driver for it.
    held_committed_at: Mutex<Option<u64>>,
    held_wake: tokio::sync::Notify,
    /// F1: delegate writes whose commit a writer forced before their time,
    /// and the delegate writes whose outcome was processed in a later driver
    /// step than the one their commit returned in (must stay 0: the engine
    /// processes it as its commit returns, `write_gate.rs`).
    pub held_forced: AtomicU64,
    pub held_processed_late: AtomicU64,
    /// F1 (`DelegateWriteHold`): cut this delegate from `(.0)` (the root)
    /// for `(.1)` ms once its held write is pinned.
    hold_partition: Mutex<Option<(NodeId, u64)>>,
    /// ADR-47 (`FaultKind::CutOnAnswer`): cut this node from `(.0)` for
    /// `(.1)` ms as it sends that node the answer of an executed forward
    /// (`(.2)`: the rids fenced so far; `(.3)`: only for a rid that was ever in
    /// an inbox).
    cut_on_answer: Mutex<Option<CutOnAnswer>>,
    /// R2 (`FaultKind::DarkOnAnswer`): see [`DarkArm`]; and the answer it
    /// took, once it fired.
    dark_on_answer: Mutex<Option<DarkArm>>,
    pub dark_fired: Mutex<Option<DarkFire>>,
    /// ADR-87 (`FaultKind::LoseAfterPeerExec`): see [`LoseArm`], and the
    /// step it took, once it fired.
    lose_after_peer_exec: Mutex<Option<LoseArm>>,
    pub lose_fired: Mutex<Option<LoseFire>>,
    /// ADR-87 (`Keep::Synced`): per generation of this node's own streams,
    /// the highest stream index its last `SyncDelegStream` made durable (a
    /// designee's rows reach the OS at commit and the disk at that sync).
    pub designee_synced: Mutex<BTreeMap<u64, u64>>,
    /// F1: every held write that landed (executed), with its simulated
    /// time and its stream row, for the ghost's check that none landed
    /// inside another node's critical section (`LockGhost::check_landings`).
    pub landed: Mutex<Vec<super::locks::Landing>>,
    /// The off-core delegation renewal lane's view of the driver
    /// (`deleg_lane_loop`, the daemon's `OffCore`): when its current step
    /// began, on this node's clock (0: none — only a `StallStep` is
    /// modelled as a stuck step), the certificates its core published
    /// after its last event, and the urgent lane the lane's registrations
    /// go to.
    busy_since: AtomicI64,
    /// Test-only non-vacuity (`SimConfig::swallow_lock_idle`): a
    /// `Control::LockIdle` is never delivered, and its answer channel is kept
    /// open here (a dropped one reads as a death).
    swallow_lock_idle: bool,
    swallowed: Mutex<Vec<oneshot::Sender<Result<ControlOk, String>>>>,
    /// When the lane thread's next tick is due, and the last freeze it saw
    /// end (the daemon's `OffCore::beat_due` / `beat_freeze`): a paused
    /// process skips its ticks, and the driver, waking first, reads the
    /// missed one (`deleg_lane::freezes`).
    beat_due: AtomicI64,
    beat_freeze: AtomicU64,
    /// The root's latest grant per generation and round, tapped off the bus
    /// as the answer arrives (the daemon's `OffCore::granted_ttl`).
    granted_ttl: Mutex<HashMap<(u64, u64), (NodeId, u64)>>,
    deleg_certs: Mutex<Vec<constellation_authority::DelegRenewCert>>,
    urgent: mpsc::UnboundedSender<Event>,
    /// Plan 41 L2: this node's lock renewal lane (the daemon's
    /// `lock_lane::LockLane`): its requests in flight, shared by its task
    /// and the bus tap that hands it the owners' answers.
    pub lane: Mutex<constellation_authority::lane::RenewLane>,
    /// Wakes the lock lane's sleeping task: the tables' waker
    /// (`set_lane_waker`), and a crash.
    pub lane_wake: tokio::sync::Notify,
}

/// See `Shared::held_ctl`.
struct HeldCtl {
    go: std::sync::mpsc::Sender<bool>,
    /// The commit's end (simulated ms), sent by the held thread.
    committed: std::sync::mpsc::Receiver<u64>,
    thread: std::thread::ThreadId,
}

/// The writer-wait hook: a writer other than the held write's own thread
/// waits for its commit, as every writer waits for a slow commit holding
/// the lock.
///
/// `forced`: a writer's wait (the hook), not the hold's own end. The commit's
/// time is recorded and the driver woken, which processes the outcome at once
/// (`Driver::next_event`), as the engine does when its commit returns.
fn release_held_ctl(shared: &Shared, forced: bool) {
    let ctl = {
        let mut g = shared.held_ctl.lock().unwrap();
        if g.as_ref()
            .is_some_and(|c| c.thread == std::thread::current().id())
        {
            return;
        }
        g.take()
    };
    if let Some(c) = ctl {
        let _ = c.go.send(true);
        if let Ok(at) = c.committed.recv() {
            if forced {
                shared.held_forced.fetch_add(1, Ordering::Relaxed);
                *shared.held_committed_at.lock().unwrap() = Some(at);
                shared.held_wake.notify_one();
            }
        }
    }
}

/// Every `InDoubt` reply a node's core sent: `(node, rid, the log
/// sequence its replica had applied at that moment)`. An in-doubt answer
/// for a rid whose completion was already in that applied prefix told a
/// client `EIO` for a write it could have been told had landed
/// (`check::check_in_doubt_answers`).
///
/// Plan 43 C0: the fourth field is the oracles' tick of the answer (I4:
/// "after" is exact against the clients' invocations).
pub type InDoubtLog = Arc<Mutex<Vec<(NodeId, Rid, u64, u64)>>>;

/// Plan 46 M0.3: an event kind a fault can wait for (`FaultKind::StallStep`'s
/// `after_event`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
    /// A delegate's stream of rows reaching this node as the root (the
    /// moment after `apply_delegate_tx`, before the root's own backup
    /// stream).
    DelegateStream,
    /// ADR-52: an own client's `Submit`. Unlike the others the step that
    /// matches it is the stalled one: the stall begins at its clock read, as
    /// a slow store write behind an op's admission does.
    OwnSubmit,
}

impl EventKind {
    /// Whether the matching event is itself the step that stalls (else the
    /// step after it).
    fn stalls_itself(&self) -> bool {
        matches!(self, EventKind::OwnSubmit)
    }

    fn matches(&self, event: &Event) -> bool {
        match self {
            EventKind::OwnSubmit => matches!(
                event,
                Event::Submit {
                    policy: Policy::Client,
                    ..
                }
            ),
            EventKind::DelegateStream => matches!(
                event,
                Event::Peer {
                    msg: PeerMsg::DelegateStream { .. },
                    ..
                }
            ),
        }
    }
}

/// The generations (dir, node, gen, recall, ended) the last delegation table
/// kept was taken at.
type GensSig = Vec<(Vec<u64>, u64, u64, String, bool, Vec<u64>)>;

pub struct NodeHandle {
    pub id: NodeId,
    pub meta: Arc<Meta>,
    pub shared: Arc<Shared>,
    /// This node's clock (plan 30 §M8: possibly skewed).
    pub clock: Clock,
    tx: mpsc::UnboundedSender<Event>,
    task: tokio::task::JoinHandle<()>,
    /// Plan 43 C0: where the first submission of each rid is noted (I4).
    oracles: Arc<super::oracle::Oracles>,
}

/// See [`NodeEnv::recall_drops`].
pub type RecallDrops = Arc<Mutex<Vec<(NodeId, u64, u64, Rid)>>>;

pub struct NodeEnv {
    pub bucket: Arc<Bucket>,
    pub bus: Arc<Bus>,
    pub clock: Clock,
    pub commits: Arc<Mutex<Vec<CommitRecord>>>,
    pub in_doubt: InDoubtLog,
    /// The rids whose replay was refused and went to the conflict copy (the
    /// driver's `Action::ConflictCopy`), over every node and incarnation.
    pub refused_replays: Arc<Mutex<HashSet<Rid>>>,
    /// ADR-57 P5: every delegate row a recall dropped from a root's journal
    /// (node, gen, idx, rid).
    pub recall_drops: RecallDrops,
    /// `Report::trimmed_rows_behind`.
    pub trimmed_rows_behind: Arc<AtomicU64>,
    /// ADR-57: the age (ms) of every read hold when it was released.
    pub hold_lifetimes: Arc<Mutex<Vec<u64>>>,
    pub config: Arc<dyn Fn(NodeId, u32) -> Config + Send + Sync>,
    /// See `SimConfig::panic_after_events`.
    pub panic_after_events: Option<u64>,
    /// See `SimConfig::fast_path`.
    pub fast_path: super::run::FastPath,
    /// Plan 30 §M8: every node's clock is off by up to this (ms), by a
    /// seeded constant per node.
    pub clock_skew_ms: i64,
    /// See `SimConfig::clock_offsets`.
    pub clock_offsets: Vec<(NodeId, i64)>,
    /// Plan 43 C7-H1, C7a: each node's host clock state (its cumulative
    /// wall step, its oscillator's rate, suspends and boots), created on
    /// first use. It outlives the node's incarnations: a host's clock does
    /// not reset when the process restarts. `FaultKind::ClockStep` adds to
    /// its step (only the node's WALL reading moves), `RateSkew`, `Suspend`
    /// and `RebootNode` change the oscillator (see `sim/clock.rs`).
    pub clocks: Mutex<HashMap<NodeId, Arc<NodeClockState>>>,
    /// See `SimConfig::rate_budget_ppm`.
    pub rate_budget_ppm: u32,
    /// See `SimConfig::node_rates`.
    pub node_rates: Vec<(NodeId, i64)>,
    /// See `SimConfig::wall_follows_rate`.
    pub wall_follows_rate: bool,
    /// See `SimConfig::suspend_accounting_short_ms`.
    pub suspend_accounting_short_ms: u64,
    pub seed: u64,
    /// Fix "capture under an epoch hold": the modelled chunks.
    pub world: Arc<ChunkWorld>,
    /// F1's non-vacuity knob (`SimConfig::tag_check_at_write`).
    pub tag_check_at_write: bool,
    /// F1's other one (`SimConfig::settle_tagged_writes`).
    pub settle_tagged_writes: bool,
    /// `SimConfig::settle_tagged_writes_at_release`.
    pub settle_tagged_writes_at_release: bool,
    /// See `SimConfig::holder_beats`.
    pub holder_beats: super::run::HolderBeats,
    /// See `SimConfig::timers_first_after_lag`.
    pub timers_first_after_lag: bool,
    /// See `SimConfig::own_lapses_unreported`.
    pub own_lapses_unreported: bool,
    /// See `SimConfig::beats_credited`.
    pub beats_credited: bool,
    /// See `SimConfig::beats_lost_in_lag`.
    pub beats_lost_in_lag: bool,
    /// See `SimConfig::backup_acks_unpersisted`.
    pub backup_acks_unpersisted: bool,
    /// See `SimConfig::copies_lost_after_judged`.
    pub copies_lost_after_judged: bool,
    /// See `SimConfig::deleg_lane`.
    pub deleg_lane: bool,
    /// See `SimConfig::roster_refresh_ms`.
    pub roster_refresh_ms: u64,
    /// See `SimConfig::deleg_root_lane`.
    pub deleg_root_lane: bool,
    /// See `SimConfig::deleg_root_probe` / `root_probe_mutant`.
    pub deleg_root_probe: bool,
    pub root_probe_mutant: super::run::ProbeMutant,
    /// See `SimConfig::probe_reads`.
    pub probe_reads: super::store::SlowReads,
    /// See `SimConfig::lock_lane`.
    pub lock_lane: bool,
    /// See `SimConfig::lane_loop`.
    pub lane_loop: super::run::LaneLoopKind,
    /// See `SimConfig::lock_lane_ignores_freshness`.
    pub lock_lane_ignores_freshness: bool,
    /// See `SimConfig::swallow_lock_idle`.
    pub swallow_lock_idle: bool,
    /// See `SimConfig::lose_candidate_acks`.
    pub lose_candidate_acks: bool,
    /// See `SimConfig::lock_ask_again`.
    pub lock_ask_again: bool,
    /// See `SimConfig::keeps_backups`.
    pub keeps_backups: bool,
    /// See `SimConfig::skip_fence_recheck`.
    pub skip_fence_recheck: bool,
    /// See `SimConfig::lock_turn_delay_ms`.
    pub lock_turn_delay_ms: u64,
    /// See `SimConfig::skip_close_on_recall`.
    pub skip_close_on_recall: bool,
    /// Plan 43 C0: the commit-rule oracles' shared plumbing.
    pub oracles: Arc<super::oracle::Oracles>,
    /// See `SimConfig::rebuild_stub`.
    pub rebuild_stub: bool,
    /// See `SimConfig::join_from_commit`.
    pub join_from_commit: Option<super::run::JoinFrom>,
    /// See `SimConfig::plant_ungated_fast_path`.
    pub plant_ungated_fast_path: bool,
    /// Test-only (`release_fence_is_judged_not_assumed`): the node's
    /// published `admits` ignores the release fence, as a node would that
    /// kept taking mutations with its release CAS out.
    pub plant_release_admits: bool,
    /// See `SimConfig::skip_deleg_dep_wait`.
    pub skip_deleg_dep_wait: bool,
    /// See `SimConfig::ignore_unshipped_appends`.
    pub ignore_unshipped_appends: bool,
    /// See `SimConfig::deps_cap`.
    pub deps_cap: usize,
    /// See `SimConfig::skip_deps_overflow_hold`.
    pub skip_deps_overflow_hold: bool,
    /// See `SimConfig::ttl_reclaims_sticky`.
    pub ttl_reclaims_sticky: bool,
    /// See `SimConfig::placement_recalls_sticky`.
    pub placement_recalls_sticky: bool,
    /// See `SimConfig::root_sticky_on_slash`.
    pub root_sticky_on_slash: bool,
    /// See `SimConfig::deposed_root_strands_own_stream`.
    pub deposed_root_strands_own_stream: bool,
    /// See `SimConfig::root_executes_under_own_grant`.
    pub root_executes_under_own_grant: bool,
    /// See `SimConfig::own_stream_honours_on_record`.
    pub own_stream_honours_on_record: bool,
    /// See `SimConfig::echo_scope_before_adr88`.
    pub echo_scope_before_adr88: bool,
    /// See `SimConfig::handover_ends_sticky`.
    pub handover_ends_sticky: bool,
    /// See `SimConfig::handover_ignores_inflight`.
    pub handover_ignores_inflight: bool,
    /// See `SimConfig::fast_inflight_ms`.
    pub fast_inflight_ms: u64,
    /// See `SimConfig::handover_ignores_tenure`.
    pub handover_ignores_tenure: bool,
    /// See `SimConfig::handover_grants_before_release`.
    pub handover_grants_before_release: bool,
    /// See `SimConfig::kept_fetch_skipped`.
    pub kept_fetch_skipped: bool,
    /// See `SimConfig::parent_taint_conservative`.
    pub parent_taint_conservative: bool,
    /// See `SimConfig::restart_skips_write_quarantine`.
    pub restart_skips_write_quarantine: bool,
    /// See `SimConfig::first_start_unsettled`.
    pub first_start_unsettled: bool,
    /// See `SimConfig::holder_releases_before_drain`.
    pub holder_releases_before_drain: bool,
    /// See `SimConfig::journal_read_fault_ppm`.
    pub journal_read_fault_ppm: u32,
    /// See `SimConfig::sticky_idle_ms`: the core's `sticky_idle_release_ms`.
    pub sticky_idle_release_ms: u64,
    /// See `SimConfig::claim_ends_silently`.
    pub claim_ends_silently: bool,
    /// See `SimConfig::no_release_cut` (inverted: `Config::release_cut`).
    pub release_cut: bool,
    /// See `SimConfig::cut_row_withheld`.
    pub cut_row_withheld: bool,
    /// See `SimConfig::root_ignores_cut`.
    pub root_ignores_cut: bool,
    /// See `SimConfig::fence_accepts_unrouted`.
    pub fence_accepts_unrouted: bool,
    /// See `SimConfig::holder_runs_inbox_ever`.
    pub holder_runs_inbox_ever: bool,
    /// See `SimConfig::root_ignores_touched`.
    pub root_ignores_touched: bool,
    /// See `SimConfig::inbox_ignores_touched`.
    pub inbox_ignores_touched: bool,
    /// See `SimConfig::readopt_off`.
    pub readopt_off: bool,
    /// See `SimConfig::partial_release_ends_stream`.
    pub partial_release_ends_stream: bool,
    /// See `SimConfig::abandon_skips_read_recall`.
    pub abandon_skips_read_recall: bool,
    /// See `SimConfig::holder_reads_unbounded`.
    pub holder_reads_unbounded: bool,
    /// See `SimConfig::roster_faults`.
    pub roster_faults: (u64, u64),
    /// See `SimConfig::plant_roster_shrink`.
    pub plant_roster_shrink: bool,
    /// See `SimConfig::plant_claim_root_group_on_lone`.
    pub plant_claim_root_group_on_lone: bool,
}

impl NodeEnv {
    /// Node `id`'s host clock state (shared by its incarnations): its wall
    /// step, rate, suspends and boots.
    pub fn clock_state_of(&self, id: NodeId) -> Arc<NodeClockState> {
        self.clocks
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| {
                let ppm = self
                    .node_rates
                    .iter()
                    .filter(|(n, _)| *n == id)
                    .map(|(_, ppm)| ppm)
                    .sum();
                let state = NodeClockState::new(id, ppm, self.wall_follows_rate);
                state.set_suspend_short_ms(self.suspend_accounting_short_ms);
                state
            })
            .clone()
    }

    /// Node `id`'s clock for incarnation `incarnation`: true time, off by a
    /// seeded constant within `±clock_skew_ms` and by its `clock_offsets`
    /// entry if it has one, and by the node's step. A new `ProtocolClock`
    /// per incarnation (plan 43 C7-H1: its id is `node << 32 |
    /// incarnation`; HONOUR and WAIT restart at its wall).
    pub fn clock_of(&self, id: NodeId, incarnation: u32) -> Clock {
        let offset = self.clock_offset_of(id);
        self.clock.for_node(
            offset,
            self.clock_state_of(id),
            (id << 32) | incarnation as u64,
            self.rate_budget_ppm,
        )
    }

    /// Node `id`'s constant clock error: a seeded draw within
    /// `±clock_skew_ms`, plus its `clock_offsets` entry if it has one.
    fn clock_offset_of(&self, id: NodeId) -> i64 {
        let fixed: i64 = self
            .clock_offsets
            .iter()
            .filter(|(n, _)| *n == id)
            .map(|(_, ms)| ms)
            .sum();
        if self.clock_skew_ms == 0 {
            return fixed;
        }
        let h = (self.seed ^ id.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .wrapping_mul(0xbf58_476d_1ce4_e5b9);
        let span = 2 * self.clock_skew_ms + 1;
        (h % span as u64) as i64 - self.clock_skew_ms + fixed
    }
}

/// The configuration a node's core starts with, from a simulation
/// configuration's: the derivations the daemon applies to its own
/// (`deadlines::normalize`), so the simulation runs the derived
/// configuration that ships.
pub fn driver_config(mut cfg: Config) -> Config {
    constellation_authority::deadlines::normalize(&mut cfg);
    cfg
}

/// Take node `id`'s incarnation and ino range from the bucket's mount
/// record, as the daemon does at mount (`constellation_authority::mount`, the
/// code `constellation_engine`'s `mount_adopt` runs), above both the record
/// and `meta`'s own counters, so a restart over an older copy of `meta` never
/// repeats what an earlier run of the node minted. The bucket's backing store
/// answers it: never faulted. A directory the registry refuses (behind it,
/// or not) is the caller's to handle: see `RestoreState`.
pub fn adopt_mount_in_registry(
    env: &NodeEnv,
    id: NodeId,
    meta: &Meta,
) -> Result<u32, constellation_store_s3::StoreError> {
    use constellation_meta::{INO_PREFIX_SHIFT, INO_RESERVE};
    use constellation_store_s3::mount::{extend_ino_reserve, Backend};
    let space = 1u64 << INO_PREFIX_SHIFT;
    let raw = env.bucket.raw();
    let grant = futures::executor::block_on(constellation_authority::mount::adopt_in_registry(
        raw.clone(),
        meta,
        id,
        Backend::Conditional,
    ))?;
    let incarnation = grant.incarnation;
    meta.set_ino_extender(std::sync::Arc::new(
        move |hi: u64, wanted: u64, note: constellation_meta::NoteWrite<'_>| {
            let to_err = |e: constellation_meta::MetaError| {
                constellation_store_s3::StoreError::LocalState(e.to_string())
            };
            futures::executor::block_on(extend_ino_reserve(
                raw.clone(),
                id,
                Backend::Conditional,
                incarnation,
                hi,
                wanted,
                INO_RESERVE,
                space,
                &constellation_store_s3::mount::RecordNotes {
                    holds: &|nonce: &str| (note.holds)(nonce).map_err(to_err),
                    will_write: &|nonce: &str| (note.will_write)(nonce).map_err(to_err),
                    lost: &|nonce: &str| (note.lost)(nonce).map_err(to_err),
                },
            ))
            .map_err(|e| constellation_meta::MetaError::InoExtension(e.to_string()))
        },
    ));
    Ok(incarnation)
}

impl NodeHandle {
    /// Start (or restart) node `id` over `meta`. A fresh `Meta` is a node
    /// with no durable state (a new mount); an existing one is a restart
    /// with its journal intact.
    /// Plan 30 §M10: a restart keeps the node's persisted epoch state
    /// (the daemon's `EpochManager` reloads it from the replica).
    pub fn start_with(
        env: &NodeEnv,
        id: NodeId,
        meta: Option<Arc<Meta>>,
        epoch: SimEpoch,
    ) -> NodeHandle {
        let meta = match meta {
            Some(m) => {
                // The read-delegation tables are the process's memory: a
                // restarted daemon has none (only the persisted horizon,
                // which the core loads at start).
                m.read_delegations().reset_for_restart();
                // The read holds are the store's: a restarted process loads
                // them back, as the open does (ADR-57).
                m.reload_read_holds().expect("read holds");
                m
            }
            None => {
                let m = Meta::open_in_memory().expect("meta");
                m.set_node_prefix(id).expect("prefix");
                // An empty directory is a new node, as the daemon claims a new
                // id for one: under an id that has mounted, the mount below
                // refuses it (ADR-93) and the run fails.
                // Plan 46 M1.2 step 14's negative control.
                m.set_deleg_append_replay((env.config)(id, 0).deleg_append_replay);
                let drops = env.recall_drops.clone();
                m.set_recall_drop_hook(Box::new(move |gen, idx, rid| {
                    drops.lock().unwrap().push((id, gen, idx, rid));
                }));
                // ADR-59's negative control.
                m.set_parent_taint_conservative(env.parent_taint_conservative);
                // A restart without the journal keeps no queue either.
                env.oracles.identity.lock().unwrap().wipe(id);
                Arc::new(m)
            }
        };
        meta.set_hold_lifetime_sink(env.hold_lifetimes.clone());
        let incarnation = adopt_mount_in_registry(env, id, &meta)
            .expect("the registry's grant (a restored directory is judged before it starts)");
        // ADR-57: the read hold span of the configuration this incarnation
        // runs (the daemon sets the same from its own).
        meta.set_read_hold_span(std::time::Duration::from_millis(
            constellation_authority::deadlines::Deadlines::new(&driver_config((env.config)(
                id,
                incarnation,
            )))
            .read_hold_span,
        ));
        // Q-STRICT-READ-EIO: a strict read's session wait lasts up to the
        // read span (the daemon sets the same from its own configuration).
        meta.set_strict_wait_span(std::time::Duration::from_millis(
            constellation_authority::deadlines::Deadlines::new(&driver_config((env.config)(
                id,
                incarnation,
            )))
            .read_span,
        ));
        // One clock for the incarnation: the driver, the meta's token check,
        // the beat and lane threads and the handle all read it.
        let clock = env.clock_of(id, incarnation);
        // A node's first start (a new mount: the daemon claims a new node
        // id for it) has granted nothing: record it, as the daemon does
        // (`first_mount`). With `first_start_unsettled` the key stays
        // absent, a full span (ADR-46).
        if incarnation == 1 && !env.first_start_unsettled {
            meta.settle_deleg_grant_horizon(clock.now())
                .expect("delegate horizon");
        }
        // Plan 30 §M6: the session state is the process's; a restart is a
        // new FUSE session.
        meta.session().reset();
        let (tx, rx) = mpsc::unbounded_channel();
        let (urgent_tx, urgent_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            seed: env.seed,
            replies: Mutex::new(BTreeMap::new()),
            controls: Mutex::new(BTreeMap::new()),
            next_control: AtomicU64::new(1 << 48),
            view: Mutex::new(CoreView::default()),
            incarnation: AtomicU32::new(incarnation),
            next_seq: AtomicU64::new(0),
            alive: AtomicBool::new(true),
            paused_until: Mutex::new(None),
            paused_since: Mutex::new(None),
            suspended_until: Mutex::new(None),
            lag: Mutex::new(None),
            lag_since: Mutex::new(None),
            lapses_handed: AtomicU64::new(0),
            roster_seq: AtomicU64::new(0),
            liveness: Mutex::new(None),
            conflict_copies: AtomicU64::new(0),
            refused_replays: env.refused_replays.clone(),
            floor_ms: Mutex::new(Vec::new()),
            floor_seen: AtomicI64::new(0),
            guard_seen: Mutex::new((0, 0, 0)),
            guard_rises: AtomicU64::new(0),
            guard_base_rises: AtomicU64::new(0),
            tentative: Mutex::new(BTreeSet::new()),
            rolled_back_at: Mutex::new(BTreeMap::new()),
            queued_seen: Mutex::new(BTreeSet::new()),
            stats_before: Mutex::new(Stats::default()),
            release_open: AtomicBool::new(false),
            unjustified_ships_before: AtomicU64::new(0),
            journaled_refusals: Mutex::new(BTreeSet::new()),
            commits: env.commits.clone(),
            epoch: Mutex::new(epoch),
            fast_path_executed: AtomicU64::new(0),
            in_doubt: env.in_doubt.clone(),
            rebuilds_ok: AtomicU64::new(0),
            rebuilds_failed: AtomicU64::new(0),
            max_backups: AtomicU64::new(0),
            stall_next: Mutex::new(None),
            stall_after: Mutex::new(None),
            hold_next: Mutex::new(None),
            held_writes: AtomicU64::new(0),
            held_refused: AtomicU64::new(0),
            held_accepted: AtomicU64::new(0),
            fast_waited: AtomicU64::new(0),
            fast_answered: AtomicU64::new(0),
            held_ctl: Mutex::new(None),
            held_committed_at: Mutex::new(None),
            held_wake: tokio::sync::Notify::new(),
            held_forced: AtomicU64::new(0),
            held_processed_late: AtomicU64::new(0),
            hold_partition: Mutex::new(None),
            cut_on_answer: Mutex::new(None),
            dark_on_answer: Mutex::new(None),
            dark_fired: Mutex::new(None),
            lose_after_peer_exec: Mutex::new(None),
            lose_fired: Mutex::new(None),
            designee_synced: Mutex::new(BTreeMap::new()),
            landed: Mutex::new(Vec::new()),
            busy_since: AtomicI64::new(0),
            swallow_lock_idle: env.swallow_lock_idle,
            swallowed: Mutex::new(Vec::new()),
            beat_due: AtomicI64::new(0),
            beat_freeze: AtomicU64::new(0),
            granted_ttl: Mutex::new(HashMap::new()),
            deleg_certs: Mutex::new(Vec::new()),
            urgent: urgent_tx,
            lane: Mutex::new(constellation_authority::lane::RenewLane::new(
                constellation_authority::lane::DEFAULT_MAX_STALL_MS,
            )),
            lane_wake: tokio::sync::Notify::new(),
        });
        {
            let shared = shared.clone();
            meta.set_writer_wait_hook_for_tests(Some(Arc::new(move || {
                release_held_ctl(&shared, true)
            })));
        }
        // F1: the token check at the write reads this node's clock, as
        // the daemon's reads its wall clock.
        {
            let clock = clock.clone();
            meta.locks().set_clock(Arc::new(move || clock.now()));
            meta.locks()
                .set_tag_check_at_write_for_tests(env.tag_check_at_write);
            meta.locks().set_settle_for_tests(env.settle_tagged_writes);
            meta.locks()
                .set_settle_at_release_for_tests(env.settle_tagged_writes_at_release);
        }
        env.bus.attach(id, tx.clone());
        // The root's delegation windows, shared with the answerer below
        // (the daemon's `OffCore::deleg_windows`).
        let windows = constellation_authority::core::DelegWindows::new();
        let probe = constellation_authority::root_probe::RootProbe::new();
        windows.set_probe(probe.clone());
        windows.skip_closes_for_tests(env.skip_close_on_recall, false);
        // The lock lane's certificate cell (the core publishes it, the lane's
        // task and its answer tap read it).
        let lane_cell = constellation_authority::lane::LaneCell::new();
        {
            // The lock lane's own renewals rest on the root's proof too
            // (plan 41 D3), unless the configuration models the code before.
            let mut lane = shared.lane.lock().unwrap();
            if env.deleg_root_probe {
                *lane =
                    std::mem::replace(&mut *lane, constellation_authority::lane::RenewLane::new(0))
                        .with_probe(probe.clone(), SIM_HOLDER_STALL_MS);
            }
            lane.ignore_freshness_for_tests(env.lock_lane_ignores_freshness);
        }
        let root_ctx = Arc::new(RootCtx {
            id,
            shared: shared.clone(),
            windows: windows.clone(),
            probe: probe.clone(),
            bus: Arc::downgrade(&env.bus),
            clock: clock.clone(),
            bucket: Arc::downgrade(&env.bucket),
            probing: env.deleg_root_probe,
            mutant: env.root_probe_mutant,
            probe_reads: env.probe_reads,
        });
        {
            let root_ctx = root_ctx.clone();
            let shared = shared.clone();
            // Weak: the bus stores this tap, and a tap that held its bus
            // kept both (and every node's `Meta`) alive past the run.
            let bus = Arc::downgrade(&env.bus);
            let clock = clock.clone();
            let meta = meta.clone();
            let lane_cell = lane_cell.clone();
            let lock_lane = env.lock_lane;
            let root_lane = env.deleg_root_lane;
            env.bus.set_tap(
                id,
                Arc::new(move |from: NodeId, msg: &mut PeerMsg| {
                    let Some(bus) = bus.upgrade() else {
                        return;
                    };
                    match msg {
                        PeerMsg::DelegRenewed {
                            gen,
                            round,
                            ttl_ms,
                            arrived,
                            ..
                        }
                        | PeerMsg::DelegRenewedOffCore {
                            gen,
                            round,
                            ttl_ms,
                            arrived,
                            ..
                        } => {
                            // As the daemon's P2P service does.
                            *arrived = Some(clock.now().honour);
                            if *ttl_ms > 0 {
                                shared
                                    .granted_ttl
                                    .lock()
                                    .unwrap()
                                    .insert((*gen, *round), (from, *ttl_ms));
                            }
                        }
                        // The daemon's P2P bridge (`P2pBridge::root_answer_off_core`):
                        // a delegation renewal that arrives while this node's
                        // driver is stuck in a step is answered from outside it,
                        // as the RPC reply of the request.
                        PeerMsg::DelegRenew {
                            req, gen, round, ..
                        }
                        | PeerMsg::DelegRenewOffCore { req, gen, round } => {
                            if root_lane {
                                answer_deleg_renewal(&root_ctx, from, *req, *gen, *round, true);
                            }
                        }
                        // The lock lane's answers (plan 41 L2/L4): an owner's
                        // reply to a `LockRenew` the lane sent is the lane's,
                        // handled on arrival, off the node's driver (which may
                        // be stuck in a step); the core hears of it as an event
                        // on the urgent lane.
                        PeerMsg::LockRenewed { req, results }
                            if lock_lane
                                && req.0 & constellation_authority::lane::LOCK_LANE_REQ_BIT
                                    != 0 =>
                        {
                            if std::env::var_os("AUTHORITY_SIM_LANE_DEBUG").is_some() {
                                eprintln!(
                                    "lane n{id} t={} answered req={} {results:?}",
                                    clock.now().wait.0,
                                    req.0 & !constellation_authority::lane::LOCK_LANE_REQ_BIT
                                );
                            }
                            let acts = shared.lane.lock().unwrap().handle(
                                clock.now(),
                                constellation_authority::lane::LaneEvent::Answered {
                                    req: req.0,
                                    results: results.clone(),
                                },
                                meta.locks(),
                                &SimLaneFacts {
                                    cell: lane_cell.clone(),
                                    meta: meta.clone(),
                                },
                            );
                            apply_lane_actions(&shared, &bus, &clock, id, acts);
                        }
                        _ => {}
                    }
                }),
            );
        }
        env.world.register(id, meta.clone());
        if env.world.gated.load(std::sync::atomic::Ordering::Relaxed) {
            meta.set_ship_gate(env.world.gate(id));
        }
        if env.ignore_unshipped_appends {
            meta.set_append_rule_off_for_tests();
        }
        if env.own_stream_honours_on_record {
            meta.set_root_change_rule_off_for_tests();
        }
        let mut cfg = (env.config)(id, incarnation);
        cfg.skip_deleg_dep_wait = env.skip_deleg_dep_wait;
        cfg.skip_deps_overflow_hold = env.skip_deps_overflow_hold;
        // (Per thread, and set at every node start: a sim runs on one.)
        constellation_meta::set_deps_cap_for_sim(env.deps_cap);
        cfg.ttl_reclaims_sticky = env.ttl_reclaims_sticky;
        cfg.placement_recalls_sticky = env.placement_recalls_sticky;
        cfg.root_sticky_on_slash = env.root_sticky_on_slash;
        cfg.deposed_root_strands_own_stream = env.deposed_root_strands_own_stream;
        cfg.root_executes_under_own_grant = env.root_executes_under_own_grant;
        cfg.own_stream_honours_on_record = env.own_stream_honours_on_record;
        cfg.echo_scope_before_adr88 = env.echo_scope_before_adr88;
        cfg.handover_ends_sticky = env.handover_ends_sticky;
        cfg.handover_ignores_inflight = env.handover_ignores_inflight;
        cfg.emulated_inflight_ms = env.fast_inflight_ms;
        cfg.handover_ignores_tenure = env.handover_ignores_tenure;
        cfg.handover_grants_before_release = env.handover_grants_before_release;
        cfg.kept_fetch_skipped = env.kept_fetch_skipped;
        cfg.restart_skips_write_quarantine = env.restart_skips_write_quarantine;
        cfg.holder_releases_before_drain = env.holder_releases_before_drain;
        cfg.sticky_idle_release_ms = env.sticky_idle_release_ms;
        cfg.claim_ends_silently = env.claim_ends_silently;
        cfg.release_cut = env.release_cut;
        cfg.cut_row_withheld = env.cut_row_withheld;
        cfg.root_ignores_cut = env.root_ignores_cut;
        cfg.fence_accepts_unrouted = env.fence_accepts_unrouted;
        cfg.holder_runs_inbox_ever = env.holder_runs_inbox_ever;
        cfg.root_ignores_touched = env.root_ignores_touched;
        cfg.inbox_ignores_touched = env.inbox_ignores_touched;
        cfg.readopt_off = env.readopt_off;
        cfg.partial_release_ends_stream = env.partial_release_ends_stream;
        cfg.abandon_skips_read_recall = env.abandon_skips_read_recall;
        cfg.holder_reads_unbounded = env.holder_reads_unbounded;
        cfg.roster_installs_partial = env.plant_roster_shrink;
        let mut cfg = driver_config(cfg);
        cfg.clock_id = clock.id();
        // ADR-76: a stamp counts only on the clock that minted it, so a
        // restarted node must not reuse its predecessor's clock id, and no
        // two nodes may share one (`Env::clock_of` builds it from both).
        assert_eq!(
            cfg.clock_id,
            (id << 32) | u64::from(incarnation),
            "node {id} incarnation {incarnation}: its clock id is not its own"
        );
        cfg.clock_rate_budget_ppm = env.rate_budget_ppm;
        // (A node with backups off has no peer in budget for the oracles:
        // nobody could back it, `Core::backups_possible`.)
        env.oracles.register(id, meta.clone());
        env.oracles.note_joined(id);
        env.oracles.leases.register(
            id,
            clock.clone(),
            shared.clone(),
            cfg.expiry_margin_ms,
            cfg.backup_takeover_ms,
        );
        env.oracles.leases.set_bus(env.bus.clone());
        let beat_every_ms = cfg.backup_heartbeat_ms.max(1);
        let (cfg_locks, lane_timeout_ms) = (cfg.locks, cfg.forward_timeout_ms);
        let lane_tick_ms = constellation_authority::deadlines::lane_tick_ms(cfg.forward_timeout_ms);
        let lane = env.deleg_lane && cfg.delegation && cfg.p2p;
        let driver = Driver {
            id,
            meta: meta.clone(),
            core: {
                let mut core = Core::new(cfg);
                {
                    let clock = clock.clone();
                    core.set_clock(Arc::new(move || clock.now()));
                }
                // The window table decides on this node's clock (plan 41 R1).
                let clock = clock.clone();
                windows.set_clock(Arc::new(move || clock.now()));
                core.set_deleg_windows(windows);
                core.set_lane_cell(lane_cell.clone());
                core.track_unsettled_designation();
                core.track_fence_audit();
                core.track_echo_bounds();
                core
            },
            store: env.bucket.handle(id),
            bucket: env.bucket.clone(),
            roster_refresh_ms: env.roster_refresh_ms,
            roster_faults: env.roster_faults,
            seed: env.seed,
            world: env.world.clone(),
            bus: env.bus.clone(),
            step_now: clock.now(),
            fault_tick: 0,
            journal_read_fault_ppm: env.journal_read_fault_ppm,
            clock: clock.clone(),
            tx: tx.clone(),
            rx,
            urgent_rx,
            shared: shared.clone(),
            // (Never a counter's value: a restarted node reads its queue at
            // its first event, so what its recovery stranded is dated then.)
            rolled_back_seen: (u64::MAX, u64::MAX, u64::MAX),
            journal_seen: None,
            refusal_rows: BTreeMap::new(),
            timers: HashSet::new(),
            timer_kinds: HashMap::new(),
            bootstrap: None,
            deferred: Vec::new(),
            events_handled: 0,
            same_instant: (None, 0),
            panic_after_events: env.panic_after_events,
            fast_path: env.fast_path,
            held: None,
            last_pause_ms: None,
            fast_waits: Vec::new(),
            ready: std::collections::VecDeque::new(),
            held_peers: std::collections::VecDeque::new(),
            peers_held_until: None,
            lag_queue: Vec::new(),
            lag_pending: None,
            freeze_handed: (0, 0),
            own_lapse: None,
            unsettled_seen: 0,
            settles_seen: 0,
            releases_seen: 0,
            cut_counters_seen: [0; 7],
            gate_seen: Default::default(),
            deps_refused_seen: 0,
            deleg_rows_from: 0,
            deleg_sig: Mutex::new(Vec::new()),
            deadline_armed: HashMap::new(),
            step_timer: None,
            own_lapses_unreported: env.own_lapses_unreported,
            stamps_first: !env.timers_first_after_lag,
            credit_margin: env
                .beats_credited
                .then(|| (env.config)(id, 1).expiry_margin_ms as i64),
            beats_lost_in_lag: env.beats_lost_in_lag,
            backup_acks_unpersisted: env.backup_acks_unpersisted,
            unpersisted_through: 0,
            copies_lost_after_judged: env.copies_lost_after_judged,
            judged_lost: 0,
            oracles: env.oracles.clone(),
            forwards: HashMap::new(),
            pending_peer_fwd: HashMap::new(),
            lose_candidate_acks: env.lose_candidate_acks,
            lock_ask_again: env.lock_ask_again,
            keeps_backups: env.keeps_backups,
            backup_gap_since: None,
            lose_pending: None,
            lost: false,
            versions_seen_tip: 0,
            versions_seen_retags: 0,
            rebuild_stub: env.rebuild_stub,
            plant_ungated_fast_path: env.plant_ungated_fast_path,
            plant_release_admits: env.plant_release_admits,
            plant_claim_root_group_on_lone: env.plant_claim_root_group_on_lone,
        };
        let task = tokio::spawn(driver.run());
        if lane {
            tokio::spawn(deleg_lane_loop(
                id,
                shared.clone(),
                env.bus.clone(),
                clock.clone(),
                beat_every_ms,
            ));
        }
        if env.lock_lane && cfg_locks {
            {
                let shared = shared.clone();
                meta.locks()
                    .set_lane_waker(Arc::new(move || shared.lane_wake.notify_one()));
            }
            tokio::spawn(lock_lane_loop(
                env.lane_loop,
                id,
                shared.clone(),
                env.bus.clone(),
                clock.clone(),
                meta.clone(),
                lane_cell,
                lane_tick_ms,
                lane_timeout_ms,
                root_ctx.clone(),
            ));
        }
        if env.holder_beats != super::run::HolderBeats::Off {
            tokio::spawn(beat_loop(
                id,
                shared.clone(),
                env.bus.clone(),
                clock.clone(),
                beat_every_ms,
                env.holder_beats == super::run::HolderBeats::Runtime,
            ));
        }
        NodeHandle {
            id,
            meta,
            shared,
            clock,
            tx,
            task,
            oracles: env.oracles.clone(),
        }
    }

    pub fn next_rid(&self) -> Rid {
        Rid {
            node: self.id,
            incarnation: self.shared.incarnation.load(Ordering::SeqCst),
            seq: self.shared.next_seq.fetch_add(1, Ordering::SeqCst) + 1,
        }
    }

    pub fn alive(&self) -> bool {
        self.shared.alive.load(Ordering::SeqCst)
    }

    /// Submit a client op. The receiver errors if the node dies before
    /// answering (a FUSE thread's reply channel going away).
    pub fn submit(&self, rid: Rid, op: MutateOp) -> oneshot::Receiver<ClientReply> {
        self.submit_tagged(rid, op, LockTag::NONE)
    }

    /// [`Self::submit`] with a fencing token (plan 30 §M14 phase 2): the
    /// grants the submitting client holds.
    pub fn submit_tagged(
        &self,
        rid: Rid,
        op: MutateOp,
        tag: LockTag,
    ) -> oneshot::Receiver<ClientReply> {
        let (tx, rx) = oneshot::channel();
        if !self.alive() {
            return rx;
        }
        self.oracles.note_invoke(rid);
        self.oracles.note_submit(rid);
        self.oracles.note_op(rid, &op);
        self.shared.replies.lock().unwrap().insert(rid, tx);
        let _ = self.tx.send(Event::Submit {
            rid,
            op,
            policy: Policy::Client,
            tag,
        });
        rx
    }

    pub fn control(&self, req: Control) -> oneshot::Receiver<Result<ControlOk, String>> {
        let (tx, rx) = oneshot::channel();
        if self.shared.swallow_lock_idle && matches!(req, Control::LockIdle { .. }) {
            self.shared.swallowed.lock().unwrap().push(tx);
            return rx;
        }
        let op = OpId(self.shared.next_control.fetch_add(1, Ordering::SeqCst));
        self.shared.controls.lock().unwrap().insert(op, tx);
        let _ = self.tx.send(Event::Control { op, req });
        rx
    }

    pub fn view(&self) -> CoreView {
        self.shared.view.lock().unwrap().clone()
    }

    /// The node's counters over all its incarnations (`CoreView::stats` are the
    /// running one's).
    pub fn stats(&self) -> Stats {
        super::check::add_incarnation(
            &self.shared.stats_before.lock().unwrap(),
            &self.view().stats,
        )
    }

    /// Plan 30 §M10: report the node's epoch state to its core.
    pub fn report_epoch(&self) {
        let req = self.shared.epoch.lock().unwrap().control();
        drop(self.control(req));
    }

    /// Fail-stop. In-flight S3 requests still land (their tasks hold the
    /// store), exactly like a killed process's outstanding PUTs.
    pub fn crash(&self, bus: &Bus) {
        self.shared.alive.store(false, Ordering::SeqCst);
        self.oracles.epoch_holds.lock().unwrap().remove(&self.id);
        self.oracles.note_left(self.id);
        self.shared.lane_wake.notify_one();
        bus.detach(self.id);
        self.task.abort();
        // Dropping a sender wakes the waiting task, and the wake order is the
        // order the tasks then run in (and draw from the shared bus RNG). The
        // maps are BTreeMaps, so the drained senders start in key order;
        // they are then shuffled by an RNG of their own, derived from the run
        // seed, the node and its incarnation. The order is the same on every
        // run of a seed (not a per-process random hash order) and differs
        // across seeds, so a sweep covers both "older call resubmits first"
        // and "newer call resubmits first". Not the bus RNG: its draw stream
        // stays as it was.
        let incarnation = u64::from(self.shared.incarnation.load(Ordering::SeqCst));
        let mut rng = StdRng::seed_from_u64(
            self.shared.seed ^ (self.id << 40) ^ (incarnation << 8) ^ 0x0c4a_54ed,
        );
        let mut replies: Vec<_> = std::mem::take(&mut *self.shared.replies.lock().unwrap())
            .into_values()
            .collect();
        replies.shuffle(&mut rng);
        // A `Vec` drops its elements front to back: the shuffled order.
        drop(replies);
        let mut controls: Vec<_> = std::mem::take(&mut *self.shared.controls.lock().unwrap())
            .into_values()
            .collect();
        controls.shuffle(&mut rng);
        drop(controls);
    }

    /// A stopped process whose timers keep running: events queue up and
    /// are handled, late, once the pause ends.
    pub fn pause_until(&self, until: tokio::time::Instant) {
        self.oracles.reach.stopped_for(
            self.id,
            until
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis() as u64,
        );
        // A pause in progress goes on from where it began and ends at the
        // later of the two ends (a suspend or a second pause inside it does
        // not restart it): a stopped process cannot ack an epoch proposal
        // (`epochs::try_form` takes a node paused for more than 100 ms to
        // ack nothing), which a reset `paused_since` made it do.
        let now = tokio::time::Instant::now();
        let mut paused_until = self.shared.paused_until.lock().unwrap();
        let in_progress = paused_until.is_some_and(|old| now < old);
        *paused_until = Some(match *paused_until {
            Some(old) if in_progress => old.max(until),
            _ => until,
        });
        if !in_progress {
            *self.shared.paused_since.lock().unwrap() = Some(now);
        }
    }

    /// Plan 43 C7b (review of spec commit 7): a suspended host. As a pause
    /// for the event loop, and no thread of the node runs either: its lock
    /// clients stand still until it resumes ([`Self::suspended`]), where a
    /// stopped process's would have run on with their clocks.
    pub fn suspend_until(&self, until: tokio::time::Instant) {
        self.pause_until(until);
        *self.shared.suspended_until.lock().unwrap() = Some(until);
    }

    /// Whether the node's host is suspended now ([`Self::suspend_until`]).
    pub fn suspended(&self) -> bool {
        self.shared
            .suspended_until
            .lock()
            .unwrap()
            .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    /// Whether a stalled step holds this node's driver now
    /// (`Shared::busy_since`).
    pub fn stalled(&self) -> bool {
        self.shared.busy_since.load(Ordering::SeqCst) != 0
    }

    /// Whether a pause holds this node's event loop now (its view is the
    /// one from before the pause, and it handles nothing).
    pub fn paused(&self) -> bool {
        self.shared
            .paused_until
            .lock()
            .unwrap()
            .is_some_and(|until| tokio::time::Instant::now() < until)
    }

    /// Plan 43 C7a: this node's core holds a takeover floor that has not
    /// ended on its wait clock (as of its last event).
    pub fn in_takeover_floor(&self) -> bool {
        let floor = self.shared.floor_seen.load(Ordering::SeqCst);
        floor != 0 && floor > self.clock.wait().0
    }

    /// F1 (`StallStep`): see `Shared::stall_next`.
    pub fn stall_next_step(&self, for_ms: u64) {
        *self.shared.stall_next.lock().unwrap() = Some(for_ms);
    }

    /// Plan 46 M0.3 (`StallStep` with an `after_event`): the step after the
    /// next event of `kind` stalls `for_ms`.
    pub fn stall_step_after(&self, kind: EventKind, for_ms: u64) {
        *self.shared.stall_after.lock().unwrap() = Some((kind, for_ms));
    }

    /// F1 (`WriterLockHold`): see `Shared::hold_next`.
    pub fn hold_next_tagged_write(&self, core_ms: u64, write_ms: u64) {
        *self.shared.hold_next.lock().unwrap() = Some((core_ms, write_ms));
    }

    /// ADR-47 (`FaultKind::CutOnAnswer`): see `Shared::cut_on_answer`.
    pub fn cut_on_answer(&self, peer: NodeId, for_ms: u64, inbox_ever_only: bool) {
        *self.shared.cut_on_answer.lock().unwrap() =
            Some((peer, for_ms, HashSet::new(), inbox_ever_only));
    }

    /// R2 (`FaultKind::DarkOnAnswer`): see [`DarkArm`].
    pub fn dark_on_answer(&self, arm: DarkArm) {
        *self.shared.dark_on_answer.lock().unwrap() = Some(arm);
    }

    /// R2: disarm what [`Self::dark_on_answer`] armed.
    pub fn dark_on_answer_off(&self) {
        *self.shared.dark_on_answer.lock().unwrap() = None;
    }

    /// ADR-87 (`FaultKind::LoseAfterPeerExec`): see [`LoseArm`].
    pub fn lose_after_peer_exec(&self, arm: LoseArm) {
        *self.shared.lose_after_peer_exec.lock().unwrap() = Some(arm);
    }

    /// ADR-87: disarm what [`Self::lose_after_peer_exec`] armed.
    pub fn lose_after_peer_exec_off(&self) {
        *self.shared.lose_after_peer_exec.lock().unwrap() = None;
    }

    /// F1 (`DelegateWriteHold`): the next tagged write this delegate
    /// executes on its fast path is held inside its transaction for
    /// `write_ms` (unless a writer lets it commit first), and the node is
    /// cut from `root` for `partition_ms` once it is.
    pub fn hold_next_delegate_write(&self, root: NodeId, partition_ms: u64, write_ms: u64) {
        *self.shared.hold_partition.lock().unwrap() = Some((root, partition_ms));
        *self.shared.hold_next.lock().unwrap() = Some((0, write_ms));
    }

    /// `FaultKind::RuntimeLag`: hold the node's runtime up until
    /// `until`, and leave what peers send it unstamped until
    /// `peers_until`.
    pub fn runtime_lag(&self, until: tokio::time::Instant, peers_until: tokio::time::Instant) {
        self.oracles.reach.stopped_for(
            self.id,
            until
                .saturating_duration_since(tokio::time::Instant::now())
                .as_millis() as u64,
        );
        *self.shared.lag.lock().unwrap() = Some((until, peers_until));
        *self.shared.lag_since.lock().unwrap() = Some(tokio::time::Instant::now());
    }

    /// Paused, and since at least `d` ago.
    pub fn paused_for(&self, d: std::time::Duration) -> bool {
        self.paused()
            && self
                .shared
                .paused_since
                .lock()
                .unwrap()
                .is_some_and(|since| since + d <= tokio::time::Instant::now())
    }
}

struct Driver {
    id: NodeId,
    meta: Arc<Meta>,
    core: Core,
    store: Arc<dyn object_store::ObjectStore>,
    bucket: Arc<Bucket>,
    roster_refresh_ms: u64,
    roster_faults: (u64, u64),
    seed: u64,
    world: Arc<ChunkWorld>,
    bus: Arc<Bus>,
    clock: Clock,
    /// The `Now` the core was last stepped with: the anchor of the
    /// relative timers the step arms (`Action::SetTimer { after_ms }` counts
    /// from the reading, not from the dispatch: a step that waited between
    /// its clock read and its actions, `StallStep`, still fires its timers
    /// when the reading says).
    step_now: constellation_authority::Now,
    /// Events handled so far: the roll of an injected journal read fault.
    fault_tick: u64,
    journal_read_fault_ppm: u32,
    tx: mpsc::UnboundedSender<Event>,
    rx: mpsc::UnboundedReceiver<Event>,
    /// The daemon's urgent lane, as far as the delegation renewal lane
    /// uses it: its registrations are taken ahead of everything queued
    /// ([`Driver::next_event`]).
    urgent_rx: mpsc::UnboundedReceiver<Event>,
    shared: Arc<Shared>,
    rolled_back_seen: (u64, u64, u64),
    /// `(journal tip, journal length)` when `Shared::journaled_refusals`
    /// was last taken.
    journal_seen: Option<(u64, u64)>,
    /// The journal rows carrying a `Refused`, by seq, as of `journal_seen`
    /// (`Driver::note_journaled_refusals`).
    refusal_rows: BTreeMap<u64, Rid>,
    timers: HashSet<constellation_authority::TimerId>,
    /// What each pending timer is for (the watchdog's histogram names
    /// the kind, not just "Timer").
    timer_kinds: HashMap<constellation_authority::TimerId, constellation_authority::TimerKind>,
    /// Mount-time bootstrap (`shipper::bootstrap`): the replica tails to
    /// head before any client op is admitted. Submits arriving meanwhile
    /// wait here.
    bootstrap: Option<OpId>,
    deferred: Vec<Event>,
    /// Events this driver has handled, for `panic_after_events`.
    events_handled: u64,
    /// The simulation's (paused runtime) time of the last event, and how many
    /// events in a row were handled at it (`EVENTS_PER_INSTANT_BOUND`). Not a
    /// node's own clock: a stepped or suspended one may stand still for good
    /// reason.
    same_instant: (Option<tokio::time::Instant>, u64),
    panic_after_events: Option<u64>,
    fast_path: super::run::FastPath,
    /// F1: the fast-path write held behind the slow writer, if any.
    held: Option<HeldWrite>,
    /// The last pause this driver sat out, `(start, end)` in simulated ms: a
    /// stopped process processes nothing (a held write whose commit returned
    /// meanwhile is excused from `held_processed_late` for it).
    last_pause_ms: Option<(u64, u64)>,
    /// Plan 43 C2d: the delegate's fast-path writes that wait for their
    /// group (the engine's `wait_deleg_durable`), polled after every step.
    fast_waits: Vec<FastWait>,
    /// A runtime lag's aftermath ([`Driver::next_event`]): what goes
    /// next, before the queue; what peers sent, held until
    /// `peers_held_until`.
    ready: std::collections::VecDeque<Event>,
    held_peers: std::collections::VecDeque<Event>,
    peers_held_until: Option<tokio::time::Instant>,
    /// A runtime lag in progress: what arrived during it, and when it
    /// ends ([`Driver::finish_lag`]).
    lag_queue: Vec<Event>,
    lag_pending: Option<tokio::time::Instant>,
    /// The latest freeze of the lane thread handed to the core.
    freeze_handed: (i64, i64),
    /// This node's own lapse the core has not been told of yet
    /// (`Event::OwnLag`, wait clock): a pause (the daemon's lag probe,
    /// stopped with the process, is overdue when it resumes:
    /// `OffCore::lapse`), or a step stuck past the lag threshold (the
    /// daemon's `Driver::hand_lag` hands the driver's own long step).
    /// Handed before the next event.
    own_lapse: Option<(i64, i64)>,
    /// Plan 46 M0.3: the unsettled `EIO`s of this incarnation's core
    /// (`Stats::client_unsettled_eio`) already classified.
    unsettled_seen: u64,
    /// `Stats::settles_sent` as last seen (the S4 instrument's count of the
    /// settles sent while a release waited on read recalls).
    settles_seen: u64,
    /// `Stats::deleg_sticky_releases` as last seen.
    releases_seen: u64,
    /// `Stats::{settles_answered_at_cut, deleg_release_rowless_held,
    /// deleg_exec_in_cut}` as last seen (ADR-64's counters, summed over the
    /// run's incarnations in `Oracles`).
    cut_counters_seen: [u64; 7],
    /// W6: `Stats`' sealed-tail gate counters as last seen (summed over the
    /// run's incarnations in `Oracles::gate`).
    gate_seen: super::check::GateCounts,
    /// `Stats::deleg_deps_refused` already judged (the causal-cut oracle).
    deps_refused_seen: u64,
    /// The next journal seq to scan for a delegate's rows the root appended
    /// (`Oracles::appended`).
    deleg_rows_from: u64,
    /// The generations the last delegation table kept was taken at.
    deleg_sig: Mutex<GensSig>,
    /// Plan 46 M0.3: when each client-deadline timer was armed (true ms),
    /// and the timer the current step fires: the second deadline of an
    /// unsettled `EIO` was armed when its settle began.
    deadline_armed: HashMap<constellation_authority::TimerId, u64>,
    step_timer: Option<constellation_authority::TimerId>,
    /// `SimConfig::own_lapses_unreported`: no such lapse is handed.
    own_lapses_unreported: bool,
    /// After a lag, what the daemon's P2P handlers stamped meanwhile goes
    /// to the core before the timers ([`Driver::finish_lag`]).
    stamps_first: bool,
    /// `SimConfig::beats_credited`: the expiry margin a numbered beat's
    /// arrival stamp is credited with.
    credit_margin: Option<i64>,
    /// See `SimConfig::beats_lost_in_lag`.
    beats_lost_in_lag: bool,
    /// See `SimConfig::backup_acks_unpersisted`: and the highest epoch this
    /// node sealed whose copies it already lost.
    backup_acks_unpersisted: bool,
    unpersisted_through: u64,
    /// See `SimConfig::copies_lost_after_judged`: and how many of the
    /// oracle's judged answers this node has acted on.
    copies_lost_after_judged: bool,
    judged_lost: usize,
    /// Plan 43 C0: the oracles, and the rid behind each forwarded request
    /// this driver handed its core (`(requester, req)`), for I1 at the
    /// `MutateReply`'s emission.
    oracles: Arc<super::oracle::Oracles>,
    forwards: HashMap<(NodeId, OpId), Rid>,
    /// R2X (2.2): the peers' non-settle forwards in flight here whose rid
    /// this store had no outcome of when they arrived: rid -> `(requester,
    /// routed_gen)`. An entry leaves at its run (`Oracles::note_peer_exec`),
    /// when the store holds the outcome by another way, or when this node
    /// answers the forward with anything but `Accepted`.
    pending_peer_fwd: HashMap<Rid, (NodeId, u64)>,
    lose_candidate_acks: bool,
    lock_ask_again: bool,
    keeps_backups: bool,
    /// Since when this core has been `Core::backup_wanted_unlisted`.
    backup_gap_since: Option<constellation_authority::WaitMs>,
    /// ADR-87 (`LoseAfterPeerExec`): the armed node ran a forward of its
    /// peer in this step (the rid): `dispatch` drops its stream frames.
    lose_pending: Option<Rid>,
    /// ADR-87: the step ran, the node is lost: it handles nothing more
    /// until the fault's task crashes it.
    lost: bool,
    /// The journal tip the row-version oracle last judged (plan 46 M1.1
    /// step 3).
    versions_seen_tip: u64,
    versions_seen_retags: u64,
    rebuild_stub: bool,
    plant_ungated_fast_path: bool,
    plant_release_admits: bool,
    plant_claim_root_group_on_lone: bool,
}

/// A holder's stamps handed over after a lapse: `((holder, epoch), (clock,
/// sent, end))`.
type Stamped = ((NodeId, u64), (u64, i64, i64));

/// What the off-core heartbeat beats to: `(epoch, honour end, wait end,
/// guard (wait), targets)`: what the beat thread reads (the daemon's
/// `AliveTargets`, plan 43 C7-H1).
type Liveness = (u64, i64, i64, i64, Vec<NodeId>);

/// Plan 43 C2d: a delegate's fast-path write whose row waits for its group:
/// the engine thread sits in `wait_deleg_durable` for it; here the driver
/// polls the same watermark after every step.
struct FastWait {
    rid: Rid,
    op: MutateOp,
    tag: LockTag,
    outcome: MutateOutcome,
    gen: u64,
    idx: u64,
    class: constellation_meta::RowCommit,
    /// The engine's wait budget ends here: the op is then in doubt.
    deadline: tokio::time::Instant,
}

/// F1 in the simulation (`WriterLockHold`): a fast-path write that passed
/// its fencing-token check and waits for the store's writer lock behind a
/// slow writer. It runs `execute_tagged` on an OS thread of its own, parked
/// by `set_before_write_hook_for_tests` between that check and its
/// transaction, holding nothing; the driver goes on meanwhile and lets it
/// go at `release_at`, waiting for it to finish (so nothing else of the
/// simulation runs alongside its transaction: deterministic).
struct HeldWrite {
    rid: Rid,
    op: MutateOp,
    epoch: u64,
    /// A delegate's write (parked inside its transaction, `Shared::held_ctl`
    /// holds its go), and its generation.
    deleg: Option<u64>,
    /// A delegate's write: the class its row was journaled with (the one
    /// the core had published when the write was admitted), which its
    /// answer says and waits by.
    class: Option<constellation_meta::RowCommit>,
    /// A delegate's write: the class `Meta::finish_local` journaled its row
    /// with (`Meta::delegate_execute_admitted`: decided at the journaling,
    /// as the engine's fast path does), once its transaction is over.
    journaled: Arc<Mutex<Option<constellation_meta::RowCommit>>>,
    /// A delegate's write the store refused unwritten at its journaling
    /// (`MetaError::NotAdmitted`: the configuration changed since the core
    /// published its rule, or the generation ended): as the engine does, the
    /// op goes through the core.
    refused: Arc<AtomicBool>,
    tag: LockTag,
    shared: Arc<Shared>,
    release_at: tokio::time::Instant,
    go: Option<std::sync::mpsc::Sender<bool>>,
    phase: std::sync::mpsc::Receiver<HeldPhase>,
    thread: Option<std::thread::JoinHandle<()>>,
}

enum HeldPhase {
    /// Past the check before the op (or, a delegate's, pinned inside its
    /// transaction), waiting at the hook.
    Checked,
    /// The outcome, a delegate's stream index, and when its transaction
    /// was over (simulated ms).
    Done(MutateOutcome, Option<u64>, u64),
}

impl HeldWrite {
    /// Let it go (if a writer has not already) and wait for its outcome.
    fn finish(mut self) -> (MutateOutcome, Option<u64>, u64) {
        if let Some(go) = self.go.take() {
            let _ = go.send(true);
        }
        if self.deleg.is_some() {
            release_held_ctl(&self.shared, false);
        }
        let outcome = loop {
            match self.phase.recv() {
                Ok(HeldPhase::Done(o, idx, at)) => break (o, idx, at),
                Ok(HeldPhase::Checked) => continue,
                Err(_) => break (MutateOutcome::Errno(constellation_types::Code::Io), None, 0),
            }
        };
        if let Some(t) = self.thread.take() {
            t.join().expect("held write thread");
        }
        outcome
    }
}

impl Drop for HeldWrite {
    /// The node died with the write still waiting: it never runs.
    fn drop(&mut self) {
        if let Some(go) = self.go.take() {
            let _ = go.send(false);
        }
        if let Some(c) = self.shared.held_ctl.lock().unwrap().take() {
            let _ = c.go.send(false);
        }
        if self.deleg.is_some() {
            self.shared.held_committed_at.lock().unwrap().take();
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn outcome_of(
    r: Result<Vec<constellation_meta::LogRecord>, constellation_meta::MetaError>,
    epoch: u64,
) -> MutateOutcome {
    match r {
        Ok(records) => MutateOutcome::Accepted { epoch, records },
        Err(constellation_meta::MetaError::Conflict) => MutateOutcome::Conflict { manifest: None },
        Err(constellation_meta::MetaError::LockLapsed) => MutateOutcome::LockLapsed,
        Err(e) => MutateOutcome::Errno(e.code()),
    }
}

/// What a peer sent (the P2P receive path, which a runtime lag holds up
/// longest), as opposed to the node's own timers and IO completions.
fn from_a_peer(event: &Event) -> bool {
    matches!(event, Event::Peer { .. } | Event::HolderAlive { .. })
}

/// A beat of the holder's off-core heartbeat (numbered; an unnumbered one
/// is the driver's own hand-over of an arrival stamp).
fn is_numbered_beat(event: &Event) -> bool {
    matches!(event, Event::HolderAlive { seq, .. } if *seq != 0)
}

/// The off-core heartbeat (`holder_alive_loop` in the daemon): every
/// beat interval, while the node is alive, not stopped (`pause_until`:
/// the whole process) and holding an unexpired lease, a numbered beat to
/// each of its liveness targets. `on_runtime`: a task of the node's
/// runtime, as it was, held up by a runtime lag like everything else;
/// otherwise its own thread, which a runtime lag does not touch.
async fn beat_loop(
    id: NodeId,
    shared: Arc<Shared>,
    bus: Arc<Bus>,
    clock: Clock,
    every_ms: u64,
    on_runtime: bool,
) {
    let mut seq = 0u64;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(every_ms)).await;
        if !shared.alive.load(Ordering::SeqCst) {
            return;
        }
        let now = tokio::time::Instant::now();
        if shared
            .paused_until
            .lock()
            .unwrap()
            .is_some_and(|until| now < until)
        {
            continue;
        }
        if on_runtime {
            let lag = *shared.lag.lock().unwrap();
            if let Some((until, _)) = lag {
                if now < until {
                    // The task wakes when the runtime gets to it: once,
                    // at the lag's end, not once per missed interval.
                    tokio::time::sleep_until(until).await;
                    continue;
                }
            }
        }
        let Some((epoch, until_honour, until_wait, guard, targets)) =
            shared.liveness.lock().unwrap().clone()
        else {
            continue;
        };
        // One reading per beat (plan 43 C7-H1, R7): the send stamp, the
        // lease's end and the guard are all of this node's wait clock, with
        // its id; the beats stop at the honour end.
        let now = clock.now();
        if now.honour.0 >= until_honour {
            continue;
        }
        seq += 1;
        for to in targets {
            bus.send_beat(
                (id, to),
                epoch,
                seq,
                super::bus::BeatStamps {
                    clock: clock.id(),
                    sent: constellation_authority::beat_sent_ms(now),
                    holder_expires: until_wait,
                    guard,
                    echo: now.wait.0,
                },
            );
        }
    }
}

/// The lane's facts in the simulation: the certificate cell the node's core
/// publishes, and the live delegation flag of its replica.
struct SimLaneFacts {
    cell: Arc<constellation_authority::lane::LaneCell>,
    meta: Arc<Meta>,
}

impl constellation_authority::lane::LaneFacts for SimLaneFacts {
    fn view(&self) -> constellation_authority::lane::LockLaneView {
        self.cell.view()
    }
    fn delegations_any(&self) -> bool {
        self.meta.delegations_any()
    }
}

/// What the lane asked for: its renewals go out on the bus, and what it did
/// reaches the core on the urgent lane (the daemon's `lock_lane`).
fn apply_lane_actions(
    shared: &Arc<Shared>,
    bus: &Arc<Bus>,
    clock: &Clock,
    id: NodeId,
    actions: Vec<constellation_authority::lane::LaneAction>,
) {
    use constellation_authority::lane::LaneAction;
    for a in actions {
        match a {
            LaneAction::Send { to, req, entries } => {
                bus.send(
                    id,
                    to,
                    // Stamped as it is sent, as the daemon's lane transport
                    // does (plan 43 C7b, row 29).
                    PeerMsg::LockRenew {
                        req: OpId(req),
                        entries,
                        sent: clock.now().honour,
                        clock: clock.id(),
                    },
                );
            }
            LaneAction::OwnRenewed { renewed } => {
                let _ = shared.urgent.send(Event::LaneOwn { renewed });
            }
            LaneAction::Renewed {
                from,
                sent,
                results,
            } => {
                let _ = shared.urgent.send(Event::LaneRenewed {
                    from,
                    sent,
                    results,
                });
            }
            LaneAction::Unanswered { to } => {
                let _ = shared.urgent.send(Event::LaneUnanswered { to });
            }
            // (Performed by the lane's loop, which owns the read.)
            LaneAction::Probe(_) => {}
        }
    }
}

/// The lock renewal lane's task (the daemon's `lock_lane::LockLane`): its
/// own task, which a step stuck in the store (`StallStep`) does not hold
/// up. Every `every_ms` of this node's own time, while the process is not
/// stopped, it asks `RenewLane` for the renewals that are due, with how
/// long the driver has been stuck (`Shared::busy_since`, set while a
/// stalled step waits). A request it hears no answer to for
/// `timeout_ms` is given up on (a late answer still counts).
#[allow(clippy::too_many_arguments)]
async fn lock_lane_loop(
    kind: super::run::LaneLoopKind,
    id: NodeId,
    shared: Arc<Shared>,
    bus: Arc<Bus>,
    clock: Clock,
    meta: Arc<Meta>,
    cell: Arc<constellation_authority::lane::LaneCell>,
    every_ms: u64,
    timeout_ms: u64,
    root: Arc<RootCtx>,
) {
    use constellation_authority::lane::LaneEvent;
    use constellation_authority::lane::{LaneFacts, LaneLoop, LaneSleep};
    let sleeping = kind == super::run::LaneLoopKind::Sleeping;
    let facts = SimLaneFacts { cell, meta };
    let mut lp = LaneLoop::new(every_ms as i64);
    let mut first = true;
    loop {
        if sleeping {
            // The daemon's loop: the first pass is at once, then sleep as
            // `LaneLoop::plan_sleep` says. (A crash wakes it.)
            lp.awake(facts.meta.locks());
            if !first {
                let sleep = {
                    let lane = shared.lane.lock().unwrap();
                    let now = clock.now();
                    let stale = facts.view().forward_timeout_ms as i64;
                    lp.plan_sleep(&lane, now, clock.now().honour, stale, facts.meta.locks())
                };
                match sleep {
                    LaneSleep::Forever => shared.lane_wake.notified().await,
                    LaneSleep::For(ms) => {
                        tokio::select! {
                            biased;
                            _ = shared.lane_wake.notified() => {}
                            _ = tokio::time::sleep(std::time::Duration::from_millis(ms)) => {}
                        }
                    }
                }
            }
            first = false;
        } else {
            tokio::time::sleep(std::time::Duration::from_millis(every_ms)).await;
        }
        if !shared.alive.load(Ordering::SeqCst) {
            return;
        }
        if shared
            .paused_until
            .lock()
            .unwrap()
            .is_some_and(|until| tokio::time::Instant::now() < until)
        {
            // A stopped process looks at nothing; look again soon.
            if sleeping {
                tokio::time::sleep(std::time::Duration::from_millis(every_ms)).await;
            }
            continue;
        }
        let now = clock.now();
        if sleeping && !lp.look_due(now, facts.meta.locks()) {
            continue;
        }
        let busy = shared.busy_since.load(Ordering::SeqCst);
        let stuck_ms = if busy != 0 { now.wait.0 - busy } else { 0 };
        let actions = shared.lane.lock().unwrap().handle(
            now,
            LaneEvent::Tick { stuck_ms },
            facts.meta.locks(),
            &facts,
        );
        // `AUTHORITY_SIM_LANE_DEBUG=1`: what each tick of the lock lane did.
        if std::env::var_os("AUTHORITY_SIM_LANE_DEBUG").is_some() {
            let st = shared.lane.lock().unwrap().stats;
            if !actions.is_empty() || st.deferred != 0 || st.uncovered != 0 {
                eprintln!(
                    "lane n{id} t={} stuck={stuck_ms} held={} deferred={} uncovered={} {actions:?}",
                    now.wait.0,
                    facts.meta.locks().held_count(),
                    st.deferred,
                    st.uncovered
                );
            }
        }
        for a in &actions {
            if let constellation_authority::lane::LaneAction::OwnRenewed { renewed } = a {
                let v = facts.cell.view();
                note_probe_race(
                    &root,
                    v.epoch,
                    v.fast,
                    v.last_fresh,
                    v.window_ms,
                    now.honour,
                    *renewed as u64,
                );
            }
            // Plan 41 D3: the read of the lease object the own renewals wait
            // for, off the core.
            if let constellation_authority::lane::LaneAction::Probe(t) = a {
                let window = root.windows.lease_cert().map_or(1_500, |l| l.window_ms);
                spawn_root_probe(root.clone(), *t, window);
            }
            if let constellation_authority::lane::LaneAction::Send { req, .. } = a {
                let (shared, bus, clock, meta, cell, req) = (
                    shared.clone(),
                    bus.clone(),
                    clock.clone(),
                    facts.meta.clone(),
                    facts.cell.clone(),
                    *req,
                );
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(timeout_ms)).await;
                    let facts = SimLaneFacts { cell, meta };
                    let acts = shared.lane.lock().unwrap().handle(
                        clock.now(),
                        LaneEvent::Failed { req },
                        facts.meta.locks(),
                        &facts,
                    );
                    apply_lane_actions(&shared, &bus, &clock, id, acts);
                });
            }
        }
        apply_lane_actions(&shared, &bus, &clock, id, actions);
    }
}

/// The off-core delegation renewal lane (`DelegLane` in the daemon's
/// `holder_alive_loop`): every beat interval, while the node is alive and
/// not stopped as a process (`pause_until`), if its driver has been stuck
/// in a step for `DELEG_LANE_STUCK_MS` and not past the hung bound, the
/// renewals that are due ([`constellation_authority::deleg_lane::due`],
/// from the certificates its core published after its last event) are
/// registered with the core on the urgent lane and sent to the root over
/// the bus. Only a `StallStep` is a stuck step here. Its own thread: a
/// runtime lag does not hold it up.
async fn deleg_lane_loop(
    id: NodeId,
    shared: Arc<Shared>,
    bus: Arc<Bus>,
    clock: Clock,
    every_ms: u64,
) {
    use constellation_authority::deleg_lane::{due, with_granted_ttl, FREEZE_MIN_MS, LANE_REQ_BIT};
    let mut seq = 0u64;
    let mut sent: HashMap<(u64, u64), constellation_authority::HonourMs> = HashMap::new();
    // When the previous tick expected this one (tokio's clock).
    let mut due_at: Option<tokio::time::Instant> = None;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(every_ms)).await;
        if !shared.alive.load(Ordering::SeqCst) {
            return;
        }
        if shared
            .paused_until
            .lock()
            .unwrap()
            .is_some_and(|until| tokio::time::Instant::now() < until)
        {
            continue;
        }
        let woke = tokio::time::Instant::now();
        let now = clock.now();
        // This tick ran; if it ran late, the process was frozen meanwhile.
        // Measured on the runtime's monotonic clock, as the daemon's
        // heartbeat thread does (`holder_alive_loop`): a wall step between
        // two ticks would invent or hide a freeze (plan 43 C7-H1).
        if let Some(due) = due_at {
            let late = woke.saturating_duration_since(due).as_millis() as i64;
            if late >= FREEZE_MIN_MS {
                shared.beat_freeze.store(
                    constellation_authority::deleg_lane::pack_freeze(now.wait.0 - late, late),
                    Ordering::SeqCst,
                );
            }
        }
        due_at = Some(woke + std::time::Duration::from_millis(every_ms));
        shared
            .beat_due
            .store(now.wait.0 + every_ms as i64, Ordering::SeqCst);
        let busy = shared.busy_since.load(Ordering::SeqCst);
        let stuck_ms = if busy != 0 { now.wait.0 - busy } else { 0 };
        let mut certs = shared.deleg_certs.lock().unwrap().clone();
        for c in certs.iter_mut() {
            if let Some((from, ttl)) = shared.granted_ttl.lock().unwrap().get(&(c.gen, c.round)) {
                if *from == c.root {
                    *c = with_granted_ttl(c, *ttl);
                }
            }
        }
        sent.retain(|k, _| certs.iter().any(|c| (c.gen, c.round) == *k));
        for c in due(&certs, now.honour, stuck_ms, SIM_HOLDER_STALL_MS, &sent) {
            seq += 1;
            let req = OpId(LANE_REQ_BIT | seq);
            if shared
                .urgent
                .send(Event::DelegRenewSentOffCore {
                    gen: c.gen,
                    round: c.round,
                    to: c.root,
                    req,
                    sent: now.honour,
                })
                .is_err()
            {
                return;
            }
            sent.insert((c.gen, c.round), now.honour);
            bus.send(
                id,
                c.root,
                PeerMsg::DelegRenewOffCore {
                    req,
                    gen: c.gen,
                    round: c.round,
                },
            );
        }
    }
}

/// What the root's off-core answerer (the bus tap) needs: the daemon's
/// `OffCore` and `P2pBridge::root_answer_off_core` in the simulation.
struct RootCtx {
    id: NodeId,
    shared: Arc<Shared>,
    windows: Arc<constellation_authority::core::DelegWindows>,
    probe: Arc<constellation_authority::root_probe::RootProbe>,
    /// Weak: see the tap in `NodeHandle::spawn`.
    bus: std::sync::Weak<Bus>,
    clock: Clock,
    /// Weak, like the bus: the bucket's lease hook reaches the bus, whose taps
    /// hold this context.
    bucket: std::sync::Weak<Bucket>,
    /// Plan 41 D3 is modelled (`SimConfig::deleg_root_probe`).
    probing: bool,
    mutant: super::run::ProbeMutant,
    probe_reads: super::store::SlowReads,
}

/// Answer delegate `from`'s renewal of `gen` off this root's stuck core, if
/// the rules allow ([`constellation_authority::deleg_lane::answer_root_or_probe`]):
/// a renewal refused only for stale liveness asks for a read of the lease
/// object, and is decided once more when the read ends (`allow_probe: false`).
fn answer_deleg_renewal(
    ctx: &Arc<RootCtx>,
    from: NodeId,
    req: OpId,
    gen: u64,
    round: u64,
    allow_probe: bool,
) {
    use constellation_authority::deleg_lane::{answer_root, answer_root_or_probe, RootAnswer};
    let Some(bus) = ctx.bus.upgrade() else {
        return;
    };
    let now = ctx.clock.now();
    let busy = ctx.shared.busy_since.load(Ordering::SeqCst);
    let stuck_ms = if busy != 0 { now.wait.0 - busy } else { 0 };
    if stuck_ms < constellation_authority::deleg_lane::DELEG_LANE_STUCK_MIN_MS {
        return;
    }
    let answer = if allow_probe && ctx.probing {
        // Weak: the waiter is stored in the probe the context holds; an
        // unfinished read at the end of a run must not keep both alive.
        let again = Arc::downgrade(ctx);
        answer_root_or_probe(
            &ctx.windows,
            &ctx.probe,
            stuck_ms,
            SIM_HOLDER_STALL_MS,
            from,
            gen,
            now,
            move || {
                Box::new(move || {
                    if let Some(ctx) = again.upgrade() {
                        answer_deleg_renewal(&ctx, from, req, gen, round, false);
                    }
                })
            },
        )
    } else {
        match answer_root(&ctx.windows, stuck_ms, SIM_HOLDER_STALL_MS, from, gen, now) {
            Ok(ttl) => RootAnswer::Granted(ttl),
            Err(r) => RootAnswer::Declined(r),
        }
    };
    match answer {
        RootAnswer::Granted(ttl_ms) => {
            if let Some(l) = ctx.windows.lease_cert() {
                note_probe_race(
                    ctx,
                    l.epoch,
                    l.fast,
                    l.last_s3_fresh,
                    l.window_ms,
                    now.honour,
                    1,
                );
            }
            let _ = ctx
                .shared
                .urgent
                .send(Event::DelegRenewAnsweredOffCore { gen, from, ttl_ms });
            bus.send(
                ctx.id,
                from,
                PeerMsg::DelegRenewedOffCore {
                    req,
                    gen,
                    round,
                    ttl_ms,
                    arrived: None,
                },
            );
        }
        RootAnswer::Probe(ticket) => {
            let window = ctx.windows.lease_cert().map_or(1_500, |l| l.window_ms);
            spawn_root_probe(ctx.clone(), ticket, window);
        }
        RootAnswer::Wait | RootAnswer::Declined(_) => {}
    }
}

/// Plan 41 D3 review: count `answers` that a lane decided at `at` on the
/// root's own proof of liveness (the core's last one, `last_fresh`, is stale
/// at `at`, so the answer rests on the read) while the lease object in the
/// bucket already names another holder or epoch than the certificate's: the
/// read the proof stands on was served before the successor's CAS and the
/// answer is decided after it. The send-time dating of the proof is what
/// keeps such an answer inside the successor's quarantine.
fn note_probe_race(
    ctx: &RootCtx,
    epoch: u64,
    fast: bool,
    last_fresh: constellation_authority::HonourMs,
    window_ms: i64,
    at: constellation_authority::HonourMs,
    answers: u64,
) {
    if !ctx.probing
        || !fast
        || constellation_authority::core::liveness_fresh(fast, at, last_fresh, window_ms)
    {
        return;
    }
    let Some(bucket) = ctx.bucket.upgrade() else {
        return;
    };
    let lease = bucket.peek_lease();
    let successor = lease.is_none_or(|l| l.holder != ctx.id || l.epoch != epoch);
    if successor {
        bucket.probe_races.fetch_add(answers, Ordering::Relaxed);
        // The oracle: a proof dated at its read's send is good for one window
        // from it, and the read was served before the takeover, so no
        // answer resting on it is decided a window after the takeover.
        if let Some(since) = bucket.since_takeover(ctx.id, epoch) {
            if since >= std::time::Duration::from_millis(window_ms.max(0) as u64) {
                bucket.probe_late.lock().unwrap().push(format!(
                    "n{}: {answers} lane answer(s) decided {} ms after the takeover of its epoch \
                     {epoch}, on a proof of liveness good for {window_ms} ms from a read sent \
                     before it",
                    ctx.id,
                    since.as_millis()
                ));
            }
        }
    }
}

/// The root's off-core read of its lease object (the daemon's
/// `OffCore::spawn_root_probe`): judged by the sans-IO rule, reported to the
/// core on the urgent lane, then the renewals that waited for it are decided
/// again.
fn spawn_root_probe(
    ctx: Arc<RootCtx>,
    ticket: constellation_authority::root_probe::Ticket,
    window_ms: i64,
) {
    use constellation_authority::root_probe::{judge, probe_stagger_ms, LeaseRead, Verdict};
    // The daemon's `OffCore::spawn_root_probe`: the next read follows a
    // stagger after this one while renewals wait (`RootProbe::follow_up`).
    let follow = ctx.clone();
    tokio::spawn(async move {
        let stagger = probe_stagger_ms(window_ms).max(1) as u64;
        tokio::time::sleep(std::time::Duration::from_millis(stagger)).await;
        if !follow.shared.alive.load(Ordering::SeqCst) {
            return;
        }
        let now = follow.clock.now();
        let busy = follow.shared.busy_since.load(Ordering::SeqCst);
        let stuck_ms = if busy != 0 { now.wait.0 - busy } else { 0 };
        if let Some(next) = follow.probe.follow_up(
            now.honour,
            ticket.epoch,
            window_ms,
            stuck_ms,
            SIM_HOLDER_STALL_MS,
        ) {
            spawn_root_probe(follow, next, window_ms);
        }
    });
    tokio::spawn(async move {
        let Some(bucket) = ctx.bucket.upgrade() else {
            return;
        };
        let leases = LeaseStore::new(
            bucket.probe_handle(ctx.id, ctx.probe_reads),
            "p0",
            LeaseMode::Cas,
        );
        let read = match tokio::time::timeout(
            std::time::Duration::from_millis(window_ms.max(1) as u64),
            leases.get(),
        )
        .await
        {
            Ok(Ok(Some((lease, _)))) => LeaseRead::of(&lease),
            Ok(Ok(None)) => LeaseRead::Absent,
            _ => LeaseRead::Failed,
        };
        let mut verdict = judge(read, ctx.id, ticket.epoch);
        // What the probe records; the core is told the true send below.
        let mut proof_ticket = ticket;
        match ctx.mutant {
            super::run::ProbeMutant::None => {}
            // A read that shows a successor, or fails, counts as a proof.
            super::run::ProbeMutant::IgnoresVerdict => verdict = Verdict::Live,
            // The proof is dated when the response arrived, not when the
            // request left.
            super::run::ProbeMutant::DatedAtReturn => {
                proof_ticket = ticket.dated(ctx.clock.now().honour);
            }
        }
        if !ctx.shared.alive.load(Ordering::SeqCst) {
            return;
        }
        let waiters = ctx.probe.finish(proof_ticket, verdict);
        let _ = ctx.shared.urgent.send(Event::RootProbed {
            epoch: ticket.epoch,
            sent: ticket.sent,
            read,
        });
        for w in waiters {
            w();
        }
    });
}

/// `holder_stall_ms()`'s default in the daemon: a driver stuck longer is
/// hung, not slow (`CONSTELLATION_HOLDER_STALL_MS`).
const SIM_HOLDER_STALL_MS: i64 = 15_000;

/// `Node::audit_echo_bounds`: what the readings' rounding and the rate
/// budget may take of the margin, ms.
const ECHO_AUDIT_ROUNDING_MS: i64 = 20;

/// Whether the node's last pause (`from`, `to` in simulated ms) excuses a
/// forced commit processed later than it landed: only when it landed inside
/// the pause.
pub(crate) fn pause_excuses(pause: Option<(u64, u64)>, landed_at: u64) -> bool {
    pause.is_some_and(|(from, to)| from <= landed_at && landed_at <= to)
}

impl Driver {
    async fn run(mut self) {
        let now = self.clock.now();
        let mut out = Vec::new();
        self.step_now = now;
        self.core.start(now, &*self.meta, &mut out);
        self.dispatch(out);
        let bootstrap = OpId(u64::MAX);
        self.bootstrap = Some(bootstrap);
        self.step_now = now;
        let out = self.core_handle(
            now,
            Event::Control {
                op: bootstrap,
                req: Control::TailToHead,
            },
        );
        self.dispatch(out);
        // Plan 30 §M10: a restarted member reports its persisted epoch.
        let epoch = self.shared.epoch.lock().unwrap().clone();
        if epoch.open || epoch.flushing {
            self.step_now = now;
            let out = self.core_handle(
                now,
                Event::Control {
                    op: OpId(self.shared.next_control.fetch_add(1, Ordering::SeqCst)),
                    req: epoch.control(),
                },
            );
            self.dispatch(out);
        }
        self.refresh_view();
        // The driver's directory: the roster and the peer links, refreshed
        // on a ticker like the daemon's registry poll and `probe_all`.
        {
            let (tx, bus, id) = (self.tx.clone(), self.bus.clone(), self.id);
            let p2p = self.core.config().p2p;
            let (roster_refresh_ms, bucket) = (self.roster_refresh_ms, self.bucket.clone());
            let (roster_faults, seed) = (self.roster_faults, self.seed);
            let clock = self.clock.clone();
            let shared = self.shared.clone();
            tokio::spawn(async move {
                let mut roster_read: Option<constellation_authority::WaitMs> = None;
                let (mut read_no, mut held_read): (u64, Option<Event>) = (0, None);
                // Plan 30 §M9: since when each link has been up without a
                // break (the directory's `since`).
                let mut up_since: HashMap<NodeId, constellation_authority::WaitMs> = HashMap::new();
                loop {
                    // A suspended host runs no thread (`suspend_until`): the
                    // ticker stands still until it resumes. Its clock reads
                    // straddled the suspend, each 500 ms of it counted by
                    // HONOUR as a suspend of its own with a second's pad: a
                    // 1.5 s suspend left the holder's honour clock 5 s ahead
                    // and its lease lapsed in its own eyes (`flex-backup`
                    // seed 60).
                    let suspended = *shared.suspended_until.lock().unwrap();
                    if let Some(until) = suspended.filter(|u| tokio::time::Instant::now() < *u) {
                        tokio::time::sleep_until(until).await;
                        continue;
                    }
                    let nodes = bus.nodes();
                    let at = clock.now().wait;
                    let due = roster_refresh_ms == 0
                        || roster_read.is_none_or(|r| at.since(r) >= roster_refresh_ms as i64);
                    // The refresh reads S3: it fails while this node is cut
                    // (the first read, before the claim, is a mount's).
                    if due
                        && (roster_refresh_ms == 0 || roster_read.is_none() || !bucket.is_cut(id))
                    {
                        roster_read = Some(at);
                        read_no += 1;
                        // ADR-50: a read that goes wrong (`roster_faults`):
                        // one member dropped and the read said incomplete,
                        // or the read held back and delivered after the next.
                        let roll = |salt: u64| -> u64 {
                            let mut x = seed ^ (id << 32) ^ (read_no << 8) ^ salt;
                            x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
                            x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                            x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                            (x ^ (x >> 31)) % 100
                        };
                        let (mut listed, mut complete) = (nodes.clone(), true);
                        if roll(1) < roster_faults.0 && listed.len() > 1 {
                            let victim = (roll(2) as usize) % listed.len();
                            listed.remove(victim);
                            complete = false;
                        }
                        let read = Event::Roster {
                            seq: shared.roster_seq.fetch_add(1, Ordering::SeqCst) + 1,
                            write_eligible: listed,
                            read_only: Vec::new(),
                            replaced: Vec::new(),
                            complete,
                            lapses: shared.lapses_handed.load(Ordering::SeqCst),
                            issued: at,
                        };
                        let mut batch = Vec::new();
                        if held_read.is_none() && roll(3) < roster_faults.1 {
                            held_read = Some(read);
                        } else {
                            batch.push(read);
                            batch.extend(held_read.take());
                        }
                        for event in batch {
                            if tx.send(event).is_err() {
                                return;
                            }
                        }
                    }
                    // Before the snapshot, never after: a lapse handed while
                    // it is taken is then not counted as seen by it.
                    let lapses = shared.lapses_handed.load(Ordering::SeqCst);
                    let now = clock.now();
                    // With P2P off the directory is empty (`Peers::disabled`).
                    let links: Vec<PeerLink> = nodes
                        .into_iter()
                        .filter(|n| *n != id && p2p)
                        .map(|n| {
                            let connected = bus.linked(id, n);
                            let since = if connected {
                                Some(*up_since.entry(n).or_insert(now.wait))
                            } else {
                                up_since.remove(&n);
                                None
                            };
                            PeerLink {
                                node: n,
                                connected,
                                last_seen: None,
                                rtt_ms: connected.then(|| bus.rtt(id, n)),
                                since,
                            }
                        })
                        .collect();
                    if tx
                        .send(Event::Peers {
                            registry_complete: true,
                            links,
                            lapses,
                        })
                        .is_err()
                    {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(PEERS_TICK_MS as u64))
                        .await;
                }
            });
        }
        loop {
            // F1: a held fast-path write goes on at its time, between
            // events (`HeldWrite`; `Driver::next_event` wakes for it).
            if self.lost {
                std::future::pending::<()>().await;
            }
            let Some(mut event) = self.next_event().await else {
                break;
            };
            // `AUTHORITY_SIM_JOURNAL_READ_FAULT`: before this event, the next
            // emptiness read of this node's journal may fail once (a
            // transient EIO), rolled from the seed, the node and the count.
            if self.journal_read_fault_ppm > 0 {
                self.fault_tick += 1;
                let mut x = self.seed ^ (self.id << 40) ^ self.fault_tick.rotate_left(17);
                x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
                x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
                if (x ^ (x >> 31)) % 1_000_000 < self.journal_read_fault_ppm as u64 {
                    self.meta.fail_journal_emptiness_reads_for_tests(1);
                }
            }
            if self.bootstrap.is_some() && matches!(event, Event::Submit { .. }) {
                self.deferred.push(event);
                continue;
            }
            let paused = *self.shared.paused_until.lock().unwrap();
            if let Some(until) = paused {
                if tokio::time::Instant::now() < until {
                    tokio::time::sleep_until(until).await;
                }
                *self.shared.paused_until.lock().unwrap() = None;
                // Stopped since the pause began, not since this event.
                let stopped_ms = self.shared.paused_since.lock().unwrap().map_or(0, |t| {
                    tokio::time::Instant::now()
                        .saturating_duration_since(t)
                        .as_millis() as i64
                });
                self.note_own_lapse(self.clock.now().wait.0 - stopped_ms);
                let end = self.clock.elapsed_ms();
                self.last_pause_ms = Some((end.saturating_sub(stopped_ms as u64), end));
            }
            let now = self.clock.now();
            // The daemon's `Driver::hand_lag`: this node's own lapse, before
            // the wake-up is handled (its silence watches and its backups'
            // acknowledgement timeouts discount it).
            if let Some((from, until)) = self.own_lapse.take() {
                self.shared.lapses_handed.fetch_add(1, Ordering::SeqCst);
                self.step_now = now;
                let actions = self.core_handle(
                    now,
                    Event::OwnLag {
                        from: constellation_authority::WaitMs(from),
                        until: constellation_authority::WaitMs(until),
                    },
                );
                self.dispatch(actions);
            }
            // The daemon's `Driver::hand_freeze`: a freeze of the lane thread
            // the driver sees as it wakes, before the thread has run again.
            for (from, until) in constellation_authority::deleg_lane::freezes(
                self.shared.beat_freeze.load(Ordering::SeqCst),
                self.shared.beat_due.load(Ordering::SeqCst),
                now.wait.0,
            ) {
                let (hf, hu) = self.freeze_handed;
                if from != hf || until > hu + 200 {
                    self.freeze_handed = (from, until);
                    // (A step like any other: `handle` may emit actions.)
                    self.step_now = now;
                    let actions = self.core_handle(
                        now,
                        Event::OwnFreeze {
                            from: constellation_authority::WaitMs(from),
                            until: constellation_authority::WaitMs(until),
                        },
                    );
                    self.dispatch(actions);
                }
            }
            // ADR-52: a stall armed for the step of an own client's `Submit`
            // is this step.
            {
                let mut armed = self.shared.stall_after.lock().unwrap();
                if let Some((kind, ms)) = *armed {
                    if kind.stalls_itself() && kind.matches(&event) {
                        *armed = None;
                        *self.shared.stall_next.lock().unwrap() = Some(ms);
                    }
                }
            }
            // F1 (`StallStep`): this step's `now` is taken; then it waits
            // (in the store, or stopped), and decides with that `now`.
            let stall = self.shared.stall_next.lock().unwrap().take();
            if let Some(ms) = stall {
                tracing::debug!(
                    node = self.id,
                    now = now.wall.0,
                    ms,
                    event = ?event,
                    "sim: step stalled after its clock read"
                );
                // The step is stuck: the delegation renewal lane sees it
                // (`deleg_lane_loop`) from here.
                self.shared.busy_since.store(now.wait.0, Ordering::SeqCst);
                self.oracles.reach.stopped_for(self.id, ms);
                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                self.shared.busy_since.store(0, Ordering::SeqCst);
                self.note_own_lapse(now.wait.0);
            }
            // A beat's arrival stamp: when this node got to it (the
            // daemon stamps it in its P2P handler; a lag delays both).
            if let Event::HolderAlive {
                at,
                from,
                listed,
                sent,
                seq,
                ..
            } = &mut event
            {
                if at.0 == 0 {
                    *at = now.wait;
                }
                // The credited negative control: the arrival replaced by the
                // credit the daemon no longer counts (it compares the
                // holder's clock reading with this node's).
                if let (Some(margin), true) = (self.credit_margin, *seq != 0 && *sent != 0) {
                    *at = (*at).min(constellation_authority::WaitMs(*sent + margin));
                }
                // Answered as the daemon's P2P handler answers it, when
                // this node gets to it: the holder hears the backup is
                // alive (`Event::BackupAlive`, stamped with the beat's
                // send time) and gives it the slow-backup grace.
                if *listed && *seq != 0 {
                    self.bus.answer_beat((self.id, *from), *seq);
                }
            }
            if let Event::Peer {
                msg: PeerMsg::MutateRequest { tag, .. },
                ..
            } = &mut event
            {
                if !tag.is_empty() {
                    *tag = tag.received(now.honour);
                }
            }
            let debug = tracing::enabled!(tracing::Level::DEBUG);
            let debug_event = if debug {
                format!("{event:?}")
            } else {
                String::new()
            };
            let marks_before = self.core.stats.takeovers
                + self.core.stats.segments_applied
                + self.core.stats.shadows_installed
                + self.core.stats.hints_installed;
            if std::env::var_os("AUTHORITY_SIM_WATCHDOG").is_some() {
                let text = format!("{event:?}");
                let kind = match &event {
                    Event::Timer { id } => format!("Timer:{:?}", self.timer_kinds.get(id).copied()),
                    _ => text
                        .split(|c: char| !c.is_alphanumeric())
                        .take(2)
                        .collect::<Vec<_>>()
                        .join(":"),
                };
                let mut h = EVENT_HISTOGRAM.lock().unwrap();
                let (clock, hist) = h.get_or_insert_with(|| (0, BTreeMap::new()));
                *clock = now.wall.0 as u64;
                *hist.entry(format!("node{}:{kind}", self.id)).or_default() += 1;
                drop(h);
                if let Event::Timer { .. } = &event {
                    let mut g = TIMER_GAPS.lock().unwrap();
                    let m = g.get_or_insert_with(BTreeMap::new);
                    let e = m.entry(format!("node{}:{kind}", self.id)).or_insert((
                        now.wall.0,
                        0,
                        i64::MAX,
                    ));
                    if e.1 > 0 {
                        e.2 = e.2.min(now.wall.0 - e.0);
                    }
                    e.0 = now.wall.0;
                    e.1 += 1;
                }
                *IN_FLIGHT.lock().unwrap() = Some((self.id, text, std::time::Instant::now()));
            }
            // Plan 46 M0.3: the stall `FaultKind::StallStep { after_event }`
            // armed starts once this event is handled (the next step takes
            // its `now`, then waits).
            {
                let mut armed = self.shared.stall_after.lock().unwrap();
                if let Some((kind, ms)) = *armed {
                    if !kind.stalls_itself() && kind.matches(&event) {
                        *armed = None;
                        *self.shared.stall_next.lock().unwrap() = Some(ms);
                    }
                }
            }
            self.events_handled += 1;
            // Events beget events at one simulated instant (w2hang: a settle
            // re-armed its back-off timer on every event, and a stale timer's
            // fire re-armed two): time stops, the timers multiply, and the run
            // grew past 17 GB without an end. It fails the run here instead.
            let instant = tokio::time::Instant::now();
            if self.same_instant.0 == Some(instant) {
                self.same_instant.1 += 1;
            } else {
                self.same_instant = (Some(instant), 1);
            }
            assert!(
                self.same_instant.1 <= EVENTS_PER_INSTANT_BOUND,
                "node {}: {} events at one simulated instant, wall={} (an event storm: time does not advance)",
                self.id,
                self.same_instant.1,
                now.wall.0
            );
            // A core's S3 requests in flight stay bounded. A request loop
            // (long-delegated-backup seed 1682: a lease read after every
            // event, each answer issuing the next) grew them past 250,000
            // while simulated time barely moved, and the run's memory past
            // 6 GB; it fails the run here instead.
            if self.events_handled.is_multiple_of(256) {
                let in_flight = self
                    .core
                    .container_sizes()
                    .into_iter()
                    .find_map(|(k, n)| (k == "s3_in_flight").then_some(n))
                    .unwrap_or(0);
                assert!(
                    in_flight <= S3_IN_FLIGHT_BOUND,
                    "node {}: {in_flight} S3 requests in flight at t={} (a request loop)",
                    self.id,
                    now.wall.0
                );
            }
            if let Event::Peer {
                from,
                msg: PeerMsg::MutateRequest { req, rid, .. },
            } = &event
            {
                self.forwards.insert((*from, *req), *rid);
            }
            self.note_peer_forward(&event);
            if let Event::Peer {
                msg:
                    PeerMsg::ReleaseRequest {
                        why: constellation_authority::ReleaseWhy::Handover,
                        ..
                    },
                ..
            } = &event
            {
                let holds = self
                    .meta
                    .unrecoverable_chunks()
                    .is_ok_and(|c| !c.is_empty());
                self.oracles
                    .handovers_over_held
                    .fetch_add(u64::from(holds), std::sync::atomic::Ordering::Relaxed);
            }
            if let Event::Peer {
                from,
                msg: PeerMsg::MutateReply { req, outcome, .. },
            } = &event
            {
                let open = self.core.forward_open(*req);
                self.oracles.ackfix.note_reply(
                    self.id,
                    *from,
                    *req,
                    outcome,
                    self.clock.elapsed_ms(),
                    open,
                );
            }
            if let Some(actions) = self.fast_path(now, &event) {
                self.dispatch(actions);
                continue;
            }
            if self.id == 1 && self.panic_after_events == Some(self.events_handled) {
                panic!(
                    "injected panic after {} events (SimConfig::panic_after_events)",
                    self.events_handled
                );
            }
            let lock_timer = match &event {
                Event::Timer { id } if debug => self
                    .timer_kinds
                    .get(id)
                    .map(|k| format!("{k:?}"))
                    .filter(|k| k.contains("Lock")),
                _ => None,
            };
            self.before_core(&event);
            self.step_now = now;
            self.step_timer = match &event {
                Event::Timer { id } => Some(*id),
                _ => None,
            };
            // F1 (`LockGhost::check_landings`): a delegate's release that
            // reaches the root before the root's end of the generation may
            // be what ended it (a reported cut). One that arrives after the
            // end did not.
            if let Event::Peer {
                msg:
                    PeerMsg::DelegateStream {
                        gen,
                        released: Some(_),
                        ..
                    },
                ..
            } = &event
            {
                if self.meta.session().void_cut(*gen).is_none() {
                    self.oracles
                        .released_before_end
                        .lock()
                        .unwrap()
                        .insert(*gen);
                }
            }
            let is_stream = EventKind::DelegateStream.matches(&event);
            let forward_of = match &event {
                Event::Peer {
                    msg:
                        PeerMsg::MutateRequest {
                            rid,
                            routed_gen,
                            inbox_ever,
                            ..
                        },
                    ..
                } => Some((*rid, *routed_gen, *inbox_ever)),
                _ => None,
            };
            // R2 (`DarkOnAnswer`): the armed node's non-settle forwards
            // from its peer, by request id.
            if let Event::Peer {
                from,
                msg:
                    PeerMsg::MutateRequest {
                        req,
                        rid,
                        settle: false,
                        ..
                    },
            } = &event
            {
                if let Some(arm) = self.shared.dark_on_answer.lock().unwrap().as_mut() {
                    if *from == arm.peer {
                        arm.reqs.insert(*req, *rid);
                    }
                }
            }
            let actions = self.core_handle(now, event);
            self.dark_on_answer(&actions);
            // ADR-47 (`CutOnAnswer`): the answer of an op that ran from a
            // stale route goes out after the cut, so it is lost; the op ran.
            // The op is a forward of the peer routed by no generation that
            // the node ran (no fence), or a resend routed by a generation
            // after the node fenced the forward.
            if let Some((rid, routed, inbox_ever)) = forward_of {
                let mut armed = self.shared.cut_on_answer.lock().unwrap();
                if let Some((peer, ms, fenced, only_inbox_ever)) = armed.as_mut() {
                    let (peer, ms) = (*peer, *ms);
                    // (Fence C9: only a forward of a rid that was ever in an
                    // inbox arms the cut, where `only_inbox_ever`.)
                    let skip = *only_inbox_ever && !inbox_ever;
                    let to_peer = |want: &dyn Fn(&MutateOutcome) -> bool| {
                        actions.iter().any(|a| {
                            matches!(
                                a,
                                Action::Send {
                                    to,
                                    msg: PeerMsg::MutateReply { outcome, .. },
                                } if *to == peer && want(outcome)
                            )
                        })
                    };
                    let accepted = |o: &MutateOutcome| matches!(o, MutateOutcome::Accepted { .. });
                    if routed == 0 && to_peer(&|o| matches!(o, MutateOutcome::Fenced { .. })) {
                        fenced.insert(rid);
                    }
                    let cut = !skip
                        && if routed == 0 {
                            to_peer(&accepted)
                        } else {
                            fenced.contains(&rid) && to_peer(&accepted)
                        };
                    if cut {
                        *armed = None;
                        let me = self.id;
                        self.bus.set_partition(me, peer, true);
                        let bus = self.bus.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                            bus.set_partition(me, peer, false);
                        });
                    }
                }
            }
            let drained = self.core.take_drained_rows();
            self.oracles.note_fence_audit(
                self.id,
                self.core.take_final_nonholder_refusals(),
                self.core.take_nonstealable_executions(),
            );
            if self.core.lease().epoch().is_some() {
                self.record_deleg_rows(is_stream, &drained);
            }
            self.oracles.note_streamed(self.id, &self.meta);
            // (Only the releases this node's own command journaled in this
            // step are judged: a root's request releases without the holder
            // waiting for the root's append, which the root drains itself.)
            let own_releases = self.core.stats.deleg_sticky_releases;
            self.oracles
                .note_release_rows(self.id, &self.meta, own_releases > self.releases_seen);
            self.releases_seen = own_releases;
            {
                // Plan 46 M1.3 step 15a (S4): the spans in which a release of
                // this node waited on read recalls.
                let held = self.core.deleg_releases_held();
                self.oracles.held_releases.lock().unwrap().note(
                    self.id,
                    &held,
                    self.oracles.reach.now_ms(),
                );
                // ADR-64: the cut spans and the counters.
                let cut = self.core.deleg_releases_cut();
                let cut_subtrees = self.core.deleg_cut_subtrees();
                self.oracles.cut_releases.lock().unwrap().note_keys(
                    self.id,
                    &cut_subtrees,
                    self.oracles.reach.now_ms(),
                );
                // What fires a `SuspendWhenReleaseHeld`: a release of this node
                // is held or cut.
                self.shared
                    .release_open
                    .store(!held.is_empty() || !cut.is_empty(), Ordering::Relaxed);
                let now_counters = [
                    self.core.stats.settles_answered_at_cut,
                    self.core.stats.deleg_release_rowless_held,
                    self.core.stats.deleg_exec_in_cut,
                    self.core.stats.deleg_cut_rowless_after,
                    self.core.stats.deleg_cut_left_to_claim,
                    self.core.stats.deleg_cut_repeated,
                    self.core.stats.deleg_cut_absorbed,
                ];
                let ord = Ordering::Relaxed;
                for (i, (now_n, seen)) in now_counters
                    .iter()
                    .zip(self.cut_counters_seen.iter_mut())
                    .enumerate()
                {
                    if *now_n > *seen {
                        let counter = match i {
                            0 => &self.oracles.answered_at_cut,
                            1 => &self.oracles.rowless_held,
                            2 => &self.oracles.exec_in_cut,
                            3 => &self.oracles.cut_rowless_after,
                            4 => &self.oracles.cut_left_to_claim,
                            5 => &self.oracles.cut_repeated,
                            _ => &self.oracles.cut_absorbed,
                        };
                        counter.fetch_add(*now_n - *seen, ord);
                    }
                    *seen = *now_n;
                }
                let sent = self.core.stats.settles_sent;
                if sent > self.settles_seen {
                    self.oracles.held_releases.lock().unwrap().note_settles(
                        sent - self.settles_seen,
                        self.oracles.reach.now_ms(),
                        self.core.dl_t().settle_window,
                    );
                    self.oracles.cut_releases.lock().unwrap().note_settles(
                        sent - self.settles_seen,
                        self.oracles.reach.now_ms(),
                        self.core.dl_t().settle_window,
                    );
                    self.settles_seen = sent;
                }
            }
            {
                let mut holds = self.oracles.epoch_holds.lock().unwrap();
                if self.core.lease().epoch_held() {
                    holds.insert(self.id);
                    if let Some((epoch, members)) = self.core.hold_roster() {
                        self.oracles.note_hold_members(epoch, &members);
                    }
                } else {
                    holds.remove(&self.id);
                }
            }
            {
                let refused = self.core.stats.deleg_deps_refused;
                if refused > self.deps_refused_seen {
                    self.oracles.note_deps_refused(
                        self.id,
                        self.core.lease().epoch(),
                        refused - self.deps_refused_seen,
                        now.wall.0,
                    );
                    self.deps_refused_seen = refused;
                }
            }
            if debug && (debug_event.contains("Lock") || lock_timer.is_some()) {
                let debug_event = match &lock_timer {
                    Some(k) => format!("{debug_event} ({k})"),
                    None => debug_event.clone(),
                };
                // `RUST_LOG=sim=debug`: plan 30 §M14's exchanges, timed.
                let sent: Vec<String> = actions
                    .iter()
                    .filter_map(|a| {
                        let t = format!("{a:?}");
                        t.contains("Lock").then_some(t)
                    })
                    .collect();
                tracing::debug!(
                    node = self.id,
                    now = now.wall.0,
                    event = %debug_event,
                    ?sent,
                    held = ?self.meta.locks().held_all(),
                    grants = ?self.meta.locks().grants_snapshot(),
                    "lock event"
                );
            }
            if std::env::var_os("AUTHORITY_SIM_WATCHDOG").is_some() {
                *IN_FLIGHT.lock().unwrap() = None;
                {
                    let mut h = EVENT_HISTOGRAM.lock().unwrap();
                    let (_, hist) = h.get_or_insert_with(|| (0, BTreeMap::new()));
                    for a in &actions {
                        let k = match a {
                            Action::S3 { req, .. } => format!(
                                "S3:{}",
                                format!("{req:?}")
                                    .split([' ', '{', '('])
                                    .next()
                                    .unwrap_or("")
                            ),
                            Action::SetTimer { kind, .. } => format!("SetTimer:{kind:?}"),
                            Action::Send { msg, .. } => format!(
                                "Send:{}",
                                format!("{msg:?}")
                                    .split([' ', '{', '('])
                                    .next()
                                    .unwrap_or("")
                            ),
                            other => format!("{other:?}")
                                .split([' ', '{', '('])
                                .next()
                                .unwrap_or("")
                                .to_string(),
                        };
                        *hist.entry(format!("node{}:A:{k}", self.id)).or_default() += 1;
                    }
                }
                let clients: Vec<String> = self
                    .core
                    .clients()
                    .map(|(rid, phase)| {
                        format!("{}.{}.{}:{phase:?}", rid.node, rid.incarnation, rid.seq)
                    })
                    .collect();
                note_waiting(
                    &format!("node {}", self.id),
                    format!(
                        "sizes={:?} events={} job={:?} lease={:?} gate={} ack={:?} clients={clients:?}",
                        self.core.container_sizes(),
                        self.events_handled,
                        self.core.job(),
                        self.core.lease().epoch(),
                        self.core.lease().gate.is_some(),
                        self.core.ack_view(),
                    ),
                );
            }
            let marks_after = self.core.stats.takeovers
                + self.core.stats.segments_applied
                + self.core.stats.shadows_installed
                + self.core.stats.hints_installed;
            if debug && (marks_after != marks_before || debug_event.starts_with("Submit")) {
                // `RUST_LOG=sim=debug`: the root directory after every
                // event that changed the replica or submitted an op.
                let listing: Vec<String> = constellation_meta::MetaStore::readdir(
                    &*self.meta,
                    constellation_fs_core::types::ROOT_INO,
                )
                .map(|entries| {
                    entries
                        .into_iter()
                        .map(|e| format!("{}={:#x}", e.name, e.ino))
                        .collect()
                })
                .unwrap_or_default();
                tracing::debug!(
                    node = self.id,
                    now = now.wall.0,
                    event = %debug_event,
                    applied = Replica::applied_seq(&*self.meta).unwrap_or(0),
                    ?listing,
                    "replica"
                );
            }
            self.note_rollbacks();
            self.note_journaled_refusals();
            self.note_identity();
            self.note_row_versions();
            self.dispatch(actions);
            self.poll_fast_waits();
            self.refresh_view();
        }
    }

    /// A lapse of this node from `from` (wait clock) to now, if it reaches
    /// the lag threshold (an eighth of `backup_takeover_ms`, the daemon's
    /// `OffCore::for_config`): handed to the core before the next event.
    fn note_own_lapse(&mut self, from: i64) {
        if self.own_lapses_unreported {
            return;
        }
        let until = self.clock.now().wait.0;
        let threshold = self.core.dl_t().lag_threshold as i64;
        if until - from >= threshold {
            let from = self.own_lapse.map_or(from, |(f, _)| f.min(from));
            self.own_lapse = Some((from, until));
        }
    }

    /// The next event to handle. Under a runtime lag
    /// (`NodeHandle::runtime_lag`) nothing is handled until it ends;
    /// then the core first hears of the lapse (`Event::OwnLag`, as the
    /// daemon's lag probe tells it), then the timers and IO completions
    /// queued meanwhile, while what peers sent stays unstamped until the
    /// lag's peer deadline — the order that makes a silence watch look
    /// before the backlog of beats is in.
    async fn next_event(&mut self) -> Option<Event> {
        loop {
            // The urgent lane first (the lane's registrations: they must
            // precede their answers, and the timers that fired meanwhile).
            let mut urgent = Vec::new();
            while let Ok(e) = self.urgent_rx.try_recv() {
                urgent.push(e);
            }
            for e in urgent.into_iter().rev() {
                self.ready.push_front(e);
            }
            // F1: a delegate's held write that a writer let commit before its
            // time is processed now, as the engine's thread does as its
            // commit returns (`write_gate.rs`), not at the hold's end.
            if self.held.as_ref().is_some_and(|h| h.deleg.is_some())
                && self.shared.held_committed_at.lock().unwrap().is_some()
            {
                self.release_held();
                continue;
            }
            if let Some(event) = self.ready.pop_front() {
                return Some(event);
            }
            let now = tokio::time::Instant::now();
            if let Some(t) = self.peers_held_until {
                if now >= t {
                    self.peers_held_until = None;
                    self.ready.extend(self.held_peers.drain(..));
                    continue;
                }
            }
            if self.lag_pending.is_some_and(|t| now >= t) {
                self.finish_lag();
                continue;
            }
            // Wake for the first of: the peer lane's hold, the lag's end,
            // F1's held write (released between events).
            let held_at = self.held.as_ref().map(|h| h.release_at);
            let wake = [self.peers_held_until, self.lag_pending, held_at]
                .into_iter()
                .flatten()
                .min();
            let event = match wake {
                Some(t) => tokio::select! {
                    biased;
                    Some(e) = self.urgent_rx.recv() => {
                        self.ready.push_back(e);
                        continue;
                    }
                    _ = self.shared.held_wake.notified() => continue,
                    _ = tokio::time::sleep_until(t) => {
                        if held_at.is_some_and(|h| h <= tokio::time::Instant::now()) {
                            self.release_held();
                        }
                        continue;
                    }
                    e = self.rx.recv() => e?,
                },
                None => tokio::select! {
                    biased;
                    Some(e) = self.urgent_rx.recv() => {
                        self.ready.push_back(e);
                        continue;
                    }
                    _ = self.shared.held_wake.notified() => continue,
                    e = self.rx.recv() => e?,
                },
            };
            if self.beats_lost_in_lag && is_numbered_beat(&event) && {
                // The lane is down only while the lag lasts, not until
                // an event finds the lag over.
                let now = tokio::time::Instant::now();
                let until = self.shared.lag.lock().unwrap().map(|(until, _)| until);
                until
                    .into_iter()
                    .chain(self.lag_pending)
                    .any(|until| now < until)
            } {
                // The liveness lane to this node is down while its runtime
                // is held up (`SimConfig::beats_lost_in_lag`).
                continue;
            }
            if self.lag_pending.is_some() {
                self.lag_queue.push(event);
                continue;
            }
            // Kept while it lasts: a heartbeat on the runtime
            // (`beat_loop`) is held up by it too.
            let lag = *self.shared.lag.lock().unwrap();
            if let Some((until, _)) = lag {
                self.lag_queue.push(event);
                self.lag_pending = Some(until);
                continue;
            }
            if self.peers_held_until.is_some() && from_a_peer(&event) {
                self.held_peers.push_back(event);
                continue;
            }
            return Some(event);
        }
    }

    /// A runtime lag ended: the core hears of it first (`Event::OwnLag`),
    /// then (`stamps_first`, the daemon's order) what its P2P handlers
    /// stamped meanwhile, then the timers and IO completions that queued,
    /// while what peers sent waits for the lag's peer deadline.
    fn finish_lag(&mut self) {
        self.lag_pending = None;
        let lag = self.shared.lag.lock().unwrap().take();
        let Some((_, peers_until)) = lag else {
            self.ready.extend(self.lag_queue.drain(..));
            return;
        };
        let mut queued = std::mem::take(&mut self.lag_queue);
        while let Ok(e) = self.rx.try_recv() {
            if !(self.beats_lost_in_lag && is_numbered_beat(&e)) {
                queued.push(e);
            }
        }
        let now = self.clock.now();
        let since = self.shared.lag_since.lock().unwrap().take();
        let lapsed = since.map_or(0, |t| {
            tokio::time::Instant::now().duration_since(t).as_millis() as i64
        });
        self.shared.lapses_handed.fetch_add(1, Ordering::SeqCst);
        self.ready.push_back(Event::OwnLag {
            from: constellation_authority::WaitMs(now.wait.0 - lapsed),
            until: now.wait,
        });
        if self.stamps_first {
            // The daemon's P2P handlers stamp the holder's beats and
            // appends as its runtime gets to them — at the lapse's end —
            // and its driver hands those stamps to the core, as unnumbered
            // beats, before any timer (`Driver::hand_heard`); the appends
            // themselves (its sync lane) come after the timers, and the
            // numbered beats with the rest of what peers sent.
            // Each stamp carries the holder's readings `(clock, sent,
            // end)` of the beat or append that named the latest end, as the
            // bridge's does (`OffCore::note_holder_heard`).
            let mut stamped: Vec<Stamped> = Vec::new();
            for e in &queued {
                let key = match e {
                    Event::HolderAlive {
                        from,
                        epoch,
                        listed: true,
                        clock,
                        sent,
                        holder_expires,
                        ..
                    } => Some(((*from, *epoch), (*clock, *sent, *holder_expires))),
                    Event::Peer {
                        msg:
                            PeerMsg::BackupAppend {
                                holder,
                                epoch,
                                sent_ms,
                                expires_ms,
                                clock,
                                ..
                            },
                        ..
                    } => Some(((*holder, *epoch), (*clock, *sent_ms, *expires_ms))),
                    _ => None,
                };
                if let Some((key, stamp)) = key {
                    match stamped.iter_mut().find(|(k, _)| *k == key) {
                        Some((_, e)) => {
                            if stamp.0 != 0 && (e.0 != stamp.0 || stamp.2 > e.2) {
                                *e = stamp;
                            }
                        }
                        None => stamped.push((key, stamp)),
                    }
                }
            }
            for ((from, epoch), (clock, sent, expires)) in stamped {
                self.ready.push_back(Event::HolderAlive {
                    from,
                    epoch,
                    candidacy: 0,
                    listed: true,
                    at: now.wait,
                    seq: 0,
                    clock,
                    sent,
                    holder_expires: expires,
                    guard: 0,
                });
            }
        }
        self.peers_held_until = Some(peers_until);
        for e in queued {
            if from_a_peer(&e) {
                self.held_peers.push_back(e);
            } else {
                self.ready.push_back(e);
            }
        }
    }

    fn refresh_view(&self) {
        let lease = self.core.lease();
        let mut view = self.shared.view.lock().unwrap();
        view.stats = self.core.stats;
        view.held_epoch = lease
            .epoch()
            .filter(|_| lease.held.is_some() && !lease.lost);
        view.lost = lease.lost;
        view.gate_pending = lease.gate.is_some();
        view.job = self.core.job();
        view.job_phase = self.core.job_phase();
        view.clients_in_flight = self.core.clients().count();
        view.by_req_len = self.core.by_req_len();
        view.claim_waits = self.core.claim_waits();
        view.next_seq = self.core.ship().next_seq;
        view.events_handled += 1;
        view.applied_seq = Replica::applied_seq(&*self.meta).unwrap_or(0);
        view.journal_len = Replica::journal_len(&*self.meta).unwrap_or(0);
        view.speculation = self.meta.speculation_counts().unwrap_or_default();
        view.ack = self.core.ack_view();
        self.shared
            .max_backups
            .fetch_max(view.ack.backups.len() as u64, Ordering::Relaxed);
        view.delegation = self.core.deleg_view();
        let locks = self.core.lock_view();
        view.lock_requests = locks.requests_in_flight;
        view.lock_waiters = locks.waiters;
        view.lock_recalls = locks.recalls_in_flight;
        let now = self.clock.now();
        // Plan 46 M0.3: what this core is, for the reachability history.
        {
            let at = self.oracles.reach.now_ms();
            let held = if lease.epoch_held() {
                super::reach::Held::Epoch
            } else if view.held_epoch.is_some() && lease.usable(now, self.core.config()) {
                super::reach::Held::Lease
            } else if view.held_epoch.is_some() {
                // Held but not `usable()` (a forward wall step lapsed it, P4;
                // inside the expiry margin): it admits nothing new.
                super::reach::Held::LeaseLapsed
            } else {
                super::reach::Held::No
            };
            let grants = view
                .delegation
                .mine
                .iter()
                .filter(|m| !m.3)
                // (The end in true ms, in the past when the grant ran out and
                // the core still lists it; 0 when it was never renewed.)
                .map(|m| {
                    let ends = if m.2 > 0 {
                        (at as i64 + (m.2 - now.honour.0)).max(1) as u64
                    } else {
                        0
                    };
                    (m.1, ends)
                })
                .collect();
            let mut busy = 0u8;
            if lease.gate.is_some() {
                busy |= super::reach::BUSY_GATE;
            }
            if self.core.takeover_floor_until().0 > now.wait.0 {
                busy |= super::reach::BUSY_FLOOR;
            }
            if lease.lost {
                busy |= super::reach::BUSY_LOST;
            }
            if view.job.is_some() {
                busy |= super::reach::BUSY_JOB;
            }
            // The groups of the generations this node knows: the backup of
            // each it is the delegate of, and of each its root table names
            // (`(gen, 0)`: a generation the table names without a group, so
            // that the group's latest version is known to be empty).
            let mut members: Vec<(u64, NodeId)> = view
                .delegation
                .backups
                .iter()
                .map(|b| (b.0, b.1))
                .chain(view.delegation.kinds.iter().map(|k| (k.0, k.2)))
                .collect();
            members.sort_unstable();
            members.dedup();
            self.oracles.reach.note_view(
                self.id,
                held,
                grants,
                members,
                busy,
                self.core.release_in_doubt(),
            );
            self.oracles.reach.note_promise_refusal(
                self.id,
                self.core.refuses_promises() || self.meta.promise_joining().unwrap_or(false),
            );
            // The epochs whose tail this node could hand a claimant in place
            // (`Core::seal_tail_hold`): the epoch it holds the lease of, or,
            // holding none and not deposed, those its journal has rows of; the
            // epoch it is a backup of; its member copies.
            let mut tails: Vec<u64> = Vec::new();
            match view.held_epoch {
                Some(e) if !lease.epoch_held() => tails.push(e),
                Some(_) => {}
                None if lease.lost || view.journal_len == 0 => {}
                None => tails
                    .extend((1..=self.oracles.reach.max_epoch()).filter(|e| {
                        Replica::journal_has_epoch_rows(&*self.meta, *e) == Some(true)
                    })),
            }
            if view.ack.backing_epoch != 0 {
                tails.push(view.ack.backing_epoch);
            }
            tails.extend(Replica::member_copy_epochs(&*self.meta));
            tails.sort_unstable();
            tails.dedup();
            self.oracles.reach.note_tails(self.id, tails);
            // The generation history: this holder's delegation table, kept
            // when its generations changed (install, recall, end).
            if held != super::reach::Held::No {
                // The signature includes the subtrees cut in each generation:
                // a cut mark that arrives alone (before the release row) is
                // a table change the history must keep.
                let table_now = self.meta.delegation_table();
                let sig: GensSig = view
                    .delegation
                    .gens
                    .iter()
                    .map(|g| {
                        (
                            g.0.clone(),
                            g.1,
                            g.2,
                            g.5.clone(),
                            g.6,
                            table_now.cut_dirs(g.1, g.2).into_iter().collect(),
                        )
                    })
                    .collect();
                let mut last = self.deleg_sig.lock().unwrap();
                let changed = sig != *last;
                if changed || (!self.meta.delegations_any() && self.oracles.tables_nonempty()) {
                    *last = sig;
                    self.oracles.note_table(self.id, table_now);
                }
            }
        }
        let floor = self.core.takeover_floor_until().0;
        if floor != 0 && floor != self.shared.floor_seen.swap(floor, Ordering::SeqCst) {
            self.shared
                .floor_ms
                .lock()
                .unwrap()
                .push((floor - now.wait.0).max(0) as u64);
        } else if floor == 0 {
            self.shared.floor_seen.store(0, Ordering::SeqCst);
        }
        view.claim = self.core.epoch_claim_view(now);
        view.epoch_held = lease.epoch_held();
        view.release_cas_out = self.core.release_cas_out();
        view.admits = {
            let now = constellation_authority::Now {
                wall: self.clock.wall(),
                honour: self.clock.peek_honour(),
                wait: self.clock.wait(),
                boot: self.step_now.boot,
            };
            if self.plant_release_admits {
                // The fence (`fenced()`) forgotten: only usability and the
                // handoff pause bound admission.
                lease.usable(now, self.core.config())
            } else {
                lease.open_for_new_mutation(now, self.core.config())
            }
        };
        view.s3_held = match &lease.held {
            Some((l, _)) if !lease.lost && !lease.epoch_held() && l.holder == self.id => {
                // The lease's end on this node's honour clock, 0 when the
                // body carries none of this incarnation's (`honour_until`).
                Some((
                    l.epoch,
                    lease.honour_until(self.core.config()).map_or(0, |h| h.0),
                    lease.wait_until(self.core.config()).map_or(0, |w| w.0),
                ))
            }
            _ => None,
        };
        let certs = self.core.deleg_renew_certs();
        let liveness = view.s3_held.map(|(epoch, until_honour, until_wait)| {
            let targets = self.core.liveness_targets().into_iter().map(|(n, _)| n);
            let (base, protecting) = self.core.beat_guard_parts(&*self.meta);
            let guard = base.max(protecting);
            let mut seen = self.shared.guard_seen.lock().unwrap();
            if seen.0 != epoch {
                *seen = (epoch, 0, 0);
            }
            if guard != i64::MAX {
                if seen.1 > 0 && guard > seen.1 {
                    self.shared.guard_rises.fetch_add(1, Ordering::SeqCst);
                }
                seen.1 = guard;
            }
            if base != i64::MAX {
                // A base that has passed guards nothing any more: a later
                // quarantine is a new duty, not the rise of a published one
                // (a reboot loads its restart horizon as a full span, which
                // outlives the grants it stands for; plan 43 C7a, commit 6:
                // `locks-blips` seed 1339, the horizon passed at 7.4 s and a
                // re-adopted own lease at 10.3 s set a new quarantine).
                if seen.2 > 0 && base > seen.2 && seen.2 > self.clock.wait().0 {
                    self.shared.guard_base_rises.fetch_add(1, Ordering::SeqCst);
                }
                seen.2 = base;
            }
            (epoch, until_honour, until_wait, guard, targets.collect())
        });
        drop(view);
        *self.shared.liveness.lock().unwrap() = liveness;
        *self.shared.deleg_certs.lock().unwrap() = certs;
    }

    /// Whenever the core rolled something back, the replay queue names
    /// the rids whose acknowledgements are now tentative.
    fn note_rollbacks(&mut self) {
        let s = self.core.stats;
        // (Plan 43 C1-4: a committed row moved to a member copy is no
        // replay, but the journal row it leaves is a refusal's to re-judge.)
        let now = (
            s.speculation_rolled_back,
            s.local_rolled_back,
            s.rows_member_copied,
        );
        if now == self.rolled_back_seen {
            return;
        }
        self.rolled_back_seen = now;
        let mut t = self.shared.tentative.lock().unwrap();
        let debug = std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some();
        let tick = self.oracles.tick.load(Ordering::SeqCst);
        if let Ok(queue) = self.meta.pending_replays() {
            let mut at = self.shared.rolled_back_at.lock().unwrap();
            let entries: Vec<(Rid, u64)> = queue.iter().map(|q| (q.rid, q.queue_seq)).collect();
            for q in &queue {
                if debug {
                    eprintln!(
                        "ORACLE-ROLLBACK node {} tick {tick} replay queue: {:?} class {:?} \
                         foreign {}",
                        self.id, q.rid, q.class, q.foreign
                    );
                }
                t.insert(q.rid);
                self.oracles.note_rolled_back_at(self.id, q.rid);
            }
            let mut seen = self.shared.queued_seen.lock().unwrap();
            for rid in super::oracle::newly_queued(&mut seen, &entries) {
                at.insert(rid, tick);
            }
        }
        self.shared
            .journaled_refusals
            .lock()
            .unwrap()
            .retain(|rid| match self.meta.completed_outcome(*rid) {
                // The refusal's row is gone: the refusal was rolled back.
                // (Plan 43 C2 removed `9ff33bb`'s second case, the log now
                // carrying the rid executed: a delegate's refusal to a remote
                // waits for its group, and a `Lone` refusal is answered only
                // to the delegate's own client, so a refusal whose rid the log
                // carries executed is no longer tentative — it is an
                // acknowledgement outside the group, which I1 judges.)
                Ok(None) => {
                    // Plan 43 C1-4: a committed refusal the deposition moved
                    // to the member copy is held, not rolled back: the
                    // successor re-ships it.
                    // Nor is one this node never answered: the client was told
                    // the rid's outcome by the sequencer it retried at (a
                    // paused holder's refusal, journaled and parked, is
                    // another thing than the answer its client heard).
                    let answered_here =
                        answered_here(&self.oracles.acks.lock().unwrap(), self.id, *rid);
                    if answered_here && !self.meta.member_copy_carries(*rid).unwrap_or(false) {
                        if debug {
                            eprintln!(
                                "ORACLE-ROLLBACK node {} tick {tick} journaled refusal gone: {:?}",
                                self.id, rid
                            );
                        }
                        t.insert(*rid);
                        self.oracles.note_rolled_back_at(self.id, *rid);
                        self.shared
                            .rolled_back_at
                            .lock()
                            .unwrap()
                            .entry(*rid)
                            .and_modify(|at| *at = (*at).max(tick))
                            .or_insert(tick);
                    }
                    false
                }
                _ => true,
            });
    }

    /// Plan 43 C0, I2 (b): where this node holds each rid queued for
    /// execution — its replay queue and the core's client map (its own
    /// clients' submissions and its in-flight replays, one entry per rid).
    fn note_identity(&self) {
        // Plan 46 M0.2: a placeholder (`AwaitRetry`: a dropped row of
        // another node, whose requester retries it) is not an executable
        // copy of the rid, so the union leaves it out by its kind.
        let replays: Vec<_> = self
            .meta
            .pending_replays()
            .unwrap_or_default()
            .into_iter()
            .filter(|s| !s.is_await_retry())
            .collect();
        let queued: BTreeSet<Rid> = replays.iter().map(|s| s.rid).collect();
        let queued_gated: BTreeSet<Rid> = replays
            .iter()
            .filter(|s| s.class.gated())
            .map(|s| s.rid)
            .collect();
        // A client answered (a group's or the archive's) and waiting only
        // for the log to carry its row executes nothing: the copy another
        // node queues of it (a held row dropped by `repair drop-held`,
        // kept with its op) is the one that lands, and retires the
        // waiter's shadow.
        let executing: BTreeSet<Rid> = self
            .core
            .clients()
            .filter(|(_, phase)| *phase != constellation_authority::core::ClientPhase::AwaitingLog)
            .map(|(rid, _)| rid)
            .collect();
        let tick = self.oracles.tick.load(Ordering::SeqCst);
        self.oracles.identity.lock().unwrap().update(
            self.id,
            queued,
            queued_gated,
            executing,
            tick,
        );
    }

    /// Plan 46 M1.1 step 3: the row-version oracle
    /// ([`super::oracle::RowVersions`]) judges the rows this node journaled
    /// since the last event that moved its journal.
    fn note_row_versions(&mut self) {
        let group_now = |gen: u64| {
            self.meta
                .deleg_group(gen)
                .ok()
                .flatten()
                .map_or(0, |g| g.version)
        };
        // The configuration this node's core has applied: the lease it
        // holds, else the one it last held.
        let lease = self.core.lease();
        let lease_now = lease
            .held
            .as_ref()
            .map_or(lease.last_config_version, |(l, _)| l.config_version);
        if let Some(epoch) = lease.epoch_hold() {
            self.oracles.row_versions.lock().unwrap().hold_held(epoch);
        }
        let tip = self.meta.journal_tip().unwrap_or(0);
        // A re-tag moves no tip: judge again when one changed a row.
        let retags = constellation_meta::Meta::reclass_changes();
        let retagged = retags != self.versions_seen_retags;
        self.versions_seen_retags = retags;
        if tip == self.versions_seen_tip && !retagged {
            self.oracles
                .row_versions
                .lock()
                .unwrap()
                .tick(self.id, lease_now, &group_now);
            return;
        }
        if tip < self.versions_seen_tip {
            // The journal was wiped (a restart without it): its seqs start
            // again.
            self.oracles.row_versions.lock().unwrap().forget(self.id);
        }
        self.versions_seen_tip = tip;
        let Ok(rows) = self.meta.journal_rows_for_audit() else {
            return;
        };
        // (Ruling B: a row of this node's own stream journaled under its lease.)
        {
            let table = self.meta.delegation_table();
            let mut own = self.oracles.own_stream_rows.lock().unwrap();
            for row in rows
                .iter()
                .filter(|r| r.gen != 0 && r.epoch != 0 && table.node_of_gen(r.gen) == Some(self.id))
            {
                own.entry((row.gen, row.idx))
                    .or_insert((row.epoch, self.id, row.first));
            }
        }
        let stores: Vec<_> = self
            .oracles
            .stores
            .lock()
            .unwrap()
            .values()
            .cloned()
            .collect();
        let group_max = |gen: u64| {
            stores
                .iter()
                .map(|m| m.deleg_group_top(gen))
                .max()
                .unwrap_or(0)
        };
        let mut rv = self.oracles.row_versions.lock().unwrap();
        let meta = self.meta.clone();
        let group_at = move |gen: u64, first: u64| meta.deleg_group_at(gen, first);
        rv.judge(self.id, &rows, lease_now, &group_now, &group_max, &group_at);
        rv.tick(self.id, lease_now, &group_now);
    }

    /// Plan 43 C0, I1: an answer leaves this node (a `MutateReply` to a
    /// requester when `source` is `None`, else its own client's reply, which
    /// the core says the source of: plan 43 C2a). A sequencer's answer is
    /// judged now, against every store as it is at this emission; a
    /// requester passing another node's answer on is not judged here but
    /// verified at the end of the run (`oracle::end_of_run`).
    fn note_answer(
        &self,
        rid: Rid,
        outcome: &MutateOutcome,
        source: Option<AnswerSource>,
        committed: Option<bool>,
        reply_gen: u64,
    ) {
        use super::oracle::{committed_at_answer, outcome_kind, AckEntry, AnswererState, Expected};
        let Some(kind) = outcome_kind(outcome) else {
            return;
        };
        let reply = source.is_none();
        let super::oracle::Treatment {
            judge,
            relay_from,
            claimed,
            unsourced,
        } = super::oracle::answer_treatment(source);
        if unsourced {
            // This node's own error, decided by no sequencer.
            self.oracles.acks_unsourced.fetch_add(1, Ordering::Relaxed);
        }
        let tick = self.oracles.next_tick();
        let at_ms = self.clock.elapsed_ms();
        let judged = judge.then(|| {
            let mut st = AnswererState::of(&self.core, &self.meta, self.id);
            // A stream this node held that was released since (or whose
            // grant the table no longer lists) keeps the rule its rows were
            // journaled by: a retry answered from the row is `Final` still.
            for g in self.oracles.ever_non_stealable(self.id) {
                if !st.non_stealable_gens.contains(&g) {
                    st.non_stealable_gens.push(g);
                }
            }
            let j = committed_at_answer(&self.oracles, self.id, &st, rid, outcome);
            if kind == super::oracle::OutcomeKind::Ok {
                let lease = self.oracles.bucket.peek_lease();
                if let Some(l) = lease.filter(|l| l.holder == self.id && !l.backups.is_empty()) {
                    let ack = super::oracle::BesideBackup {
                        node: self.id,
                        rid,
                        at_ms,
                        backups: l.backups,
                        judged: j.class,
                    };
                    self.oracles.beside_backup.lock().unwrap().push(ack);
                }
            }
            if reply {
                // ADR-87 (I1r): what another node is told is final rests on
                // the log.
                let members = self.core.hold_roster().map(|(_, m)| m.len());
                self.oracles.ackfix.judge_peer_answer(
                    &self.oracles,
                    &super::ackfix::Emitted {
                        answerer: self.id,
                        rid,
                        outcome,
                        gen: reply_gen,
                        members,
                        at_ms,
                    },
                    &j,
                    &st,
                );
            }
            if j.class == Some(super::oracle::Judged::Singleton) {
                self.oracles.note_singleton_answer(self.id, rid);
            }
            let uncommitted =
                j.class.is_none() && !(j.expected == Expected::Unjournaled && kind.is_refusal());
            // Plan 43 C1-2: the claim of a commit, and the row's own class.
            let rows = self.meta.journal_classes_of_rid(rid).unwrap_or_default();
            // Plan 46 M1.1 step 5: a `Group{Root}` row of a version that lists
            // no member (a successor's re-journaled tail rows carry its own
            // version, the configuration of the journal they are rows of) has
            // no group behind it: its answer rests on the disk alone and is
            // judged as a singleton's.
            let rows: Vec<constellation_meta::RowCommit> = {
                let versions = self.oracles.version_backups.lock().unwrap();
                rows.into_iter()
                    .map(|r| match r {
                        constellation_meta::RowCommit::Group {
                            config_version,
                            on: constellation_authority::core::GroupOn::Root,
                        } if versions.get(&config_version).is_some_and(Vec::is_empty) => {
                            constellation_meta::RowCommit::Singleton { config_version }
                        }
                        r => r,
                    })
                    .collect()
            };
            // (A delegation-group judgement is a transaction of origin
            // `(gen, idx)` with `gen` not 0.)
            let delegated = j.tx.as_ref().is_some_and(|t| t.origin.0 != 0);
            // A refusal no journal carries claims nothing to compare.
            let unjournaled_refusal = j.tx.is_none() && kind.is_refusal();
            if let Some(why) = super::oracle::check_claim(
                claimed,
                committed,
                j.class,
                &rows,
                delegated,
                unjournaled_refusal,
            ) {
                let text = format!(
                    "class claim: node {} answered rid {rid:?} ({}) at t={at_ms} ms: {why} \
                     (journal rows {rows:?}, judged: {})",
                    self.id,
                    kind.name(),
                    j.detail
                );
                if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some() {
                    eprintln!("ORACLE-CLAIM t={at_ms} {text}");
                }
                self.oracles.claim_violations.lock().unwrap().push(text);
            }
            if uncommitted || j.mismatch.is_some() {
                let mut text = format!(
                    "I1 acked_implies_committed: node {} answered rid {rid:?} ({}) at t={at_ms} ms",
                    self.id,
                    kind.name(),
                );
                if uncommitted {
                    text += &format!(
                        ", expected {}, committed by none: {}",
                        j.expected.name(),
                        j.detail
                    );
                }
                if let Some(m) = &j.mismatch {
                    text += &format!("{} but {m}", if uncommitted { ";" } else { "" });
                }
                // `AUTHORITY_SIM_ORACLE_DEBUG=1`: every violation, as judged.
                if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some() {
                    eprintln!("ORACLE-I1 t={at_ms} {text}");
                }
                self.oracles.i1_violations.lock().unwrap().push(text);
            }
            j
        });
        self.oracles.acks.lock().unwrap().push(AckEntry {
            node: self.id,
            rid,
            tick,
            at_ms,
            kind,
            reply,
            relay_from,
            claimed,
            judged,
        });
    }

    /// A `MutateReply` to `to` for its request `req`: judged as the answer
    /// to the rid that request carried.
    fn note_forward_answer(
        &self,
        to: NodeId,
        req: OpId,
        outcome: &MutateOutcome,
        committed: bool,
        gen: u64,
    ) {
        match self.forwards.get(&(to, req)).copied() {
            Some(rid) => self.note_answer(rid, outcome, None, Some(committed), gen),
            None => {
                if super::oracle::outcome_kind(outcome).is_some() {
                    self.oracles.acks_unmapped.fetch_add(1, Ordering::Relaxed);
                    if std::env::var_os("AUTHORITY_SIM_ORACLE_DEBUG").is_some() {
                        eprintln!(
                            "ORACLE-UNMAPPED t={} node {} to {to} req {req:?}: {outcome:?}",
                            self.clock.elapsed_ms(),
                            self.id
                        );
                    }
                }
            }
        }
    }

    /// Retake `Shared::journaled_refusals` when the journal changed.
    ///
    /// Kept incrementally: `refusal_rows` maps the seq of every journal row
    /// carrying a `Refused` to its rid, and a change reads only the rows
    /// past the journal tip of the last read (rows are appended above the
    /// tip, and only a ship's acknowledgement removes them). The rows a
    /// change removed are told by the length: it fell short of the old
    /// length plus the rows read, and then each tracked row is probed
    /// (a refusal's row that is gone was acknowledged out of the journal).
    /// A tip that went down, a length that rose more than the rows read, or
    /// a first read (a restarted node) starts over from the whole journal.
    /// The published set is what a read of the whole journal would give;
    /// `SimConfig::refusal_crosscheck` asserts it on every change.
    fn note_journaled_refusals(&mut self) {
        let seen = (
            Replica::journal_tip(&*self.meta),
            Replica::journal_len(&*self.meta).unwrap_or(0),
        );
        if self.journal_seen == Some(seen) {
            return;
        }
        let prev = self.journal_seen.replace(seen);
        let (tip, len) = seen;
        let (old_tip, old_len) = prev.unwrap_or((0, 0));
        let mut scanned = 0u64;
        let mut start_over = prev.is_none() || tip < old_tip;
        if !start_over {
            // (What sits above the old tip is read again below.)
            self.refusal_rows.retain(|seq, _| *seq <= old_tip);
            let mut read = 0u64;
            if tip > old_tip {
                let (n, rows) = self.read_refusals_from(old_tip + 1);
                scanned += n;
                read = rows;
            }
            let expected = old_len + read;
            if len > expected {
                start_over = true;
            } else if len < expected {
                let tracked: Vec<(u64, Rid)> = self
                    .refusal_rows
                    .range(..=old_tip)
                    .map(|(seq, rid)| (*seq, *rid))
                    .collect();
                for (seq, rid) in tracked {
                    let (row, n) = Self::journal_row(&self.meta, seq);
                    scanned += n;
                    let alive = matches!(
                        row,
                        Some(constellation_meta::LogRecord::Refused { rid: r, .. }) if r == rid
                    );
                    if !alive {
                        self.refusal_rows.remove(&seq);
                    }
                }
            }
        }
        if start_over {
            self.refusal_rows.clear();
            scanned += self.read_refusals_from(0).0;
        }
        {
            let mut scan = self.oracles.journal_scan.lock().unwrap();
            let c = scan.entry(self.id).or_default();
            c.0 += scanned;
            // (A first read has no earlier tip: the rows it finds are not new.)
            if prev.is_some() {
                c.1 += tip.saturating_sub(old_tip);
            }
        }
        let refusals: BTreeSet<Rid> = self.refusal_rows.values().copied().collect();
        if self.oracles.refusal_crosscheck.load(Ordering::Relaxed) {
            let full: BTreeSet<Rid> = Replica::journal_txs_from(&*self.meta, 0, usize::MAX)
                .into_iter()
                .flat_map(|tx| tx.records)
                .filter_map(|rec| match rec {
                    constellation_meta::LogRecord::Refused { rid, .. } => Some(rid),
                    _ => None,
                })
                .collect();
            assert_eq!(
                refusals, full,
                "node {}: the incremental refusal set differs from the journal's (tip {tip}, \
                 length {len}, last read {prev:?})",
                self.id
            );
        }
        *self.shared.journaled_refusals.lock().unwrap() = refusals;
    }

    /// Track the `Refused` rows of the journal from `from` up. Returns the
    /// rows read (probes included) and the rows the journal gave from `from`.
    fn read_refusals_from(&mut self, from: u64) -> (u64, u64) {
        let mut read = 0u64;
        let txs = Replica::journal_txs_from(&*self.meta, from, usize::MAX);
        let mut scanned = 0u64;
        for tx in txs {
            let n = tx.records.len() as u64;
            scanned += n;
            read += n;
            self.oracles.journaled.lock().unwrap().note(&tx);
            if !tx
                .records
                .iter()
                .any(|r| matches!(r, constellation_meta::LogRecord::Refused { .. }))
            {
                continue;
            }
            if n == tx.last + 1 - tx.first {
                for (i, rec) in tx.records.iter().enumerate() {
                    if let constellation_meta::LogRecord::Refused { rid, .. } = rec {
                        self.refusal_rows.insert(tx.first + i as u64, *rid);
                    }
                }
            } else {
                // Rows missing inside the transaction: the records do not
                // say which seqs they are; read the rows one by one.
                for seq in tx.first..=tx.last {
                    let (row, m) = Self::journal_row(&self.meta, seq);
                    scanned += m;
                    if let Some(constellation_meta::LogRecord::Refused { rid, .. }) = row {
                        self.refusal_rows.insert(seq, rid);
                    }
                }
            }
        }
        (scanned, read)
    }

    /// The journal row at `seq` (`None`: gone) and the rows read for it.
    fn journal_row(meta: &Meta, seq: u64) -> (Option<constellation_meta::LogRecord>, u64) {
        let txs = Replica::journal_txs_from(meta, seq, 1);
        match txs.into_iter().next() {
            Some(tx) if tx.first == seq && !tx.records.is_empty() => {
                let n = tx.records.len() as u64;
                (tx.records.into_iter().next(), n)
            }
            _ => (None, 0),
        }
    }

    /// `Core::handle` for this node's meta, and the sealed-tail gates' sample
    /// right after it: a re-ship runs in any event, and a crash or the end of
    /// the run before the next main-loop step must not lose its counters, the
    /// rows it judged or what this node's answers rested on.
    /// R2 (`FaultKind::DarkOnAnswer`): when this step sends the armed peer
    /// the `Accepted` answer of one of its forwards and the draw takes it,
    /// cut the node from every other node before the step's sends leave, so
    /// the answer (and whatever else the step sends, its stream's frames
    /// included) is lost, and heal the cuts after the drawn length.
    fn dark_on_answer(&mut self, actions: &[Action]) {
        let mut armed = self.shared.dark_on_answer.lock().unwrap();
        let Some(arm) = armed.as_mut() else {
            return;
        };
        let answered: Vec<Rid> = actions
            .iter()
            .filter_map(|a| match a {
                Action::Send {
                    to,
                    msg:
                        PeerMsg::MutateReply {
                            req,
                            outcome: MutateOutcome::Accepted { .. },
                            ..
                        },
                } if *to == arm.peer => arm.reqs.get(req).copied(),
                _ => None,
            })
            .collect();
        let seed = self.shared.seed;
        let Some(rid) = answered
            .into_iter()
            .find(|rid| r2_draw(seed, *rid, 1, 1_000) < arm.permille)
        else {
            return;
        };
        let (lo, hi) = arm.ms;
        let ms = lo + r2_draw(seed, rid, 2, hi.saturating_sub(lo) + 1);
        let others = arm.others.clone();
        let peer = arm.peer;
        let (blip, leak_ms) = (arm.blip, arm.leak_ms);
        // (The answer itself still goes out, and is lost at the cut, so the
        // oracles see its emission; the leak is a copy.)
        let leaked: Option<PeerMsg> = leak_ms.and_then(|_| {
            actions.iter().find_map(|a| match a {
                Action::Send {
                    to,
                    msg: msg @ PeerMsg::MutateReply { req, .. },
                } if *to == peer && arm.reqs.get(req) == Some(&rid) => Some(msg.clone()),
                _ => None,
            })
        });
        *armed = None;
        drop(armed);
        let executed = self.meta.completed_position(rid).ok().flatten().is_some()
            || self.meta.recent_outcome(rid).is_some();
        *self.shared.dark_fired.lock().unwrap() = Some(DarkFire {
            rid,
            peer,
            ms,
            executed,
        });
        let me = self.id;
        for &o in &others {
            self.bus.set_partition(me, o, true);
        }
        if let (Some(msg), Some(extra)) = (leaked, leak_ms) {
            self.bus.send_through_cut(me, peer, msg, extra);
        }
        let bus = self.bus.clone();
        tokio::spawn(async move {
            let mut slept = 0;
            debug_assert!(
                blip.is_none_or(|b| b.1 + b.2 < ms),
                "a blip {blip:?} that does not fit in {ms} ms of darkness"
            );
            if let Some((n, after, len)) = blip.filter(|b| b.1 + b.2 < ms) {
                tokio::time::sleep(std::time::Duration::from_millis(after)).await;
                bus.set_partition(me, n, false);
                tokio::time::sleep(std::time::Duration::from_millis(len)).await;
                bus.set_partition(me, n, true);
                slept = after + len;
            }
            tokio::time::sleep(std::time::Duration::from_millis(ms - slept)).await;
            for o in others {
                bus.set_partition(me, o, false);
            }
        });
    }

    fn core_handle(&mut self, now: constellation_authority::Now, event: Event) -> Vec<Action> {
        if self.lose_candidate_acks
            && matches!(&event, Event::Peer { from, msg: PeerMsg::BackupAck { .. } }
                if !self.core.lease().backups().contains(from))
        {
            return Vec::new();
        }
        let meta = self.meta.clone();
        let out = self.core.handle(now, event, &*meta);
        self.note_backup_gap(now);
        self.sample_gate();
        self.note_peer_runs();
        self.oracles.r2_note_store(self.id, &self.meta);
        out
    }

    fn note_backup_gap(&mut self, now: constellation_authority::Now) {
        if !self.keeps_backups {
            return;
        }
        if !self.core.backup_wanted_unlisted(now) {
            self.backup_gap_since = None;
            return;
        }
        let since = *self.backup_gap_since.get_or_insert(now.wait);
        let mut worst = self.oracles.backup_gap_ms.lock().unwrap();
        let worst = worst.entry(self.id).or_default();
        *worst = (*worst).max(now.wait.since(since));
    }

    /// R2X (2.2): a peer's non-settle forward arrives; it is a run to watch
    /// for unless this store already holds the rid's outcome (a dedup
    /// answer runs nothing).
    fn note_peer_forward(&mut self, event: &Event) {
        if let Event::Peer {
            from,
            msg:
                PeerMsg::MutateRequest {
                    rid,
                    settle: false,
                    routed_gen,
                    ..
                },
        } = event
        {
            if *from != self.id && !super::oracle::holds_outcome(&self.meta, *rid) {
                self.pending_peer_fwd.insert(*rid, (*from, *routed_gen));
            }
        }
    }

    /// R2X (2.2), after every step whatever its event (a parked forward
    /// runs on a later timer or release step): a pending forward whose rid
    /// this store now holds from a same-tenure execution, not from the log,
    /// ran here (`PeerExec`); one whose outcome came another way did not.
    fn note_peer_runs(&mut self) {
        if self.pending_peer_fwd.is_empty() {
            return;
        }
        let meta = self.meta.clone();
        let mut ran = Vec::new();
        self.pending_peer_fwd.retain(|rid, (from, gen)| {
            if !super::oracle::holds_outcome(&meta, *rid) {
                return true;
            }
            // (A store that cannot say where the row came from records no
            // run: R2X then fails closed.)
            let local = meta.recent_outcome(*rid).is_some()
                && matches!(meta.outcome_from_log(*rid), Ok(false));
            if local {
                ran.push((*rid, *from, *gen));
            }
            false
        });
        for (rid, from, gen) in ran {
            self.oracles.note_peer_exec(self.id, from, rid, gen);
            let mut armed = self.shared.lose_after_peer_exec.lock().unwrap();
            if armed.is_some_and(|arm| arm.peer == from) && self.lose_pending.is_none() {
                *armed = None;
                self.lose_pending = Some(rid);
            }
        }
    }

    /// Mirror the gate counters, the released seq and the judged rows into
    /// `Oracles::gate` (the verdict reads the sums over every incarnation).
    fn sample_gate(&mut self) {
        self.oracles.gate.note_step(
            self.id,
            super::check::GateCounts::of(&self.core.stats),
            &mut self.gate_seen,
            self.core.released_through(),
            self.core.take_beyond_gap_notes(),
        );
        let drops = self.core.take_claim_drops();
        self.oracles.claim_drops.lock().unwrap().extend(drops);
    }

    /// M12 round 2: the daemon's FUSE fast path (`SimConfig::fast_path`).
    /// A client op of a node whose lease is open for a new mutation, and
    /// which holds no delegation and is not acknowledgement-gated,
    /// executes here, outside the core, exactly as
    /// `view::View::mutate_op_rebasable_with_rid` does: admitted by
    /// `Meta::root_fast_path` (`Checked`) or blindly (`Unchecked`), then
    /// `execute_mutate`, the acknowledgement fed to the core as
    /// `Event::Activity` and the keys to the placement. `None`: not a
    /// fast-path op; the core handles the event.
    fn fast_path(
        &mut self,
        now: constellation_authority::Now,
        event: &Event,
    ) -> Option<Vec<Action>> {
        use super::run::FastPath;
        if let Event::Submit {
            rid,
            op,
            policy: Policy::Client,
            tag,
        } = event
        {
            if !tag.is_empty() && self.held.is_none() {
                if let Some(actions) = self.delegate_hold(now, *rid, op, tag) {
                    return Some(actions);
                }
            }
        }
        if self.fast_path == FastPath::Off {
            return None;
        }
        let Event::Submit {
            rid,
            op,
            policy: Policy::Client,
            tag,
        } = event
        else {
            return None;
        };
        let cfg = self.core.config();
        let epoch = self.core.lease().new_mutation_epoch(now, cfg)?;
        if self.core.lease().releasing
            || (self.core.ack_gated() && !self.plant_ungated_fast_path)
            || !self.core.deleg_view().mine.is_empty()
        {
            return None;
        }
        let admission = match self.fast_path {
            FastPath::Checked => Some(self.meta.root_fast_path(op)?),
            _ => None,
        };
        // F1 (`WriterLockHold`): this write waits for the writer lock
        // behind a slow writer, past its check. (The delegation gate is
        // not held across the wait: the configurations that hold writes
        // delegate nothing.)
        if !tag.is_empty() && self.held.is_none() {
            let hold = self.shared.hold_next.lock().unwrap().take();
            if let Some((core_ms, write_ms)) = hold {
                drop(admission);
                return Some(self.hold_write(now, *rid, op, tag, epoch, core_ms, write_ms));
            }
        }
        constellation_meta::clear_last_journaled();
        let outcome = outcome_of(
            constellation_meta::locks::TokenPath::Local
                .scope(|| constellation_meta::execute_tagged(&self.meta, op, Some(*rid), tag, now)),
            epoch,
        );
        let journaled = constellation_meta::take_last_journaled();
        drop(admission);
        // Plan 43 C2f review (D5), as the engine's fast path
        // (`fast_ack_target`): a row journaled `Lone` or non-stealable is
        // answered at once only while the core says the node may answer
        // alone; otherwise the op is in doubt, by rid through the core.
        let session = self.meta.session();
        if journaled.is_some_and(|r| !r.class.gated()) && !session.durable_lone_ok() {
            session.count_ungated_unexpected();
            self.step_now = now;
            return Some(self.core_handle(
                now,
                Event::SubmitInDoubt {
                    rid: *rid,
                    op: op.clone(),
                    policy: Policy::Client,
                    tag: tag.clone(),
                },
            ));
        }
        if let Some(actions) = self.stale_root_ack(now, *rid, op, tag, &outcome) {
            return Some(actions);
        }
        Some(self.fast_path_done(now, *rid, op, outcome, None))
    }

    /// ADR-52, as the engine's `fast_ack_target`: the root's own write is a
    /// singleton's row answered at once only while the lease is still
    /// usable on a reading taken now (the write was admitted on the step's
    /// `now`, or waited for the writer lock past it). Otherwise in doubt,
    /// by rid through the core, which dedups it.
    fn stale_root_ack(
        &mut self,
        now: constellation_authority::Now,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
        outcome: &MutateOutcome,
    ) -> Option<Vec<Action>> {
        // The row's own journaled class, as the engine reads it
        // (`take_last_journaled`): the configuration may have changed since
        // it was journaled (a peer joined), which `root_commit` would show.
        let class = constellation_authority::Replica::journal_class_of_rid(&*self.meta, rid)
            .map(|(_, class)| class)
            .unwrap_or_else(|| {
                self.core
                    .root_commit(constellation_authority::core::Asker::Own)
            });
        if !matches!(outcome, MutateOutcome::Accepted { .. })
            || !class.is_singleton()
            || self.core.config().stale_lease_hold_off
            || self
                .core
                .lease()
                .usable(self.clock.now(), self.core.config())
        {
            return None;
        }
        self.meta.session().count_fast_ack_stale_lease();
        self.step_now = now;
        Some(self.core_handle(
            now,
            Event::SubmitInDoubt {
                rid,
                op: op.clone(),
                policy: Policy::Client,
                tag: tag.clone(),
            },
        ))
    }

    /// F1: start the held write (`HeldWrite`) and stall the core's next
    /// step behind the same writer. Refused by its check before the
    /// wait, it is answered at once.
    #[allow(clippy::too_many_arguments)]
    fn hold_write(
        &mut self,
        now: constellation_authority::Now,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
        epoch: u64,
        core_ms: u64,
        write_ms: u64,
    ) -> Vec<Action> {
        let (phase_tx, phase) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel::<bool>();
        let rt = tokio::runtime::Handle::current();
        let thread = {
            let (meta, op, tag) = (self.meta.clone(), op.clone(), tag.clone());
            let checked = phase_tx.clone();
            let clock = self.clock.clone();
            std::thread::spawn(move || {
                // The node's clock is the runtime's paused one.
                let _rt = rt.enter();
                constellation_meta::set_before_write_hook_for_tests(Some(Box::new(move || {
                    let _ = checked.send(HeldPhase::Checked);
                    go_rx.recv().unwrap_or(false)
                })));
                let r = constellation_meta::locks::TokenPath::Local
                    .scope(|| constellation_meta::execute_tagged(&meta, &op, Some(rid), &tag, now));
                constellation_meta::set_before_write_hook_for_tests(None);
                let _ = phase_tx.send(HeldPhase::Done(
                    outcome_of(r, epoch),
                    None,
                    clock.elapsed_ms(),
                ));
            })
        };
        let mut held = HeldWrite {
            rid,
            op: op.clone(),
            epoch,
            deleg: None,
            class: None,
            journaled: Default::default(),
            refused: Default::default(),
            tag: tag.clone(),
            shared: self.shared.clone(),
            release_at: tokio::time::Instant::now() + std::time::Duration::from_millis(write_ms),
            go: Some(go),
            phase,
            thread: Some(thread),
        };
        match held.phase.recv() {
            Ok(HeldPhase::Checked) => {
                tracing::debug!(
                    node = self.id,
                    ?rid,
                    core_ms,
                    write_ms,
                    "sim: a tagged fast-path write passed its check and waits for the writer lock"
                );
                self.shared.held_writes.fetch_add(1, Ordering::Relaxed);
                *self.shared.stall_next.lock().unwrap() = Some(core_ms);
                self.held = Some(held);
                Vec::new()
            }
            Ok(HeldPhase::Done(outcome, _, _)) => {
                held.go = None;
                if let Some(t) = held.thread.take() {
                    t.join().expect("held write thread");
                }
                if let Some(actions) = self.stale_root_ack(now, rid, op, tag, &outcome) {
                    return actions;
                }
                self.fast_path_done(now, rid, op, outcome, None)
            }
            Err(_) => panic!("held write thread vanished"),
        }
    }

    /// F1 (`WriterLockHold` on a delegate): the delegate's own client's
    /// write under a lock another sequencer minted, on the delegate's
    /// fast path (`View`'s `delegate_execute`), held *inside* its
    /// transaction — checked at the write, pinned, the writer lock held —
    /// as a slow commit keeps it. The core goes on; the first writer that
    /// waits for the lock (a settle, a segment, a forward) lets it commit
    /// first, as it would wait for it. `None`: no hold armed, or the op is
    /// not this delegate's to execute here.
    fn delegate_hold(
        &mut self,
        now: constellation_authority::Now,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
    ) -> Option<Vec<Action>> {
        if self.shared.hold_next.lock().unwrap().is_none() {
            return None;
        }
        // The inodes the op takes away or moves count, as in the engine's
        // fast path (`DelegateView::admit_for`).
        let keys = TouchSet::from_op_in_names(
            op,
            &|p, n| Replica::lookup_ino(&*self.meta, p, n),
            &|i, limit| Replica::names_of_ino(&*self.meta, i, limit),
        );
        let constellation_meta::delegation::Ownership::Delegated(d) =
            self.meta.resolve_ownership(&keys)
        else {
            return None;
        };
        if d.node != self.id {
            return None;
        }
        let gen = d.gen;
        let view = self.core.deleg_view();
        if !view
            .mine
            .iter()
            .any(|m| m.1 == gen && !m.3 && now.wall.0 < m.2)
        {
            return None;
        }
        let session = self.meta.session();
        let deps = session.deps().filter(|dp| session.reaches(dp))?;
        // The class the core has published for the generation, read at the
        // admission as the engine's fast path does: the row is journaled
        // with it and the answer says it and waits by it.
        let row_class = session.deleg_row_class(gen)?;
        let class = row_class;
        let journaled: Arc<Mutex<Option<constellation_meta::RowCommit>>> = Default::default();
        let refused = Arc::new(AtomicBool::new(false));
        let (_, write_ms) = self.shared.hold_next.lock().unwrap().take()?;
        let epoch = self.core.ship().max_epoch.max(1);
        let (phase_tx, phase) = std::sync::mpsc::channel();
        let (go, go_rx) = std::sync::mpsc::channel::<bool>();
        let (committed_tx, committed) = std::sync::mpsc::channel::<u64>();
        let rt = tokio::runtime::Handle::current();
        let thread = {
            let (meta, op, tag) = (self.meta.clone(), op.clone(), tag.clone());
            let journaled = journaled.clone();
            let refused = refused.clone();
            let checked = phase_tx.clone();
            let mut go_rx = Some(go_rx);
            let clock = self.clock.clone();
            std::thread::spawn(move || {
                let _rt = rt.enter();
                constellation_meta::write_check_hook::set(Some(Box::new(move |at| {
                    if at != constellation_meta::write_check_hook::At::Pinned {
                        return true;
                    }
                    let _ = checked.send(HeldPhase::Checked);
                    go_rx.take().is_none_or(|rx| rx.recv().unwrap_or(false))
                })));
                // As the engine's fast path journals it: the row is classed
                // under the writer lock, by what the core has published and
                // by the row's own place in the stream.
                let r = {
                    constellation_meta::clear_last_journaled();
                    let r = meta.delegate_execute_admitted(
                        &op,
                        Some(rid),
                        gen,
                        deps,
                        &tag,
                        now,
                        Box::new(|| true),
                    );
                    *journaled.lock().unwrap() =
                        constellation_meta::take_last_journaled().map(|j| j.class);
                    if matches!(r, Err(constellation_meta::MetaError::NotAdmitted)) {
                        refused.store(true, Ordering::Relaxed);
                    }
                    r
                };
                constellation_meta::write_check_hook::set(None);
                let at = clock.elapsed_ms();
                let _ = committed_tx.send(at);
                let idx = r.as_ref().ok().map(|(_, idx)| *idx);
                let _ = phase_tx.send(HeldPhase::Done(
                    outcome_of(r.map(|(records, _)| records), epoch),
                    idx,
                    at,
                ));
            })
        };
        let tid = thread.thread().id();
        let mut held = HeldWrite {
            rid,
            op: op.clone(),
            epoch,
            deleg: Some(gen),
            class: Some(class),
            journaled: journaled.clone(),
            refused: refused.clone(),
            tag: tag.clone(),
            shared: self.shared.clone(),
            release_at: tokio::time::Instant::now() + std::time::Duration::from_millis(write_ms),
            go: None,
            phase,
            thread: Some(thread),
        };
        match held.phase.recv() {
            Ok(HeldPhase::Checked) => {
                tracing::debug!(
                    node = self.id,
                    ?rid,
                    gen,
                    write_ms,
                    "sim: a delegate's tagged write is pinned in its transaction (a slow commit)"
                );
                *self.shared.held_ctl.lock().unwrap() = Some(HeldCtl {
                    go,
                    committed,
                    thread: tid,
                });
                // Cut from every other node (the root first among them):
                // nothing reaches it that would make it write, so the held
                // commit lasts until the node's own next writer.
                let cut = self.shared.hold_partition.lock().unwrap().take();
                if let Some((_, ms)) = cut.filter(|(_, ms)| *ms > 0) {
                    let me = self.id;
                    let others: Vec<NodeId> =
                        self.bus.nodes().into_iter().filter(|n| *n != me).collect();
                    for n in &others {
                        self.bus.set_partition(me, *n, true);
                    }
                    let bus = self.bus.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                        for n in others {
                            bus.set_partition(me, n, false);
                        }
                    });
                }
                self.shared.held_writes.fetch_add(1, Ordering::Relaxed);
                self.held = Some(held);
                Some(Vec::new())
            }
            Ok(HeldPhase::Done(outcome, idx, _)) => {
                if let Some(t) = held.thread.take() {
                    t.join().expect("held write thread");
                }
                if refused.load(Ordering::Relaxed) {
                    // Refused unwritten: the core orders it.
                    return None;
                }
                if let Some(idx) = idx {
                    session.note_stream(gen, idx);
                }
                let class = journaled.lock().unwrap().unwrap_or(class);
                Some(self.delegate_done(now, rid, op, tag, outcome, gen, idx, class))
            }
            Err(_) => panic!("held write thread vanished"),
        }
    }

    /// F1: the held write's turn came: it runs its transaction now.
    fn release_held(&mut self) {
        let Some(held) = self.held.take() else {
            return;
        };
        let (rid, op) = (held.rid, held.op.clone());
        let _ = held.epoch;
        let deleg = held.deleg;
        let journaled = held.journaled.clone();
        let refused = held.refused.clone();
        let class = held.class;
        let tag = held.tag.clone();
        let (outcome, idx, landed_at) = held.finish();
        // The outcome is processed in the driver step that follows the one
        // the commit returned in (`next_event`); any simulated time between
        // is the sim's own lateness, which the engine does not have.
        self.shared.held_committed_at.lock().unwrap().take();
        let now_ms = self.clock.elapsed_ms();
        // Excused only when the commit landed inside the pause: the step
        // that follows the commit does not run while the node is paused. A
        // commit that landed before the pause began was due earlier.
        let paused = pause_excuses(self.last_pause_ms, landed_at);
        if deleg.is_some() && now_ms > landed_at && !paused {
            self.shared
                .held_processed_late
                .fetch_add(1, Ordering::Relaxed);
        }
        if refused.load(Ordering::Relaxed) {
            // Refused unwritten at the journaling (the configuration changed
            // while the write was held): through the core, as the engine
            // does.
            tracing::debug!(
                node = self.id,
                ?rid,
                "sim: the held write was refused; through the core"
            );
            self.ready.push_back(Event::Submit {
                policy: Policy::Client,
                rid,
                op,
                tag,
            });
            return;
        }
        let class = match (deleg, class) {
            (Some(_), Some(class)) => Some(journaled.lock().unwrap().unwrap_or(class)),
            _ => class,
        };
        match &outcome {
            MutateOutcome::LockLapsed => {
                self.shared.held_refused.fetch_add(1, Ordering::Relaxed);
            }
            MutateOutcome::Accepted { .. } => {
                self.shared.held_accepted.fetch_add(1, Ordering::Relaxed);
                // When it landed: a writer may have let it commit before
                // its time (`Shared::held_ctl`).
                self.shared
                    .landed
                    .lock()
                    .unwrap()
                    .push(super::locks::Landing {
                        rid,
                        at: landed_at,
                        row: deleg.zip(idx),
                    });
            }
            _ => {}
        }
        if let (Some(gen), Some(idx)) = (deleg, idx) {
            self.meta.session().note_stream(gen, idx);
        }
        tracing::debug!(node = self.id, ?rid, ?outcome, "sim: the held write ran");
        let now = self.clock.now();
        let actions = match (deleg, class) {
            (Some(gen), Some(class)) => {
                self.delegate_done(now, rid, &op, &tag, outcome, gen, idx, class)
            }
            _ => match self.stale_root_ack(now, rid, &op, &tag, &outcome) {
                Some(actions) => actions,
                None => self.fast_path_done(now, rid, &op, outcome, None),
            },
        };
        self.dispatch(actions);
    }

    /// The fast path's answer to an op it executed: the acknowledgement
    /// to the core and the reply. `deleg`: the class a delegate's write was
    /// journaled with, which the answer says (`None`: the root's own write,
    /// of the class the core gives such answers now).
    fn fast_path_done(
        &mut self,
        now: constellation_authority::Now,
        rid: Rid,
        op: &MutateOp,
        outcome: MutateOutcome,
        deleg: Option<constellation_meta::RowCommit>,
    ) -> Vec<Action> {
        let mut class = match deleg {
            Some(class) => class,
            None => self
                .core
                .root_commit(constellation_authority::core::Asker::Own),
        };
        if self.plant_claim_root_group_on_lone && class.is_singleton() {
            class = constellation_meta::RowCommit::group(
                class.config_version().unwrap_or(0),
                constellation_authority::core::GroupOn::Root,
            );
        }
        self.shared
            .fast_path_executed
            .fetch_add(1, Ordering::Relaxed);
        self.core
            .place_note_local(&[TouchSet::from_op(op)], &*self.meta);
        self.step_now = now;
        let mut actions = self.core_handle(
            now,
            Event::Activity {
                last_write: now.wait,
                acked_seqs: vec![rid.seq],
            },
        );
        actions.push(Action::Reply {
            rid,
            reply: ClientReply::Outcome(outcome),
            source: AnswerSource::Sequenced(class),
        });
        actions
    }

    /// Plan 43 C2d: a delegate's fast-path write is over (`idx`: the stream
    /// index it journaled; `None`: refused, nothing journaled). A row whose
    /// class waits (`DelegateNodeGroup`, `Archive`) is answered once its group
    /// holds it (`poll_fast_waits`), as the engine's thread waits in
    /// `wait_deleg_durable`; `Lone` and `NonStealable` rows at once.
    #[allow(clippy::too_many_arguments)]
    fn delegate_done(
        &mut self,
        now: constellation_authority::Now,
        rid: Rid,
        op: &MutateOp,
        tag: &LockTag,
        outcome: MutateOutcome,
        gen: u64,
        idx: Option<u64>,
        class: constellation_meta::RowCommit,
    ) -> Vec<Action> {
        // (ADR-132: the published rule is read again after the commit, as in the
        // engine.)
        let waits = class.gated()
            || self
                .meta
                .session()
                .deleg_row_class(gen)
                .is_none_or(|c| c.gated());
        match idx {
            Some(idx) if waits && matches!(outcome, MutateOutcome::Accepted { .. }) => {
                self.shared.fast_waited.fetch_add(1, Ordering::Relaxed);
                self.fast_waits.push(FastWait {
                    rid,
                    op: op.clone(),
                    tag: tag.clone(),
                    outcome,
                    gen,
                    idx,
                    class,
                    deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(30),
                });
                Vec::new()
            }
            _ => self.fast_path_done(now, rid, op, outcome, Some(class)),
        }
    }

    /// Plan 43 C2d: the waits of the delegate's fast-path writes, against
    /// the watermark the core published (`wait_deleg_durable` with no
    /// budget): answered once the group holds the row; in doubt, resubmitted
    /// by rid to the core, when the generation was lost or the budget ran
    /// out.
    fn poll_fast_waits(&mut self) {
        if self.fast_waits.is_empty() {
            return;
        }
        let meta = self.meta.clone();
        let session = meta.session();
        let now = self.clock.now();
        for w in std::mem::take(&mut self.fast_waits) {
            let wait = session.wait_deleg_durable(w.gen, w.idx, std::time::Duration::ZERO);
            let expired = tokio::time::Instant::now() >= w.deadline;
            match wait {
                constellation_meta::DurableWait::Durable(_) => {
                    self.shared.fast_answered.fetch_add(1, Ordering::Relaxed);
                    let actions = self.fast_path_done(now, w.rid, &w.op, w.outcome, Some(w.class));
                    self.dispatch(actions);
                }
                constellation_meta::DurableWait::Lost
                | constellation_meta::DurableWait::Ungated
                | constellation_meta::DurableWait::Unexpected => self.resubmit_in_doubt(now, w),
                constellation_meta::DurableWait::TimedOut if expired => {
                    self.resubmit_in_doubt(now, w)
                }
                constellation_meta::DurableWait::TimedOut => self.fast_waits.push(w),
            }
        }
    }

    /// The op comes back through the core under its rid, which dedups it
    /// against the row it journaled and answers when that row is committed.
    fn resubmit_in_doubt(&mut self, now: constellation_authority::Now, w: FastWait) {
        self.step_now = now;
        let actions = self.core_handle(
            now,
            Event::SubmitInDoubt {
                rid: w.rid,
                op: w.op,
                policy: Policy::Client,
                tag: w.tag,
            },
        );
        self.dispatch(actions);
    }

    /// The negative control (`SimConfig::backup_acks_unpersisted`): once
    /// this node sealed an epoch (for a claimant, itself included), the rows
    /// it acknowledged of that epoch and older are found never persisted:
    /// its tail and member copies of them are gone before anything the seal
    /// produced leaves the node or is re-shipped.
    fn lose_unpersisted_copies(&mut self) {
        if !self.backup_acks_unpersisted {
            return;
        }
        // (A read fault reads as nothing sealed: the next dispatch looks again.)
        let sealed = self.meta.backup_sealed_epoch().unwrap_or(0);
        if sealed <= self.unpersisted_through {
            return;
        }
        self.meta
            .backup_trim(sealed.saturating_add(1), 0, &[])
            .expect("the negative control's trim");
        for e in self.meta.member_copy_epochs().unwrap_or_default() {
            if e <= sealed {
                self.meta
                    .member_copy_drop(e)
                    .expect("the negative control's member copy drop");
            }
        }
        self.unpersisted_through = sealed;
    }

    /// The obligation's negative control
    /// (`SimConfig::copies_lost_after_judged`): every answer the oracle
    /// judged committed by epoch `e`'s group since this node last looked
    /// costs this node, if it answered it or is one of the group's backups,
    /// its tails and member copies through `e`.
    fn lose_copies_after_judged(&mut self) {
        if !self.copies_lost_after_judged {
            return;
        }
        let judged: Vec<super::oracle::EpochGroupAnswer> = {
            let all = self.oracles.root_group_by_epoch.lock().unwrap();
            all.get(self.judged_lost..).unwrap_or_default().to_vec()
        };
        self.judged_lost += judged.len();
        for a in judged {
            if a.answerer != self.id && !a.backups.contains(&self.id) {
                continue;
            }
            self.meta
                .backup_trim(a.epoch.saturating_add(1), 0, &[])
                .expect("the negative control's trim");
            // (A read fault reads as no member copy: nothing more to lose.)
            for e in self.meta.member_copy_epochs().unwrap_or_default() {
                if e <= a.epoch {
                    self.meta
                        .member_copy_drop(e)
                        .expect("the negative control's member copy drop");
                }
            }
        }
    }

    /// ADR-88 `echo_bound_true_time`: publishes this node's own ops'
    /// promises, then judges every forward an echo bound here against its
    /// requester's, in true time (both nodes' clocks are known to the
    /// simulation). The proof: this node's HONOUR reaches `run_by + m`
    /// before the requester may answer the rid in doubt, and HONOUR never
    /// runs slower than true time, so true time at `run_by` is at most
    /// `run_by - now` ahead and the requester's promise must still be a
    /// margin (less the readings' rounding) beyond it.
    fn audit_echo_bounds(&mut self) {
        {
            let mut promises = self.oracles.echo_promises.lock().unwrap();
            for (rid, until) in self.core.echo_promises() {
                if rid.node != self.id {
                    continue;
                }
                if promises.get(&rid).is_none_or(|(_, held)| *held < until) {
                    promises.insert(rid, (self.clock.clone(), until));
                }
            }
        }
        let bounds = self.core.take_echo_bounds();
        if bounds.is_empty() {
            return;
        }
        let margin = i64::try_from(self.core.config().expiry_margin_ms).unwrap_or(i64::MAX);
        let tokio_now = tokio::time::Instant::now();
        let promises = self.oracles.echo_promises.lock().unwrap();
        let mut audit = self.oracles.echo_audit.lock().unwrap();
        for b in bounds {
            let Some((rclock, until)) = promises.get(&b.rid) else {
                audit.unmatched += 1;
                continue;
            };
            let at = rclock.instant_at_wait(*until);
            let promise_left_ms = if at >= tokio_now {
                i64::try_from((at - tokio_now).as_millis()).unwrap_or(i64::MAX)
            } else {
                -i64::try_from((tokio_now - at).as_millis()).unwrap_or(i64::MAX)
            };
            // The reading at this dispatch, not the step's: a stalled step
            // (`StallStep`) decides with the `now` it took before the
            // stall, and a forward bound then is judged again on a fresh
            // reading right before it runs (`echo_gate`), so what the proof
            // must cover is the time left now.
            let exec_left_ms = b.run_by.0 - self.clock.peek_honour().0;
            let slack = promise_left_ms - exec_left_ms;
            audit.checked += 1;
            audit.min_slack_ms = audit.min_slack_ms.min(slack);
            // (The readings are whole ms and the rates within the budget:
            // a few ms of the margin.)
            if slack < margin - ECHO_AUDIT_ROUNDING_MS {
                audit.violations.push(format!(
                    "echo_bound_true_time: rid {:?} forwarded by node {} was bound at node {} to run                      before run_by {:?} (now {:?}, {exec_left_ms} ms), while its requester may answer                      in doubt in {promise_left_ms} ms: slack {slack} ms, margin {margin} ms",
                    b.rid, b.from, self.id, b.run_by, b.at
                ));
            }
        }
    }

    fn dispatch(&mut self, actions: Vec<Action>) {
        self.audit_echo_bounds();
        // ADR-87 (`LoseAfterPeerExec`): the step that ran the peer's forward
        // sends all it sends but its streams' frames, then the node is lost.
        let lost_rid = self.lose_pending.take();
        let actions: Vec<Action> = if lost_rid.is_some() {
            actions
                .into_iter()
                .filter(|a| {
                    !matches!(
                        a,
                        Action::Send {
                            msg: PeerMsg::DelegateStream { .. },
                            ..
                        }
                    )
                })
                .collect()
        } else {
            actions
        };
        self.lose_unpersisted_copies();
        self.lose_copies_after_judged();
        // ADR-55: a release the root's holder side sent to its root side is
        // a release by the holder like any other.
        // ADR-56: the root's handover requests and grants, dated by the run.
        let hand = self.core.take_hand_events();
        if !hand.is_empty() {
            let at_ms = self.clock.elapsed_ms();
            // The step's own wait reading: the stamp the core put on the
            // event (an op's flight and a release are timed on it).
            let wait_ms = (self.step_now.boot.id, self.step_now.wait.0);
            let mut events = self.oracles.hand_events.lock().unwrap();
            events.extend(hand.into_iter().map(|e| (at_ms, wait_ms, self.id, e)));
        }
        for (gen, whole, dirs) in self.core.take_self_releases() {
            if self.meta.session().void_cut(gen).is_none() {
                self.oracles.released_before_end.lock().unwrap().insert(gen);
            }
            let mut sent = self.oracles.sticky_released.lock().unwrap();
            let e = sent.entry(gen).or_default();
            e.whole |= whole;
            e.dirs.extend(dirs);
        }
        let mut reported = Vec::new();
        for action in actions {
            match action {
                Action::Reply { rid, reply, source } => {
                    self.oracles
                        .ackfix
                        .note_end(self.id, rid, self.clock.elapsed_ms());
                    match &reply {
                        ClientReply::InDoubt => {
                            let applied = Replica::applied_seq(&*self.meta).unwrap_or(0);
                            let tick = self.oracles.next_tick();
                            self.shared
                                .in_doubt
                                .lock()
                                .unwrap()
                                .push((self.id, rid, applied, tick));
                            // Plan 46 M0.3: an `EIO` the core counts as unsettled
                            // (`client_unsettled_eio`: the second deadline came
                            // with no sequencer's answer) is classified at once,
                            // from the run's reachability history (I4's isolation
                            // exception). The other in-doubt replies (a wait
                            // aborted by a deposition, a policy that does not
                            // settle) are none of the settle's.
                            if self.core.stats.client_unsettled_eio > self.unsettled_seen {
                                self.unsettled_seen += 1;
                                // (The settle began when the deadline timer this
                                // step fires was armed.)
                                let started = self
                                    .step_timer
                                    .and_then(|t| self.deadline_armed.get(&t).copied());
                                let held = self.core.take_unsettled_designation(rid);
                                let accepted = self.core.take_unsettled_accepted(rid);
                                let withdraw_failed = self.core.take_withdraw_failed(rid);
                                // (The requester's word, and the ledger's at
                                // this instant: `count_unsettled` checks both
                                // against the run's end.)
                                let lost_chunk = self.core.take_unsettled_lost_chunk(rid);
                                let chunk_lost = self.world.has_lost_chunk();
                                self.oracles.note_unsettled(
                                    self.id,
                                    rid,
                                    tick,
                                    self.core.dl_t().settle_window,
                                    started,
                                    held,
                                    accepted,
                                    withdraw_failed,
                                    lost_chunk,
                                    chunk_lost,
                                );
                            }
                        }
                        ClientReply::Outcome(outcome) => {
                            self.note_answer(rid, outcome, Some(source), None, 0)
                        }
                    }
                    // As the engine does for a caller that will not ask for the
                    // op again (`OwnRid`): the rid is reported (below).
                    let own =
                        (rid.node, rid.incarnation) == (self.id, self.core.config().incarnation);
                    let asks_again = self.lock_ask_again && matches!(reply, ClientReply::InDoubt);
                    if own && !asks_again {
                        reported.push(rid.seq);
                    }
                    if let Some(tx) = self.shared.replies.lock().unwrap().remove(&rid) {
                        let _ = tx.send(reply);
                    }
                }
                Action::Send { to, msg } => {
                    assert!(
                        to != self.id || !msg.is_delegate_family(),
                        "the core sent {msg:?} to its own node (ADR-55: delivered inline)"
                    );
                    // Plan 46 M1.3 step 4: a holder's release (a row's note,
                    // or the cut of a rowless one) is its own end of a sticky
                    // grant, whether or not the log carries a row of it.
                    if let PeerMsg::DelegateStream {
                        gen,
                        released: Some(note),
                        ..
                    } = &msg
                    {
                        let mut sent = self.oracles.sticky_released.lock().unwrap();
                        let e = sent.entry(*gen).or_default();
                        e.whole |= note.end_at.is_some();
                        e.dirs.extend(note.dirs.iter().copied());
                    }
                    // (`OpId(0)`: the core re-executing a parked request whose
                    // `Held` reply was sent already; that reply matches no
                    // request at the requester, which gets its answer from
                    // the dedup when it retries: not an answer.)
                    if let PeerMsg::MutateRequest { req, rid, .. } = &msg {
                        if to != self.id {
                            self.oracles.ackfix.note_send(self.id, *rid, *req);
                        }
                    }
                    if let PeerMsg::MutateReply {
                        req,
                        outcome,
                        committed,
                        position,
                        gen,
                        ..
                    } = &msg
                    {
                        if *req != OpId(0) {
                            self.oracles.ackfix.note_reply_sent(outcome);
                            if super::oracle::outcome_kind(outcome).is_some()
                                && !position.streams.is_empty()
                            {
                                let mut st = super::oracle::AnswererState::of(
                                    &self.core, &self.meta, self.id,
                                );
                                for g in self.oracles.ever_non_stealable(self.id) {
                                    if !st.non_stealable_gens.contains(&g) {
                                        st.non_stealable_gens.push(g);
                                    }
                                }
                                self.oracles.ackfix.note_position(
                                    &self.oracles,
                                    self.id,
                                    &self.meta,
                                    &st,
                                    position,
                                    self.clock.elapsed_ms(),
                                );
                            }
                            self.note_forward_answer(to, *req, outcome, *committed, *gen);
                            // R2X (2.2): a forward answered with no run ends
                            // its wait (a resend arrives as a new one).
                            if !matches!(outcome, MutateOutcome::Accepted { .. }) {
                                if let Some(rid) = self.forwards.get(&(to, *req)) {
                                    self.pending_peer_fwd.remove(rid);
                                }
                            }
                        }
                    }
                    // The negative control (`SimConfig::backup_acks_unpersisted`):
                    // a member that is not the epoch's holder, sealed for a
                    // claimant, finds none of the rows it acknowledged of the
                    // epoch (they were never persisted): its tail and member
                    // copy of the epoch are gone and its answer carries nothing.
                    let msg = match msg {
                        PeerMsg::SealedTail {
                            req,
                            epoch,
                            held: true,
                            empty,
                            members,
                            sealed,
                            refused,
                            short,
                            ..
                        } if self.backup_acks_unpersisted
                            && self.core.lease().epoch() != Some(epoch) =>
                        {
                            self.meta
                                .backup_trim(epoch.saturating_add(1), 0, &[])
                                .expect("the negative control's trim");
                            self.meta
                                .member_copy_drop(epoch)
                                .expect("the negative control's member copy drop");
                            PeerMsg::SealedTail {
                                req,
                                epoch,
                                held: true,
                                empty,
                                txs: Vec::new(),
                                through: 0,
                                next: None,
                                members,
                                sealed,
                                refused,
                                short,
                                loose: Vec::new(),
                            }
                        }
                        msg => msg,
                    };
                    // A forwarded op's token leaves in its wire form (the time
                    // it spent here taken off what the holder said it had
                    // left) and is stamped at the receiver's receipt on its
                    // honour clock (plan 43 C7b, row 6), as the daemon's P2P
                    // handlers do.
                    let mut msg = msg;
                    if let PeerMsg::MutateRequest { tag, .. } = &mut msg {
                        if !tag.is_empty() {
                            *tag = LockTag::from_wire(&tag.to_wire(self.clock.now().honour), None);
                        }
                    }
                    self.bus.send(self.id, to, msg)
                }
                Action::S3 { op, req } => self.spawn_s3(op, req),
                Action::SetTimer { id, after_ms, kind } => {
                    self.timers.insert(id);
                    self.timer_kinds.insert(id, kind);
                    if kind == constellation_authority::TimerKind::ClientDeadline {
                        self.deadline_armed.insert(id, self.oracles.reach.now_ms());
                    }
                    let tx = self.tx.clone();
                    // Counted from the reading of the step that armed it
                    // (see `step_now`): it fires when the node's wait clock
                    // reads that plus `after_ms`. The runtime's clock is
                    // true time; the node's oscillator may run off it
                    // (`RateSkew`) or stand still (`Suspend`), so the
                    // deadline is the inverse of the oscillator and is
                    // checked again when the sleep ends (a rate or a
                    // suspend announced after the timer was set).
                    let target = self.step_now.wait.plus(after_ms);
                    let clock = self.clock.clone();
                    tokio::spawn(async move {
                        loop {
                            let when = clock.instant_at_wait(target);
                            tokio::time::sleep_until(when).await;
                            if clock.wait() >= target {
                                break;
                            }
                            // Not there yet (never with a steady clock):
                            // never spin at one instant.
                            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                        }
                        let _ = tx.send(Event::Timer { id });
                    });
                }
                Action::CancelTimer { id } => {
                    self.timers.remove(&id);
                    self.timer_kinds.remove(&id);
                }
                Action::UploadDirtyChunks {
                    op, ino, complete, ..
                } => {
                    // The modelled pass (`chunks.rs`): this node's own
                    // dirty chunks go up when S3 is reachable, remote rows
                    // are acked once their chunk is there; nothing is
                    // ever unrecoverable, so nothing is held back. A
                    // complete pass (a barrier, a flush, a handoff) is a
                    // durability need: the metered hold exempts it.
                    let s3_up = !self.bucket.is_cut(self.id);
                    if complete {
                        self.world.upload_forced(self.id, &self.meta, ino, s3_up);
                    } else {
                        self.world.upload_pass(self.id, &self.meta, ino, s3_up);
                    }
                    let _ = self.tx.send(Event::UploadsDone {
                        op,
                        result: UploadResult::Done { held: 0 },
                    });
                }
                Action::Publish { op, epoch } => self.spawn_publish(op, epoch),
                Action::FollowHead { op } => {
                    let _ = self.tx.send(Event::PublishDone { op, ok: true });
                }
                Action::RebuildReplica { op } => self.spawn_rebuild(op),
                Action::RoundDone { .. } => {}
                // Chunk metered-own-rows: past the modelled metered hold
                // (`ChunkWorld::hold_ms`); without one the round's pass
                // has uploaded them already.
                Action::UploadAwaited { inos } => {
                    self.world.upload_awaited(
                        self.id,
                        &self.meta,
                        &inos,
                        !self.bucket.is_cut(self.id),
                    );
                }
                Action::LockFlush { ino, grant } => {
                    // Plan 30 §M14: no file data in this simulation, so the
                    // flush is only a delay (seeded by the grant, so a
                    // replay repeats it): the release still races the
                    // recalls, renewals and requests that arrive meanwhile.
                    // ADR-92: no kernel holds pages here. With the fault arm on,
                    // seeded by the grant (a replay repeats it): most flushes confirm their launder as
                    // a view's would; one in eight answers clean without the
                    // confirmation (a turn after it: the release launders again,
                    // up to the cap), one in eight says the launder was not
                    // delivered (retried, then the release ends quarantined).
                    // Off unless `AUTHORITY_SIM_LAUNDER_FAULTS` is set (a sweep arm):
                    // the pinned seeds keep their schedules.
                    let faults = std::env::var_os("AUTHORITY_SIM_LAUNDER_FAULTS").is_some();
                    let mode = if faults {
                        (grant.seq.wrapping_mul(13) ^ ino.wrapping_mul(5)) % 8
                    } else {
                        2
                    };
                    let kernel = if mode == 1 {
                        constellation_authority::event::KernelState::Unlaundered
                    } else {
                        constellation_authority::event::KernelState::Clean
                    };
                    if mode > 1 {
                        if let Some(mark) = self.meta.locks().mark_launder(ino, grant) {
                            self.meta.locks().confirm_launder(ino, grant, mark);
                        }
                    }
                    let tx = self.tx.clone();
                    let delay = (grant.seq.wrapping_mul(7) ^ ino) % 25;
                    tokio::spawn(async move {
                        if delay > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        }
                        let _ = tx.send(Event::LockFlushed {
                            ino,
                            grant,
                            ok: true,
                            kernel,
                        });
                    });
                }
                Action::PersistLockHorizon { until } => {
                    // Written here (the simulation has no core thread to
                    // keep free), answered as an event: the answers it
                    // holds go out one event later, behind whatever
                    // arrives meanwhile.
                    let durable = self
                        .meta
                        .note_lock_grant_horizon(until, self.clock.now())
                        .ok();
                    let _ = self.tx.send(Event::LockHorizonPersisted { until, durable });
                }
                Action::PersistReleaseRecord { record } => {
                    // The write lands here (a crash in the simulation keeps
                    // the store, so the durable-state cases are the core
                    // tests'); the event follows after a seeded delay, as
                    // the blocking pool's sync takes, so the release's CAS
                    // races the renewals, recalls, reconfigurations,
                    // crashes and epoch activations that arrive meanwhile.
                    let ok = Replica::persist_lease_released(&*self.meta, record).is_ok();
                    let tx = self.tx.clone();
                    let epoch = record.map_or(0, |(e, _)| e);
                    let delay = epoch.wrapping_mul(11).wrapping_add(self.id) % 26;
                    tokio::spawn(async move {
                        if delay > 0 {
                            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                        }
                        let _ = tx.send(Event::ReleaseRecordPersisted { record, ok });
                    });
                }
                Action::PersistGrantHorizon { kind, until } => {
                    // As the lock horizon's: written here, answered as an
                    // event, so the horizon covers grants one event later.
                    let durable = self
                        .meta
                        .persist_grant_horizon(kind, until, self.clock.now())
                        .ok();
                    let _ = self.tx.send(Event::GrantHorizonPersisted {
                        kind,
                        until,
                        durable,
                    });
                }
                Action::SyncDelegStream { gen, through } => {
                    // Synced here, answered as an event: the rows it covers
                    // stream one event later.
                    let ok = self.meta.sync().is_ok();
                    if ok {
                        let mut synced = self.shared.designee_synced.lock().unwrap();
                        let at = synced.entry(gen).or_default();
                        *at = (*at).max(through);
                    }
                    let _ = self.tx.send(Event::DelegStreamSynced { gen, through, ok });
                }
                Action::NoteStreamAcked { epoch } => {
                    let ok = self.meta.note_stream_acked(epoch).is_ok();
                    let _ = self.tx.send(Event::StreamAckNoted { epoch, ok });
                }
                Action::EpochClose { .. } | Action::EpochFlushed => {
                    // `EpochManager::close` / `finish_flushing`.
                    let req = {
                        let mut e = self.shared.epoch.lock().unwrap();
                        if let Action::EpochClose {
                            epoch_id,
                            unresolved,
                        } = &action
                        {
                            let promised = e.open && !e.active && !e.frozen;
                            if !e.open || *epoch_id != e.id || *unresolved != promised {
                                continue;
                            }
                            if let Some(id) = epoch_id {
                                let end = if *unresolved {
                                    EpochEnd::Unresolved
                                } else {
                                    EpochEnd::Closed
                                };
                                self.meta.end_epoch(id, end).expect("epoch row");
                            }
                            e.open = false;
                            e.active = false;
                            e.frozen = false;
                            e.flushing |= !unresolved;
                        } else {
                            e.flushing = false;
                        }
                        e.control()
                    };
                    let _ = self.meta.promise_join_end();
                    let op = OpId(self.shared.next_control.fetch_add(1, Ordering::SeqCst));
                    let _ = self.tx.send(Event::Control { op, req });
                }
                Action::RefreshRoster => {
                    let _ = self.tx.send(Event::Roster {
                        seq: self.shared.roster_seq.fetch_add(1, Ordering::SeqCst) + 1,
                        write_eligible: self.bus.nodes(),
                        read_only: Vec::new(),
                        replaced: Vec::new(),
                        complete: true,
                        lapses: self.shared.lapses_handed.load(Ordering::SeqCst),
                        issued: self.clock.now().wait,
                    });
                }
                Action::Announce {
                    seq,
                    epoch,
                    payload,
                } => {
                    // `Peers::announce_segment` is a no-op with P2P off.
                    // Plan 30 §M7: a hint only; the log travels on streams.
                    let _ = payload;
                    if self.core.config().p2p {
                        self.bus
                            .broadcast(self.id, PeerMsg::SegmentPublished { seq, epoch })
                    }
                }
                Action::ConflictCopy {
                    queue_seq,
                    rid,
                    reason,
                    ..
                } => {
                    tracing::warn!(node = self.id, ?rid, reason, "conflict copy");
                    self.shared.conflict_copies.fetch_add(1, Ordering::SeqCst);
                    self.shared.refused_replays.lock().unwrap().insert(rid);
                    let _ = self.tx.send(Event::ConflictCopyDone {
                        queue_seq,
                        ok: true,
                    });
                }
                Action::ControlDone { op, result } => {
                    if self.bootstrap == Some(op) {
                        self.bootstrap = None;
                        if let Err(error) = &result {
                            tracing::warn!(
                                node = self.id,
                                error,
                                "bootstrap tail failed; serving anyway"
                            );
                        }
                        for event in std::mem::take(&mut self.deferred) {
                            let _ = self.tx.send(event);
                        }
                    } else if let Some(tx) = self.shared.controls.lock().unwrap().remove(&op) {
                        let _ = tx.send(result);
                    }
                }
            }
        }
        if !reported.is_empty() {
            let event = Event::Activity {
                last_write: constellation_authority::WaitMs(0),
                acked_seqs: reported,
            };
            let more = self.core_handle(self.step_now, event);
            self.dispatch(more);
        }
        if let Some(rid) = lost_rid {
            *self.shared.lose_fired.lock().unwrap() = Some(LoseFire {
                rid,
                at_ms: self.clock.elapsed_ms(),
            });
            self.lost = true;
        }
    }

    /// Plan 43 C0: `Action::RebuildReplica`, as the engine runs it
    /// (`authority_driver::rebuild_replica`): a side replica built from the
    /// bucket's log — read through this node's faulted handle, with the
    /// epoch fencing every replica applies — swapped in by the production
    /// `Meta::replace_ns_from_rebuilt`. (The engine bootstraps from the head
    /// commit and replays from there; the simulation replays from genesis,
    /// which is the same state. `SimConfig::rebuild_stub` keeps the old stub
    /// that always failed, as a negative control.)
    fn spawn_rebuild(&self, op: OpId) {
        let (tx, shared, meta) = (self.tx.clone(), self.shared.clone(), self.meta.clone());
        let incarnation = shared.incarnation.load(Ordering::SeqCst);
        if self.rebuild_stub {
            shared.rebuilds_failed.fetch_add(1, Ordering::Relaxed);
            let _ = tx.send(Event::RebuildDone { op, ok: false });
            return;
        }
        let (store, node) = (self.store.clone(), self.id);
        let oracles = self.oracles.clone();
        tokio::spawn(async move {
            let result = rebuild_from_log(store, node, &meta, &shared, incarnation).await;
            // R2X (2.3): the replace is a store change outside a step.
            oracles.r2_note_store(node, &meta);
            // A process that died (or restarted) meanwhile has no rebuild
            // to count and nobody to tell.
            if !shared.alive.load(Ordering::SeqCst)
                || shared.incarnation.load(Ordering::SeqCst) != incarnation
            {
                return;
            }
            let ok = match result {
                Ok(()) => true,
                Err(error) => {
                    tracing::debug!(node, error, "sim: the deposition rebuild failed");
                    false
                }
            };
            let counter = if ok {
                &shared.rebuilds_ok
            } else {
                &shared.rebuilds_failed
            };
            counter.fetch_add(1, Ordering::Relaxed);
            let _ = tx.send(Event::RebuildDone { op, ok });
        });
    }

    /// What the daemon does around the core for a forwarded manifest
    /// (`authority_driver.rs`, the `MutateRequest` arm): the chunks still
    /// pending on the sender are enrolled here, before the op executes.
    /// Plan 46 M1.1: the root just appended delegates' rows to its journal:
    /// record the tenure (epoch, backups, epoch hold) each was appended in,
    /// for the oracle's judgement of the root's copy.
    ///
    /// A row the root took off a delegate's stream (`stream`), or drained
    /// from a sealed tail (`drained`: the core waits for this tenure's
    /// commit of it before it answers), is this tenure's append; a row that
    /// shows up otherwise is a successor's re-journal of a row an earlier
    /// tenure appended, which keeps its record.
    fn record_deleg_rows(&mut self, stream: bool, drained: &[(u64, u64)]) {
        let txs = Replica::journal_txs_from(&*self.meta, self.deleg_rows_from, usize::MAX);
        let lease = self.core.lease();
        let tenure = (
            lease.epoch().unwrap_or(0),
            lease.backups().to_vec(),
            lease.epoch_held(),
        );
        let mut appended = self.oracles.appended.lock().unwrap();
        for t in &txs {
            if t.origin != (0, 0) {
                if stream || drained.contains(&t.origin) {
                    appended.insert(t.origin, tenure.clone());
                } else {
                    appended.entry(t.origin).or_insert_with(|| tenure.clone());
                }
            }
            self.deleg_rows_from = self.deleg_rows_from.max(t.last + 1);
        }
    }

    fn before_core(&self, event: &Event) {
        // ADR-50: the oracle hears what the core is about to be told.
        self.oracles.note_told(
            self.id,
            self.shared.incarnation.load(Ordering::SeqCst),
            event,
            self.clock.now().wait.0,
            self.meta.journal_tip().unwrap_or(0),
        );
        if let Event::Peer {
            from,
            msg:
                PeerMsg::MutateRequest {
                    op: MutateOp::SetManifest { ino, manifest, .. },
                    ..
                },
        } = event
        {
            self.world
                .enroll_forwarded(&self.meta, *from, *ino, manifest);
        }
    }

    fn spawn_s3(&self, op: OpId, req: S3Op) {
        let store = self.store.clone();
        let tx = self.tx.clone();
        let world = self.world.clone();
        let bucket = self.bucket.clone();
        let id = self.id;
        let (meta, s3_up) = (self.meta.clone(), !self.bucket.is_cut(self.id));
        // Plan 43 C7b: the permit this node holds as it sends a lease CAS
        // (the claim oracle's "without a permit").
        let permit = self.core.lease().takeover_permit;
        let oracles = self.oracles.clone();
        // As the daemon's driver: nothing that moves the lease on once this
        // node has acked an epoch.
        let open = || self.shared.epoch.lock().unwrap().open;
        let withheld = self.core.withholds(op, open);
        tokio::spawn(async move {
            let leases = LeaseStore::new(store.clone(), "p0", LeaseMode::Cas);
            let log = LogStore::new(store.clone());
            let result = match req {
                _ if withheld => S3Result::LeasePut(Err(CasFailure::NotSent)),
                S3Op::LeaseGet => {
                    S3Result::LeaseGet(leases.get().await.map_err(|e| S3Failure(e.to_string())))
                }
                S3Op::LeaseCreate { lease } => {
                    S3Result::LeasePut(leases.try_create(&lease).await.map_err(cas_failure))
                }
                // As the daemon's driver (`release_guard`): no release over
                // rows of the journal, nor over one that cannot be read. The
                // CAS is not sent.
                S3Op::LeaseSwap { lease, .. }
                    if lease.released
                        && !matches!(
                            constellation_meta::MetaStore::journal_is_empty(&*meta),
                            Ok(true)
                        ) =>
                {
                    S3Result::LeasePut(Err(CasFailure::NotSent))
                }
                S3Op::LeaseSwap { lease, tag } => {
                    oracles.leases.note_attempt(id, lease.epoch, permit);
                    S3Result::LeasePut(leases.try_swap(&lease, &tag).await.map_err(cas_failure))
                }
                S3Op::SegmentPut { seq, payload } => {
                    world.check_segment(id, seq, &payload);
                    let older = super::oracle::older_rows(&oracles, id, &payload);
                    let put = log.put_segment(seq, &payload).await;
                    if put.is_ok() {
                        *oracles.older_rows.lock().unwrap() += older;
                    }
                    S3Result::SegmentPut(put.map_err(cas_failure))
                }
                S3Op::SegmentRun { from, width } => {
                    S3Result::SegmentRun(log.get_run_prefix(from, width).await.map_err(|partial| {
                        SegmentRunFailure {
                            prefix: partial.prefix,
                            error: S3Failure(partial.error.to_string()),
                        }
                    }))
                }
                S3Op::SegmentGap { from } => S3Result::SegmentGap(
                    log.first_segment_from(from)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::InboxPut { batch } => {
                    // As the daemon (`inbox_manifests_pending`): the inbox
                    // carries no pending-chunk list, so a manifest's
                    // chunks go up first, past the metered hold.
                    let inos: Vec<constellation_fs_core::Ino> = batch
                        .ops
                        .iter()
                        .filter_map(|o| match MutateOp::from_postcard(&o.op) {
                            Ok(MutateOp::SetManifest { ino, .. }) => Some(ino),
                            _ => None,
                        })
                        .collect();
                    world.upload_awaited(id, &meta, &inos, s3_up);
                    // ADR-88 O7 (inbox): the journal replays it carries.
                    bucket.archive.note_inbox_batch(&batch);
                    let inbox = InboxStore::new(store.clone());
                    S3Result::InboxPut(
                        match world.upload_before_inbox(id, &batch, !bucket.is_cut(id)) {
                            Ok(()) => inbox
                                .put_batch(&batch)
                                .await
                                .map(|_| ())
                                .map_err(cas_failure),
                            Err(e) => Err(CasFailure::Failed(e)),
                        },
                    )
                }
                S3Op::InboxRun {
                    epoch,
                    node,
                    from,
                    width,
                } => S3Result::InboxRun(
                    InboxStore::new(store.clone())
                        .get_run(epoch, node, from, width)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::InboxDrain { below_epoch } => S3Result::InboxDrain(
                    InboxStore::new(store.clone())
                        .drain_below(below_epoch)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::InboxDelete { key } => S3Result::InboxDelete(
                    InboxStore::new(store.clone())
                        .delete(key)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::InboxTombstone { batch } => S3Result::InboxTombstone(
                    InboxStore::new(store.clone())
                        .put_tombstone(&batch)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::InboxLastN { epoch, node } => S3Result::InboxLastN(
                    InboxStore::new(store.clone())
                        .last_n(epoch, node)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::HeartbeatRead => S3Result::Heartbeats(
                    HeartbeatStore::new(store.clone())
                        .read_all()
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
                S3Op::HeartbeatPut { promise } => S3Result::HeartbeatPut(
                    HeartbeatStore::new(store.clone())
                        .put(&promise)
                        .await
                        .map_err(|e| S3Failure(e.to_string())),
                ),
            };
            let _ = tx.send(Event::S3 { op, result });
        });
    }

    /// `TreePublisher::publish` at this level: the log-prefix state of the
    /// replica (`Meta::publish_basis_at` substitution applied to a raw
    /// `ns` dump) becomes a real CAS-created commit whose root is the
    /// hash of that state, and the sim keeps the state for the checker.
    fn spawn_publish(&self, op: OpId, epoch: u64) {
        let meta = self.meta.clone();
        let tx = self.tx.clone();
        let store = self.store.clone();
        let shared = self.shared.clone();
        let node = self.id;
        let now = self.clock.now();
        tokio::spawn(async move {
            let snapshot = meta.read_for_publish(
                |snap, changed| -> Result<_, constellation_meta::MetaError> {
                    let applied = meta.applied_seq_at(snap)?;
                    let basis = meta.publish_basis_at(snap)?;
                    let dump = meta.ns_dump_at(snap)?;
                    let facts = meta.log_facts_at(snap, changed, true)?;
                    Ok((applied, basis, dump, facts))
                },
            );
            let (applied, dump, facts) = match snapshot {
                Ok((_, _, _, None)) => {
                    // (`TreePublisher::publish`: no commit, and no error.)
                    let _ = tx.send(Event::PublishDone { op, ok: true });
                    return;
                }
                Ok((applied, PublishBasis::AsIs, dump, Some(facts))) => {
                    (applied, dump, super::facts::entries(facts))
                }
                Ok((applied, PublishBasis::Substituted(view), dump, Some(facts))) => {
                    let mut map: BTreeMap<Vec<u8>, Vec<u8>> = dump.into_iter().collect();
                    for (key, before) in view.iter() {
                        match before {
                            Some(value) => {
                                map.insert(key.to_vec(), value.to_vec());
                            }
                            None => {
                                map.remove(key);
                            }
                        }
                    }
                    (
                        applied,
                        map.into_iter().collect(),
                        super::facts::entries(facts),
                    )
                }
                Ok((_, PublishBasis::Defer, _, _)) | Err(_) => {
                    let _ = tx.send(Event::PublishDone { op, ok: false });
                    return;
                }
            };
            let mut hasher = blake3::Hasher::new();
            for (k, v) in &dump {
                hasher.update(&(k.len() as u64).to_le_bytes());
                hasher.update(k);
                hasher.update(&(v.len() as u64).to_le_bytes());
                hasher.update(v);
            }
            let root: [u8; 32] = *hasher.finalize().as_bytes();
            let chain = CommitChain::new(store);
            let mut head = shared
                .commits
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.seq)
                .max()
                .unwrap_or(0);
            let mut ok = false;
            for _ in 0..8 {
                let payload =
                    CommitPayload::single_root(constellation_mtree::NodeHash(root), Vec::new())
                        .with_author(node, epoch)
                        .with_applied(applied);
                let commit = payload.at(head + 1, now.wall.0);
                match chain.create(&commit).await {
                    Ok(()) => {
                        shared.commits.lock().unwrap().push(CommitRecord {
                            node,
                            seq: commit.seq,
                            applied,
                            dump,
                            facts,
                        });
                        ok = true;
                        break;
                    }
                    Err(StoreError::CasConflict) => match chain.discover_head(head).await {
                        Ok(Some(h)) => head = h,
                        _ => break,
                    },
                    Err(_) => break,
                }
            }
            let _ = tx.send(Event::PublishDone { op, ok });
        });
    }
}

/// See `Driver::spawn_rebuild`.
async fn rebuild_from_log(
    store: Arc<dyn object_store::ObjectStore>,
    node: NodeId,
    meta: &Meta,
    shared: &Shared,
    incarnation: u32,
) -> Result<(), String> {
    let log = LogStore::new(store);
    let side = Meta::open_in_memory().map_err(|e| e.to_string())?;
    side.set_node_prefix(3_000_000 + node)
        .map_err(|e| e.to_string())?;
    let (mut next, mut max_epoch) = (1u64, 0u64);
    loop {
        let run = log
            .get_run(next, 8)
            .await
            .map_err(|e| format!("reading segment {next}: {e}"))?;
        if run.is_empty() {
            break;
        }
        for (seq, payload) in run {
            let seg = constellation_authority::segment::decode(&payload)
                .map_err(|e| format!("segment {seq}: {e}"))?;
            if seg.epoch > 0 && seg.epoch < max_epoch {
                Replica::skip_segment(&side, seq).map_err(|e| e.to_string())?;
            } else {
                Replica::apply_segment(
                    &side,
                    seq,
                    seg.epoch,
                    seg.through,
                    &seg.rows,
                    &seg.origins,
                    &seg.records,
                )
                .map_err(|e| format!("applying segment {seq}: {e}"))?;
                max_epoch = max_epoch.max(seg.epoch);
            }
            next = seq + 1;
        }
    }
    // The process may have died, or restarted, while the log was read.
    if !shared.alive.load(Ordering::SeqCst)
        || shared.incarnation.load(Ordering::SeqCst) != incarnation
    {
        return Err("the node restarted during its rebuild".into());
    }
    meta.replace_ns_from_rebuilt(&side, &HashSet::new())
        .map_err(|e| e.to_string())
}

fn cas_failure(e: impl Into<StoreError>) -> CasFailure {
    match e.into() {
        StoreError::CasConflict | StoreError::AlreadyExists => CasFailure::Conflict,
        other => CasFailure::Failed(other.to_string()),
    }
}

/// The current lease object, read straight from the bucket (checkers).
pub async fn read_lease(bucket: &Bucket) -> Option<replicix_objcas::Lease> {
    let leases = LeaseStore::new(bucket.raw(), "p0", LeaseMode::Cas);
    leases.get().await.ok().flatten().map(|(l, _)| l)
}

/// Whether `meta` is exactly the log prefix (nothing outstanding).
pub fn is_quiescent(meta: &Meta) -> bool {
    !meta.has_outstanding_speculation()
        && Replica::journal_len(meta).unwrap_or(1) == 0
        && meta
            .pending_replays()
            .map(|q| q.is_empty())
            .unwrap_or(false)
}

/// Whether `meta` has a copy of the change of `rid`, wherever one can be. Unlike
/// [`meta_holds_rid`] not of a refusal: that is no copy of a change that was
/// confirmed. (A delegation's tail is found by its generation, which has its
/// root's epoch in the high half.)
pub fn meta_completes_rid(meta: &Meta, rid: Rid) -> bool {
    use constellation_meta::{CompletedOutcome, LogRecord};
    match Replica::completed_outcome(meta, rid).expect("the outcome") {
        Some(CompletedOutcome::Executed { .. }) => return true,
        Some(CompletedOutcome::Refused { .. }) => return false,
        None => {}
    }
    let completes = |txs: &[constellation_meta::BackupTx]| {
        (txs.iter().flat_map(|t| &t.records))
            .any(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid))
    };
    let delegated = meta.deleg_backup_tail_all().expect("the delegated tails");
    let mut epochs: Vec<u64> = (1..=64).collect();
    epochs.extend(Replica::member_copy_epochs(meta));
    completes(&Replica::journal_txs_from(meta, 0, usize::MAX))
        || (delegated.iter().flat_map(|(_, t)| &t.records))
            .any(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid))
        || epochs.into_iter().any(|e| {
            completes(&Replica::backup_tail(meta, e).unwrap_or_default())
                || Replica::member_copy(meta, e).is_some_and(|(_, txs)| completes(&txs))
        })
}

#[cfg(test)]
mod meta_completes_rid_tests {
    use super::*;

    #[test]
    fn a_refusal_is_no_copy_of_the_change() {
        let rid = |seq| Rid {
            node: 1,
            incarnation: 1,
            seq,
        };
        let (done, refused, tail) = (rid(1), rid(2), rid(3));
        let mkdir = |name: &str, ino| MutateOp::Mkdir {
            parent: constellation_fs_core::types::ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
        };
        let run = |meta: &Meta, name, ino, rid| {
            constellation_meta::execute_mutate(meta, &mkdir(name, ino), Some(rid)).unwrap();
        };
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        run(&meta, "done", 9, done);
        meta.journal_refusal(refused, constellation_types::Code::ReadOnly, None)
            .unwrap();
        assert!(meta_completes_rid(&meta, done));
        assert!(meta_holds_rid(&meta, refused), "premise");
        assert!(!meta_completes_rid(&meta, refused));
        // (In a backup's tail.)
        let root = Meta::open_in_memory().unwrap();
        root.set_holder_epoch(1);
        run(&root, "tail", 10, tail);
        root.journal_refusal(refused, constellation_types::Code::ReadOnly, None)
            .unwrap();
        let backup = Meta::open_in_memory().unwrap();
        let rows = root.journal_txs_from(1, usize::MAX).unwrap();
        backup.backup_append(1, &rows).unwrap();
        assert!(meta_completes_rid(&backup, tail));
        assert!(meta_holds_rid(&backup, refused), "premise");
        assert!(!meta_completes_rid(&backup, refused));
    }
}

/// Plan 43 C1-3: whether `meta` carries `rid`'s outcome anywhere a copy
/// of an acknowledged op can be: its `completed` rows (the log, or its
/// journal), its journal's transactions, any backup tail it holds (the
/// epochs of a run are few), and its member copies.
pub fn meta_holds_rid(meta: &Meta, rid: Rid) -> bool {
    let carries = |txs: &[constellation_meta::BackupTx]| {
        txs.iter().any(|t| {
            t.records.iter().any(|r| {
                matches!(
                    r,
                    constellation_meta::LogRecord::Completed { rid: x }
                        | constellation_meta::LogRecord::Refused { rid: x, .. }
                        if *x == rid
                )
            })
        })
    };
    if Replica::completed_outcome(meta, rid)
        .map(|o| o.is_some())
        .unwrap_or(false)
    {
        return true;
    }
    if carries(&Replica::journal_txs_from(meta, 0, usize::MAX)) {
        return true;
    }
    // Plan 43 C2e: the tail a delegation's backup holds of a generation (the
    // generations of a run are few).
    if (1..=64u64).any(|gen| {
        Replica::deleg_backup_tail(meta, gen)
            .unwrap_or_default()
            .iter()
            .any(|t| {
                t.records.iter().any(|r| {
                    matches!(
                        r,
                        constellation_meta::LogRecord::Completed { rid: x }
                            | constellation_meta::LogRecord::Refused { rid: x, .. }
                            if *x == rid
                    )
                })
            })
    }) {
        return true;
    }
    let mut epochs: Vec<u64> = (1..=64).collect();
    epochs.extend(Replica::member_copy_epochs(meta));
    epochs.into_iter().any(|e| {
        carries(&Replica::backup_tail(meta, e).unwrap_or_default())
            || Replica::member_copy(meta, e).is_some_and(|(_, txs)| carries(&txs))
    })
}

/// Whether `node` itself answered `rid` with a refusal. An answer it only
/// relays is the sequencer's, not its own.
/// No longer seen: a journaled refusal that goes at a node which only relayed
/// it is not marked rolled back there.
fn answered_here(acks: &[super::oracle::AckEntry], node: NodeId, rid: Rid) -> bool {
    acks.iter()
        .any(|a| a.node == node && a.rid == rid && a.kind.is_refusal() && !a.is_relay())
}

#[cfg(test)]
mod answered_here_tests {
    use super::super::oracle::{AckEntry, OutcomeKind};
    use super::*;

    /// A node's own refusal counts, so its row going is a rollback; a relay,
    /// another node's answer, another rid and a success do not.
    #[test]
    fn only_a_nodes_own_refusal_is_answered_here() {
        let rid = Rid {
            node: 3,
            incarnation: 1,
            seq: 1,
        };
        let ack = |node, kind, relay_from| AckEntry {
            node,
            rid,
            tick: 0,
            at_ms: 0,
            kind,
            reply: false,
            relay_from,
            claimed: None,
            judged: None,
        };
        let refused = OutcomeKind::Exists;
        assert!(answered_here(&[ack(2, refused, None)], 2, rid));
        assert!(!answered_here(&[ack(2, refused, Some(1))], 2, rid));
        assert!(!answered_here(&[ack(1, refused, None)], 2, rid));
        assert!(!answered_here(&[ack(2, OutcomeKind::Ok, None)], 2, rid));
        let other = Rid { seq: 2, ..rid };
        assert!(!answered_here(&[ack(2, refused, None)], 2, other));
    }
}
