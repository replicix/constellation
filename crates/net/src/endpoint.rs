//! The iroh endpoint that carries the P2P fast path.
//!
//! One QUIC endpoint per daemon, keyed by the host node key. Peers learn
//! dial info from the filesystem's own node registry in S3, so the bucket
//! stays the only directory and the only trust root (DESIGN.md §8).
//! Relays are optional (`CONSTELLATION_P2P_RELAY`) and never replace the
//! registry: they only help when published direct addresses are not
//! mutually reachable (NAT / no shared L3).
//!
//! Everything here is best-effort. `spawn` returning an error, a peer that
//! never answers, and a gossip topic that never forms all degrade to the
//! S3 polling path that phases 1–2 already rely on.

use crate::addrs::{AddrPolicy, PreferredPaths};
use crate::allowlist::{Allowlist, Decision};
use crate::message::{
    read_payload, write_payload, ChunkDecline, ChunkStatus, Payload, Signed, ALPN, BULK_ALPN,
    OLDER_ALPNS,
};
use crate::relay::RelayPolicy;
use anyhow::{Context, Result};
use iroh::address_lookup::memory::MemoryLookup;
use iroh::endpoint::presets;
use iroh::{Endpoint, EndpointAddr, SecretKey};
use iroh_gossip::net::Gossip;
use iroh_gossip::proto::TopicId;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

mod lanes;
pub use lanes::LaneStats;
pub(crate) use lanes::BULK_LANES;

/// What a dial task reports: the pooled connection, or why not.
type DialOutcome = std::result::Result<iroh::endpoint::Connection, String>;
type DialRx = tokio::sync::watch::Receiver<Option<DialOutcome>>;
type ConnectionSlot = Arc<tokio::sync::Mutex<Option<iroh::endpoint::Connection>>>;
/// Called with a peer's endpoint id after its pooled connection was
/// found dead and evicted (see [`Pool::probe`]).
pub type EvictHook = Arc<dyn Fn(iroh::EndpointId) + Send + Sync>;

/// How long a probe of a pooled connection waits for any sign of life
/// after a request on it went unanswered. Only the peer's QUIC stack has
/// to answer (an ACK, or anything else), never its application, so a
/// peer that is merely slow to reply keeps its connection; a crashed or
/// restarted one cannot produce a single packet on it.
pub(crate) const PROBE_WINDOW: Duration = Duration::from_secs(3);
/// The same when the peer itself just told us it may have restarted: it
/// dialed us afresh, or re-published its registry record. It is
/// provably up right now, so its QUIC stack answers on a live old
/// connection well within this.
const RESTART_PROBE_WINDOW: Duration = Duration::from_secs(2);
/// Path ids of a connection: one for each of the 32 addresses a peer may
/// name (iroh's limit, a test compares the two), the relay, and a reserve. The
/// ids are then all known to both ends from the start. With iroh's own 8,
/// two hosts with 8 or more addresses use them up; the selected path then
/// takes an id that has just become free, and iroh closes the last working
/// path before the peer knows how to answer on it. The connection stays
/// silent.
///
/// Both ends need it: the smaller number counts. A new connection sends
/// 5 KB more in each direction for it (the first answer comes about 100 ms
/// later at 256 kbit/s and 0.6 s later at 64 kbit/s, and no later from
/// 1 Mbit/s up) and holds 58 KB more memory at each end.
const MAX_PATHS: u32 = 40;
/// How long a connection may be without an open path before it is closed,
/// so that the next request dials afresh. Its last path was ended by the
/// peer, and nothing can be sent or received until a new one is open,
/// which takes a round trip or two: three of the path that ended, and at
/// least this. noq itself gives up after 3 s, so waiting longer gains nothing.
const PATHLESS_GRACE: Duration = Duration::from_millis(500);
const PATHLESS_GRACE_MAX: Duration = Duration::from_secs(3);
/// Poll interval for a probe's receive counter.
const PROBE_TICK: Duration = Duration::from_millis(25);
/// A probe waits this many round trips at least: an answer, and two repeats
/// of a packet that was lost.
const PROBE_ROUND_TRIPS: u32 = 8;
/// But not longer than this: an estimate may be far too high, and the wait has
/// to end well before the connection's own idle timeout.
const PROBE_WINDOW_MAX: Duration = Duration::from_secs(10);

/// Default for `CONSTELLATION_P2P_DIAL_TIMEOUT_MS`: how long one dial
/// may take before the request that started it fails (its caller falls
/// back) and the next request dials afresh. A dial sends its Initials
/// to every known address of the peer at once, so on a direct link the
/// handshake takes one or two round trips; 5 s leaves room for a lossy
/// first flight (QUIC's first Initial retransmit is after about 1 s) and
/// for a relay handshake, but not for the 30 s idle timeout a dial to
/// vanished addresses would otherwise run into.
pub const DIAL_TIMEOUT: Duration = Duration::from_secs(5);
/// How long [`P2p::advertised_addr`] waits for iroh's interface scan.
const ADDR_SCAN_WAIT: Duration = Duration::from_secs(2);
/// Default for `CONSTELLATION_P2P_PATH_IDLE_MS`: how long a network path
/// may go without receiving anything before noq abandons it, if the
/// connection has another path open. iroh's own default is 15 s, and
/// until then a path whose address vanished keeps carrying (and losing)
/// application data (see [`crate::addrs`]).
pub const PATH_IDLE_TIMEOUT: Duration = Duration::from_secs(5);
/// iroh's ceiling for a path idle timeout (`PATH_MAX_IDLE_TIMEOUT`; it
/// clamps larger values with a warning). Its keepalive ceiling is a
/// third of it (5 s), so `path_idle / 3` is always accepted.
const PATH_IDLE_MAX: Duration = Duration::from_secs(15);

/// `CONSTELLATION_P2P_PATH_IDLE_MS`, else [`PATH_IDLE_TIMEOUT`]; clamped
/// to 300 ms ..= 15 s.
fn path_idle_timeout() -> Duration {
    ms_knob("CONSTELLATION_P2P_PATH_IDLE_MS", PATH_IDLE_TIMEOUT)
        .clamp(Duration::from_millis(300), PATH_IDLE_MAX)
}

/// How long a dial may run before the peer's connections are closed, if
/// none of them holds iroh's selected path (see [`Pool::unstick`]). A dial
/// takes milliseconds (tens under load); one that is still going before
/// QUIC retransmits its first packet (about 1 s) is stuck behind them, and
/// closing them first lets that retransmission through.
const DIAL_STUCK_AFTER: Duration = Duration::from_millis(600);

/// How long iroh gets to find the paths over a lost address dead, before their
/// connections are closed. It hears of the change when we do, and needs well
/// below a millisecond.
const RESELECT_WAIT: Duration = Duration::from_millis(100);

/// Whether iroh's selected path is one that iroh itself will find dead: only the
/// end that dialed a connection gives up a path of it.
fn selected_by_us(conn: &iroh::endpoint::Connection) -> bool {
    conn.side().is_client() && conn.close_reason().is_none() && has_selected_path(conn)
}

/// Whether iroh has this connection on the peer's selected path.
fn has_selected_path(conn: &iroh::endpoint::Connection) -> bool {
    conn.paths().iter().any(|path| path.is_selected())
}

/// `CONSTELLATION_P2P_DIAL_TIMEOUT_MS`, else [`DIAL_TIMEOUT`]; at least
/// 500 ms.
fn dial_timeout() -> Duration {
    ms_knob("CONSTELLATION_P2P_DIAL_TIMEOUT_MS", DIAL_TIMEOUT).max(Duration::from_millis(500))
}

fn ms_knob(name: &str, default: Duration) -> Duration {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(Duration::from_millis)
        .unwrap_or(default)
}

/// iroh's transport settings with dead-path detection bounded by
/// `path_idle`: every path is pinged three times per idle period, so a
/// live one never idles out on a single lost keepalive. A path that
/// receives nothing for `path_idle` is abandoned (its in-flight data
/// moved to the other paths) — but only when another path is open: noq
/// refuses to abandon a connection's last path on a local timer
/// (`ClosePathError::LastOpenPath`; only the peer may). So this speeds
/// up the multipath case (two nodes on one host, a peer with several
/// addresses, a direct path next to a relay one); a connection down to
/// one path, the usual one between hosts, is still found dead only by
/// [`Pool::probe`] (3 s after a request goes unanswered) or by iroh's
/// 30 s connection idle timeout. Relay paths keep iroh's own longer
/// timeout (it sets one per relay path).
fn transport_config(path_idle: Duration) -> iroh::endpoint::QuicTransportConfig {
    iroh::endpoint::QuicTransportConfig::builder()
        .max_concurrent_multipath_paths(MAX_PATHS)
        .default_path_keep_alive_interval(path_idle / 3)
        .default_path_max_idle_timeout(path_idle)
        .build()
}

/// Why a pooled connection is being probed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Suspicion {
    /// A request on it was dropped unanswered (timed out or abandoned).
    Unanswered,
    /// The peer showed signs of a new incarnation: it opened a new
    /// connection to us, or re-published its registry record.
    Restarted,
}

/// The outbound connection pool, and what keeps it honest.
///
/// A pooled connection to a peer that was SIGKILLed stays "open" on our
/// side: nothing tells QUIC the other end is gone, and the peer's next
/// incarnation (same node key, so the same `EndpointId`) cannot close it
/// for us either — it has no state for that connection and usually a
/// new port. Requests over it simply never get an answer, and since the
/// callers bound them with timeouts that drop the request future, no
/// transport error ever evicted it. Left alone it lingers until the QUIC
/// idle timeout at best (and with the steady stream of new requests
/// keeping it busy, in practice much longer).
///
/// So anything suspicious — an unanswered request, the peer dialing in
/// afresh, its registry record changing — triggers a [`Pool::probe`]:
/// did the connection receive *anything* within a short window after we
/// sent it a ping? A live peer's QUIC stack ACKs within milliseconds
/// however busy its application is; a dead incarnation cannot. Only a
/// connection that stays silent is evicted, so a slow peer keeps its
/// connection (and `connection_alive` keeps reporting it reachable).
///
/// Evicting our own pooled connection is not enough, because of how
/// iroh routes a new dial. Its per-remote state keeps one *selected
/// path* (remote socket address) for the `EndpointId`, and sends every
/// new handshake's Initial packets to that path alone while any
/// connection to the remote is open. The dead incarnation's connections
/// (gossip's, and the ones it dialed to us) still carry its old address
/// with a frozen, flattering RTT, so the selection never moves to the
/// new incarnation's address, even once the new one has connected to
/// us — our re-dials go to a port nobody listens on. iroh re-selects
/// only on a new connection or path event, and clears the selection
/// only when the remote has no connection at all. So once the probe
/// proves the peer's old incarnation dead, *every* connection to it is
/// closed, whoever dialed it and whatever its ALPN (see [`Pool::tracked`]):
/// the selection resets, the re-dial sends its Initials to every known
/// address (the registry's current one included) and lands on the new
/// incarnation. The new incarnation's own fresh connections are closed
/// too — it re-dials on demand, and gossip re-forms its neighbor link.
///
/// The peer's chunk lanes ([`lanes`]) are connections to it like any other:
/// tracked, so the eviction above closes them and empties the lane map, and
/// counted by the probe's "another connection received datagrams" rule (a lane
/// that is receiving proves the peer alive, so a silent control connection
/// is replaced alone; silent lanes prove nothing and the peer is evicted).
/// What a lane is not is "the peer's connection": it never fills the control
/// slot, never feeds `connection_alive`, and its death never runs the evict
/// hook (it has a probe of its own).
/// Whether every dial of this endpoint is timing out: the signature of an
/// endpoint that is stuck itself (the `p2p-restart-auth` stall) rather
/// than of dead peers, because a peer that is down is one dial and a
/// live one answers. Fed by [`P2p::connection`]'s dials only, so it is
/// off the request hot path (a pooled connection never reaches it).
#[derive(Debug, Default)]
struct DialWatch {
    state: Mutex<DialWatchState>,
    stalled: std::sync::atomic::AtomicBool,
}

#[derive(Debug, Default)]
struct DialWatchState {
    /// When the current run of timeouts, with no dial completing or
    /// failing another way in between, began.
    since: Option<Instant>,
    last_warn: Option<Instant>,
}

impl DialWatch {
    /// At most one warning per this long.
    const WARN_EVERY: Duration = Duration::from_secs(60);

    /// A dial completed, or failed without timing out: the endpoint is
    /// dialing.
    fn answered(&self) {
        let mut st = self.state.lock().unwrap();
        st.since = None;
        self.stalled
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }

    /// A dial timed out after `limit`. Returns whether this call logged
    /// the warning.
    fn timed_out(&self, now: Instant, limit: Duration) -> bool {
        let mut st = self.state.lock().unwrap();
        let since = *st.since.get_or_insert(now);
        let run = now.saturating_duration_since(since);
        if run <= 2 * limit {
            return false;
        }
        self.stalled
            .store(true, std::sync::atomic::Ordering::Relaxed);
        if st
            .last_warn
            .is_some_and(|t| now.saturating_duration_since(t) < Self::WARN_EVERY)
        {
            return false;
        }
        st.last_warn = Some(now);
        tracing::warn!(
            "every P2P dial has timed out for {run:?} (limit {limit:?} each): the endpoint \
             may be stuck, not its peers"
        );
        true
    }

    fn is_stalled(&self) -> bool {
        self.stalled.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Test seam: what the pool's next dials do before they touch the
/// network (a delay, then a failure for the first `fail` of them).
#[cfg(test)]
#[derive(Debug)]
struct TestDial {
    delay: Mutex<Duration>,
    /// While set, a dial waits (before touching the network) for a permit
    /// of `release`; `started` counts the dials that began.
    hold: std::sync::atomic::AtomicBool,
    release: tokio::sync::Semaphore,
    started: std::sync::atomic::AtomicUsize,
    /// The next dial panics.
    panic_next: std::sync::atomic::AtomicBool,
    /// Every connection a dial completed, installed or not.
    dialed: Mutex<Vec<iroh::endpoint::Connection>>,
    /// While armed, the next caller of `P2p::connection` that found no
    /// pooled connection waits at `pause_gate` after looking at the slot.
    pause: std::sync::atomic::AtomicBool,
    paused: std::sync::atomic::AtomicUsize,
    pause_gate: tokio::sync::Semaphore,
    fail: std::sync::atomic::AtomicUsize,
    /// The next `rejoin_fail` gossip rejoins fail; `rejoins` counts them.
    rejoin_fail: std::sync::atomic::AtomicUsize,
    rejoins: std::sync::atomic::AtomicUsize,
    /// Overrides [`DIAL_STUCK_AFTER`].
    stuck_after: Mutex<Option<Duration>>,
    /// When set, only the connection with this stable id (`None`: none)
    /// holds iroh's selected path.
    selected_only: Mutex<Option<Option<usize>>>,
    /// When set, the stuck timer looks once per permit instead of every
    /// [`DIAL_STUCK_AFTER`]; `stuck_looks` counts the looks done.
    stuck_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    stuck_looks: std::sync::atomic::AtomicUsize,
    /// While set, a chunk lane dial waits (after the control check, before
    /// the network) for a permit of `lane_release`.
    lane_hold: std::sync::atomic::AtomicBool,
    lane_release: tokio::sync::Semaphore,
}

#[cfg(test)]
impl Default for TestDial {
    fn default() -> Self {
        Self {
            delay: Mutex::default(),
            hold: Default::default(),
            release: tokio::sync::Semaphore::new(0),
            started: Default::default(),
            panic_next: Default::default(),
            dialed: Mutex::default(),
            pause: Default::default(),
            paused: Default::default(),
            pause_gate: tokio::sync::Semaphore::new(0),
            fail: Default::default(),
            rejoin_fail: Default::default(),
            rejoins: Default::default(),
            stuck_after: Mutex::default(),
            selected_only: Mutex::default(),
            stuck_gate: Mutex::default(),
            stuck_looks: Default::default(),
            lane_hold: Default::default(),
            lane_release: tokio::sync::Semaphore::new(0),
        }
    }
}

#[cfg(test)]
impl TestDial {
    async fn pause_after_slot(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        if self.pause.swap(false, SeqCst) {
            self.paused.fetch_add(1, SeqCst);
            self.pause_gate.acquire().await.unwrap().forget();
        }
    }

    async fn lane_before(&self) {
        use std::sync::atomic::Ordering::SeqCst;
        if self.lane_hold.load(SeqCst) {
            self.lane_release.acquire().await.unwrap().forget();
        }
    }

    async fn before(&self) -> Result<()> {
        use std::sync::atomic::Ordering::SeqCst;
        self.started.fetch_add(1, SeqCst);
        assert!(!self.panic_next.swap(false, SeqCst), "injected dial panic");
        if self.hold.load(SeqCst) {
            self.release.acquire().await.unwrap().forget();
        }
        let delay = *self.delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        let failed = self
            .fail
            .fetch_update(
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
                |n| n.checked_sub(1),
            )
            .is_ok();
        anyhow::ensure!(!failed, "injected dial failure");
        Ok(())
    }
}

/// A dial's entry in [`Pool::dialing`]; removed when it is, or when the
/// task ends without having done so.
struct DialEntry {
    pool: Arc<Pool>,
    id: iroh::EndpointId,
    armed: bool,
}

impl DialEntry {
    fn remove(&mut self) {
        if std::mem::take(&mut self.armed) {
            self.pool.dialing.lock().unwrap().remove(&self.id);
        }
    }
}

impl Drop for DialEntry {
    fn drop(&mut self) {
        self.remove();
    }
}

/// The timer that closes what a dial is stuck behind; stopped with the
/// dial, however it ends.
struct StuckTimer(tokio::task::JoinHandle<()>);

impl Drop for StuckTimer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A tracked connection: a weak handle and the sequence number `track`
/// gave it. `stable_id` is an address that can be reused once the
/// connection is freed, so it cannot tell an old connection from a new one.
struct TrackedConn {
    seq: u64,
    /// When its handshake completed.
    at: Instant,
    weak: iroh::endpoint::WeakConnectionHandle,
}

impl TrackedConn {
    fn upgrade(&self) -> Option<iroh::endpoint::Connection> {
        self.weak.upgrade()
    }
}

/// What a dial's stuck timer has seen of a peer's connections: sequence
/// number to frames, at the previous look (or at dial start).
type StuckSeen = HashMap<u64, Frames>;

/// How often a connection asked its peer for a sign of life, and got one.
///
/// Received datagrams are no sign: a peer that closed the connection while
/// the network was down answers each packet on it with a stateless reset, and
/// one that this end does not recognise is a datagram like any other. They kept
/// a dead connection for its whole idle timeout, 30 s of unanswered requests.
#[derive(Clone, Copy, Debug)]
struct Frames {
    /// Sent, and the peer's QUIC stack has to acknowledge them.
    asked: u64,
    /// Received and decrypted, so the peer still has the connection.
    heard: u64,
}

impl Frames {
    fn of(conn: &iroh::endpoint::Connection) -> Self {
        Self::counted(&conn.stats())
    }

    /// (Acknowledgements, and what else a packet is sent for. There is no count
    /// of the decrypted packets themselves.)
    fn counted(stats: &iroh::endpoint::ConnectionStats) -> Self {
        let (tx, rx) = (&stats.frame_tx, &stats.frame_rx);
        Self {
            asked: tx.ping + tx.stream + tx.immediate_ack,
            heard: rx.acks
                + rx.path_acks
                + rx.ping
                + rx.stream
                + rx.reset_stream
                + rx.stop_sending
                + rx.max_data
                + rx.max_stream_data
                + rx.max_streams_bidi
                + rx.max_streams_uni
                + rx.path_challenge
                + rx.path_response,
        }
    }

    fn heard_since(&self, before: &Self) -> bool {
        self.heard > before.heard
    }

    fn asked_since(&self, before: &Self) -> bool {
        self.asked > before.asked
    }
}

/// How long a connection is given to answer before it counts as dead.
///
/// The time begins once something was sent that the peer has to acknowledge.
/// It is longer on a slow path, where a lost packet is repeated only after some
/// round trips, and time in which this process did not run does not count: an
/// answer may be waiting in the socket. (A connection that can send nothing ends
/// by its own idle timeout.)
struct AnswerWait {
    before: Frames,
    window: Duration,
    waited: Duration,
}

impl AnswerWait {
    fn new(before: Frames, window: Duration, rtt: Duration) -> Self {
        Self {
            before,
            window: window.max((rtt * PROBE_ROUND_TRIPS).min(PROBE_WINDOW_MAX)),
            waited: Duration::ZERO,
        }
    }

    /// `since` the last look: alive, dead, or not known yet.
    fn look(&mut self, now: Frames, since: Duration) -> Option<bool> {
        if now.heard_since(&self.before) {
            return Some(true);
        }
        if now.asked_since(&self.before) {
            self.waited += since.min(2 * PROBE_TICK);
        }
        (self.waited >= self.window).then_some(false)
    }
}

struct Pool {
    connections: Mutex<HashMap<iroh::EndpointId, ConnectionSlot>>,
    /// Every connection the endpoint completed a handshake for, either
    /// side, any ALPN, by remote — weak handles, so this never keeps one
    /// alive. What [`Pool::evict`] closes.
    tracked: Mutex<HashMap<iroh::EndpointId, Vec<TrackedConn>>>,
    /// Last sequence number [`Pool::track`] handed out; never reused.
    track_seq: std::sync::atomic::AtomicU64,
    /// Peers with a probe in flight. Single-flight per peer: a slow peer
    /// times out many requests at once, and one probe answers for all
    /// of them (a probe of a live connection ends at its first received
    /// datagram, so a slow peer costs at most one extra ping per
    /// unanswered request, never a pile of them).
    probing: Mutex<HashSet<iroh::EndpointId>>,
    /// Probes started, for tests.
    probes: std::sync::atomic::AtomicUsize,
    /// Peers whose live connections a stuck dial closed ([`Pool::cut_stuck`]),
    /// until a dial to them comes through or an address of ours is lost.
    cut: Mutex<HashSet<iroh::EndpointId>>,
    /// How often that happened.
    live_cuts: std::sync::atomic::AtomicUsize,
    /// Peers with a dial in flight (see [`P2p::connection`]): the dial
    /// runs on a task of its own, so a caller giving up on it does not
    /// abandon the handshake.
    dialing: Mutex<HashMap<iroh::EndpointId, DialRx>>,
    /// Bumped by everything that resets the pool as a whole
    /// ([`Pool::reset_using`], [`Pool::close_all`]); `peer_epochs` by an
    /// evict of one peer. A dial remembers both when it starts and
    /// installs its connection only if they are unchanged: it no longer
    /// holds the peer's gate while it runs, so the reset finds the slot
    /// empty and could not otherwise tell that a handshake on a path it
    /// just tore down was still on its way.
    epoch: std::sync::atomic::AtomicU64,
    peer_epochs: Mutex<HashMap<iroh::EndpointId, u64>>,
    /// Set when the node says goodbye to a successor
    /// ([`P2p::close_for_successor`]): no dial starts or installs after.
    closed: std::sync::atomic::AtomicBool,
    on_evict: Mutex<Option<EvictHook>>,
    /// Per peer, [`MAX_CONTROL_CHUNK_STREAMS`] permits for chunk streams on
    /// the control connection.
    control_chunks: Mutex<HashMap<iroh::EndpointId, Arc<tokio::sync::Semaphore>>>,
    /// The chunk lanes: see [`lanes`].
    lanes: lanes::Lanes,
    /// Tests: `reset_using` treats only chunk lanes as using the lost
    /// address.
    #[cfg(test)]
    affect_only_lanes: std::sync::atomic::AtomicBool,
}

/// How many chunk streams may run at once on a peer's control connection.
/// The holder serves each connection's streams from [`crate::peers`]'s 32
/// stream permits, the same ones its renewals, heartbeats and settles
/// need: bodies take at most this share of them, however many fetches the
/// requester has queued, and the rest wait here.
pub(crate) const MAX_CONTROL_CHUNK_STREAMS: usize = 4;

impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Pool")
    }
}

impl Pool {
    fn new(lane_idle: Duration) -> Self {
        Self {
            lanes: lanes::Lanes::new(lane_idle),
            #[cfg(test)]
            affect_only_lanes: Default::default(),
            connections: Mutex::new(HashMap::new()),
            tracked: Mutex::new(HashMap::new()),
            track_seq: std::sync::atomic::AtomicU64::new(0),
            probing: Mutex::new(HashSet::new()),
            probes: std::sync::atomic::AtomicUsize::new(0),
            cut: Mutex::new(HashSet::new()),
            live_cuts: std::sync::atomic::AtomicUsize::new(0),
            dialing: Mutex::new(HashMap::new()),
            epoch: std::sync::atomic::AtomicU64::new(0),
            peer_epochs: Mutex::new(HashMap::new()),
            closed: std::sync::atomic::AtomicBool::new(false),
            on_evict: Mutex::new(None),
            control_chunks: Mutex::new(HashMap::new()),
        }
    }

    fn control_chunk_streams(&self, id: iroh::EndpointId) -> Arc<tokio::sync::Semaphore> {
        self.control_chunks
            .lock()
            .unwrap()
            .entry(id)
            .or_insert_with(|| Arc::new(tokio::sync::Semaphore::new(MAX_CONTROL_CHUNK_STREAMS)))
            .clone()
    }

    fn gate(&self, id: &iroh::EndpointId) -> Option<ConnectionSlot> {
        self.connections.lock().unwrap().get(id).cloned()
    }

    /// What a dial to `id` must find unchanged to install its connection.
    fn epoch_of(&self, id: &iroh::EndpointId) -> (u64, u64) {
        let peer = self.peer_epochs.lock().unwrap().get(id).copied();
        (
            self.epoch.load(std::sync::atomic::Ordering::SeqCst),
            peer.unwrap_or(0),
        )
    }

    /// Dials begun so far will not install their connections.
    fn invalidate_dials(&self) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// The same for dials to `id` alone.
    fn invalidate_dials_to(&self, id: iroh::EndpointId) {
        *self.peer_epochs.lock().unwrap().entry(id).or_insert(0) += 1;
    }

    fn is_closed(&self) -> bool {
        self.closed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Probe the connection pooled for `id`, if any, in the background.
    /// At most one probe per peer runs at a time.
    fn suspect(self: &Arc<Self>, id: iroh::EndpointId, why: Suspicion) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.gate(&id).is_none() {
            return;
        }
        if !self.probing.lock().unwrap().insert(id) {
            return;
        }
        self.probes
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let pool = self.clone();
        rt.spawn(async move {
            pool.probe(id, why).await;
            pool.probing.lock().unwrap().remove(&id);
        });
    }

    async fn probe(&self, id: iroh::EndpointId, why: Suspicion) {
        let Some(gate) = self.gate(&id) else {
            return;
        };
        // Clone out rather than hold the slot: a probe must never block
        // a request's dial.
        let Some(conn) = gate.lock().await.clone() else {
            return;
        };
        let stable = conn.stable_id();
        if conn.close_reason().is_some() {
            // Closed cleanly (by the peer, or by us): nothing is stale
            // about the peer's address, so just stop handing it out.
            self.unpool(&gate, stable).await;
            return;
        }
        let window = match why {
            Suspicion::Unanswered => PROBE_WINDOW,
            Suspicion::Restarted => RESTART_PROBE_WINDOW,
        };
        // The peer's other connections (the ones it dialed to us, other
        // ALPNs), and what each had received when the probe began; and
        // the addresses this one talks to.
        let others = self.other_connections(id, stable);
        let addrs: Vec<iroh::TransportAddr> = conn
            .paths()
            .iter()
            .map(|p| p.remote_addr().clone())
            .collect();
        if self.alive(&conn, id, window).await {
            tracing::debug!(peer = %id.fmt_short(), ?why, "pooled connection answered its probe");
        } else if live_elsewhere(
            &others
                .iter()
                .map(|(c, before, at)| OtherConn {
                    open: c.close_reason().is_none(),
                    // (Decrypted: junk on it does not show that the peer lives.)
                    heard: Frames::of(c).heard_since(before),
                    selected: at.clone(),
                })
                .collect::<Vec<_>>(),
            &addrs,
        ) {
            // This connection is dead, but the peer is not: another
            // connection to the same address (the same incarnation — a
            // restarted one listens on a new port) heard from it
            // meanwhile. Drop this one only. Closing them all (the dead-
            // incarnation remedy below) cut a live lease holder's
            // backup appends mid-flight — the holder's own connection
            // to its backup was fine — and the backup sealed it
            // (slow-s3-no-seal: a forward stuck on a broken pooled
            // connection timed out, the probe found that connection
            // silent, and every connection to the holder was closed).
            tracing::info!(
                peer = %id.fmt_short(),
                ?why,
                window_ms = window.as_millis() as u64,
                "pooled P2P connection is dead, the peer is not (another connection to it is \
                 live); replacing only this one"
            );
            if let Some(conn) = self.unpool(&gate, stable).await {
                close_unless_closed(&conn, b"unresponsive");
            }
        } else {
            tracing::info!(
                peer = %id.fmt_short(),
                ?why,
                window_ms = window.as_millis() as u64,
                "pooled P2P connection is dead (peer restarted or gone); evicting it"
            );
            self.evict(id, stable, "unresponsive").await;
        }
    }

    /// Did `conn` show any sign of life within `window`? A `Ping` goes
    /// out on a fresh stream (its STREAM frame is ACK-eliciting); the
    /// answer is yes as soon as the connection receives any frame that shows
    /// it, or the `Pong` ([`AnswerWait`]).
    async fn alive(
        &self,
        conn: &iroh::endpoint::Connection,
        expect: iroh::EndpointId,
        window: Duration,
    ) -> bool {
        let rtt = conn.paths().iter().map(|p| p.rtt()).max();
        let mut wait = AnswerWait::new(Frames::of(conn), window, rtt.unwrap_or_default());
        let mut looked = tokio::time::Instant::now();
        let ping = async {
            let (mut send, mut recv) = conn.open_bi().await?;
            ensure_remote(conn, expect)?;
            write_payload(&mut send, &Payload::Ping { node_id: 0 }).await?;
            send.finish().ok();
            let body = read_payload(&mut recv).await?;
            anyhow::ensure!(matches!(body, Payload::Pong { .. }), "not a pong");
            anyhow::Ok(())
        };
        tokio::pin!(ping);
        let mut ping_done = false;
        loop {
            if conn.close_reason().is_some() {
                return false;
            }
            let since = looked.elapsed();
            looked += since;
            if let Some(alive) = wait.look(Frames::of(conn), since) {
                return alive;
            }
            tokio::select! {
                res = &mut ping, if !ping_done => {
                    if res.is_ok() {
                        return true;
                    }
                    // A failed ping alone proves nothing (the stream may
                    // have been refused); keep watching the counter.
                    ping_done = true;
                }
                _ = tokio::time::sleep(PROBE_TICK) => {}
            }
        }
    }

    /// Take `stable`'s connection out of `gate` if it is still the one
    /// pooled there.
    async fn unpool(
        &self,
        gate: &ConnectionSlot,
        stable: usize,
    ) -> Option<iroh::endpoint::Connection> {
        let mut slot = gate.lock().await;
        match slot.as_ref() {
            Some(conn) if conn.stable_id() == stable => slot.take(),
            _ => None,
        }
    }

    /// Every open connection to `id` other than `stable`'s, with its
    /// [`Frames`] now and its selected path's address.
    fn other_connections(
        &self,
        id: iroh::EndpointId,
        stable: usize,
    ) -> Vec<(
        iroh::endpoint::Connection,
        Frames,
        Option<iroh::TransportAddr>,
    )> {
        let tracked = self.tracked.lock().unwrap();
        tracked
            .get(&id)
            .map(|list| {
                list.iter()
                    .filter_map(|weak| weak.upgrade())
                    .filter(|c| c.stable_id() != stable && c.close_reason().is_none())
                    .map(|c| {
                        let frames = Frames::of(&c);
                        let at = c
                            .paths()
                            .iter()
                            .find(|p| p.is_selected())
                            .map(|p| p.remote_addr().clone());
                        (c, frames, at)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Track `conn`; `false` if it already was.
    fn track(&self, conn: &iroh::endpoint::Connection) -> bool {
        let mut tracked = self.tracked.lock().unwrap();
        let list = tracked.entry(conn.remote_id()).or_default();
        let stable = conn.stable_id();
        let mut known = false;
        list.retain(|weak| {
            weak.upgrade().is_some_and(|c| {
                known |= c.stable_id() == stable;
                c.close_reason().is_none()
            })
        });
        if !known {
            let seq = self
                .track_seq
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            list.push(TrackedConn {
                seq,
                at: Instant::now(),
                weak: conn.weak_handle(),
            });
        }
        !known
    }

    /// When the handshake of `conn`, which the caller holds (so that its
    /// `stable_id` names it alone), completed.
    fn established(
        &self,
        id: &iroh::EndpointId,
        conn: &iroh::endpoint::Connection,
    ) -> Option<Instant> {
        let tracked = self.tracked.lock().unwrap();
        tracked.get(id)?.iter().find_map(|t| {
            t.upgrade()
                .is_some_and(|c| c.stable_id() == conn.stable_id())
                .then_some(t.at)
        })
    }

    /// The open connections to `id` the pool tracks, with their sequence
    /// numbers.
    fn live_connections(&self, id: iroh::EndpointId) -> Vec<(u64, iroh::endpoint::Connection)> {
        self.tracked
            .lock()
            .unwrap()
            .get(&id)
            .into_iter()
            .flatten()
            .filter_map(|t| t.upgrade().map(|conn| (t.seq, conn)))
            .filter(|(_, conn)| conn.close_reason().is_none())
            .collect()
    }

    fn tracked_connections(&self) -> Vec<iroh::endpoint::Connection> {
        let tracked = self.tracked.lock().unwrap();
        let all = tracked.values().flatten();
        all.filter_map(|weak| weak.upgrade()).collect()
    }

    /// What a dial's stuck timer starts from: the connections open now and
    /// their [`Frames`].
    fn stuck_seen(&self, id: iroh::EndpointId) -> StuckSeen {
        self.live_connections(id)
            .into_iter()
            .filter(|(_, conn)| conn.alpn() != BULK_ALPN)
            .map(|(seq, conn)| (seq, Frames::of(&conn)))
            .collect()
    }

    /// Close the peer's live connections when none of them holds iroh's
    /// selected path (`selected` says whether one does). Returns how many
    /// were closed.
    ///
    /// iroh sends the first packets of a new connection to the peer's one
    /// selected path (`remote_state.rs`, `handle_msg_send_datagram`) and
    /// re-selects it when a connection is added or a path event arrives;
    /// `handle_connection_close` clears it only on the last close. After
    /// `reset_using` closed the connections that used a lost address, the
    /// selection can still be that address while the ones left (gossip's,
    /// say) run over others: they gave neither event, every dial to the
    /// peer timed out, and nothing changed for as long as they lived (130 s
    /// and more in `tests/addr_churn.rs` under load). With none left iroh
    /// drops the selection and the dial's next retransmission goes to
    /// every address. This can go once iroh re-selects on a close.
    ///
    /// Only a silent connection is what the dial is stuck behind: one
    /// that heard from the peer since the previous look (`seen`; the
    /// dial's timer calls this every interval, starting from the
    /// connections open when the dial began) is live, whether it came up
    /// before the dial or during it, and is kept. A connection seen for
    /// the first time (the peer's own dial to us, which is what makes a
    /// dial of ours slow under load) proves the peer reachable, and iroh
    /// re-selects the path when one is added: nothing is closed at that
    /// look, and if the new connection then stays silent without the
    /// selection it is closed at the next.
    ///
    /// If any live connection holds the selection it is a valid one and
    /// the dial is merely slow: nothing is closed, since `request` does
    /// not retry and closing healthy connections would fail the peer's
    /// in-flight RPCs. Only the stall (no connection holds it) is cut. The
    /// check waits for the dial to run long instead of running in
    /// `reset_using`: the peer resets within a moment of us, and closing
    /// what it dialed in between left it with a connection we had dropped.
    /// Live connections that keep a lost selection go when the dial has timed
    /// out ([`Pool::cut_stuck`]).
    fn unstick(
        &self,
        id: iroh::EndpointId,
        seen: &mut StuckSeen,
        selected: impl Fn(&iroh::endpoint::Connection) -> bool,
    ) -> usize {
        // The control dial's stuck timer judges the control plane's
        // connections: a chunk lane neither holds the selected path it
        // looks for nor is closed by it.
        let live: Vec<_> = self
            .live_connections(id)
            .into_iter()
            .filter(|(_, conn)| conn.alpn() != BULK_ALPN)
            .collect();
        let before = std::mem::take(seen);
        let mut came_up = false;
        let mut stuck = Vec::new();
        for (seq, conn) in &live {
            let now = Frames::of(conn);
            match before.get(seq) {
                None => came_up = true,
                // (Junk on it keeps no connection: the dial would stay stuck.
                // An idle one may go as well, it is only in the way.)
                Some(was) if !now.heard_since(was) => stuck.push(conn.clone()),
                Some(_) => {}
            }
            seen.insert(*seq, now);
        }
        if came_up || live.iter().any(|(_, conn)| selected(conn)) {
            return 0;
        }
        for conn in &stuck {
            conn.close(
                iroh::endpoint::VarInt::from_u32(0),
                b"a dial to the peer is stuck behind this connection",
            );
        }
        if !stuck.is_empty() {
            tracing::info!(
                peer = %id.fmt_short(),
                closed = stuck.len(),
                "a dial is stuck behind connections that lack iroh's selected path; closed them"
            );
            let hook = self.on_evict.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook(id);
            }
        }
        stuck.len()
    }

    /// After a dial to the peer timed out: close its live connections too, chunk
    /// lanes included, if none has iroh's selected path and none came up since
    /// the dial began (`before`: those open then). Returns whether it did.
    ///
    /// They are what [`Pool::unstick`] keeps, and iroh keeps the selection as
    /// long as one of them lives. When it is an address that is gone, no dial of
    /// ours gets through for all that time (150 s and more in
    /// `tests/addr_churn.rs`: each end had selected another address, and this
    /// end's went away). A connection that comes up makes iroh select anew.
    ///
    /// iroh gives no path of its selection to a connection that the peer dialed.
    /// So when only such ones are left, a good selection looks the same as a
    /// lost one, and only a dial that had all its time tells them apart. A dial
    /// that is slow and comes through closes nothing. One that times out over a
    /// good address closes them as well: the peer's requests under way on them
    /// then end without an answer, as on any broken connection, and are asked
    /// again. Once, until a dial comes through: where the peer reaches us and we
    /// never reach it, it must not be cut off again and again.
    ///
    /// Nothing gentler is public in iroh 1.1: closing some of them selects
    /// nothing, and a dial to other addresses goes to the selected one all the
    /// same.
    fn cut_stuck(
        &self,
        id: iroh::EndpointId,
        before: &HashSet<u64>,
        selected: impl Fn(&iroh::endpoint::Connection) -> bool,
    ) -> bool {
        let live = self.live_connections(id);
        let came_up = live.iter().any(|(seq, _)| !before.contains(seq));
        if live.is_empty() || came_up || live.iter().any(|(_, conn)| selected(conn)) {
            return false;
        }
        if !self.cut.lock().unwrap().insert(id) {
            return false;
        }
        for (_, conn) in &live {
            conn.close(
                iroh::endpoint::VarInt::from_u32(0),
                b"a dial to the peer is stuck behind this connection",
            );
        }
        // (Not among the arguments below: they are evaluated only when logged.)
        let cuts = (self.live_cuts).fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        tracing::warn!(
            peer = %id.fmt_short(),
            closed = live.len(),
            cuts,
            "a dial to the peer timed out and none of its connections has iroh's selected path; \
             closed them all, the live ones too, so that the next dial tries every address"
        );
        let hook = self.on_evict.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(id);
        }
        true
    }

    /// Plan 31 C8: close every pooled and tracked connection.
    async fn close_all(&self, why: &'static str) -> usize {
        self.invalidate_dials();
        self.drop_all_lanes(why);
        let slots: Vec<ConnectionSlot> =
            self.connections.lock().unwrap().values().cloned().collect();
        let mut closed = 0usize;
        for slot in slots {
            if let Some(conn) = slot.lock().await.take() {
                if conn.close_reason().is_none() {
                    conn.close(iroh::endpoint::VarInt::from_u32(0), why.as_bytes());
                    closed += 1;
                }
            }
        }
        let tracked = std::mem::take(&mut *self.tracked.lock().unwrap());
        for conn in tracked
            .into_values()
            .flatten()
            .filter_map(|weak| weak.upgrade())
        {
            if conn.close_reason().is_none() {
                conn.close(iroh::endpoint::VarInt::from_u32(0), why.as_bytes());
                closed += 1;
            }
        }
        closed
    }

    /// Close every open connection, pooled or tracked, that has a direct
    /// path over one of the `lost` local addresses
    /// ([`crate::addrs::path_uses_lost`]), and every one for which that
    /// cannot be told (no path at all, or a direct one whose local
    /// address noq does not know); then run the evict hook for each peer
    /// that lost one, so it is re-dialed and its gossip link re-formed at
    /// once. A connection whose paths all run between addresses that are
    /// still there is left alone.
    ///
    /// Any open path counts, not only the selected one: each end selects
    /// its own path, and a connection that one end resets while the other
    /// keeps it is worse than either — the close frame may go out over the
    /// dead path, and the keeping end then waits on a connection the other
    /// end forgot (seen in `tests/addr_churn.rs`: a 23 s gap). Both ends
    /// see the same set of paths, so on a peer on this host — the case a
    /// lost address breaks — both reset the same connections. Returns
    /// `(closed, kept)`. See [`watch_local_addrs`].
    async fn reset_using(
        &self,
        lost: &HashSet<std::net::IpAddr>,
        why: &'static str,
    ) -> (usize, usize) {
        // Before the slots are looked at: a handshake still running may be
        // on a lost address, and must not be installed once this is done.
        self.invalidate_dials();
        let affected = |conn: &iroh::endpoint::Connection| {
            #[cfg(test)]
            if self
                .affect_only_lanes
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return conn.alpn() == BULK_ALPN;
            }
            let paths = conn.paths();
            let mut verdict = Some(false);
            for path in paths.iter() {
                // A relay path does not use a local interface address the
                // way a direct one does: the relay connection is TCP, and
                // its own reconnect handles a lost source address.
                let iroh::TransportAddr::Ip(remote) = path.remote_addr() else {
                    continue;
                };
                let local = match path.local_addr() {
                    iroh::endpoint::LocalTransportAddr::Ip(ip) => *ip,
                    _ => None,
                };
                match crate::addrs::path_uses_lost(Some(remote.ip()), local, lost) {
                    Some(true) => return true,
                    Some(false) => {}
                    None => verdict = None,
                }
            }
            // No path left at all, or one whose local end is unknown.
            paths.iter().next().is_none() || verdict.is_none()
        };
        // Another address is gone, and with it a selection that was good so far.
        self.cut.lock().unwrap().clear();
        // iroh selects anew when it finds a path on the lost address dead, but
        // not when we close the connection first ([`Pool::cut_stuck`]). (Told now
        // which ones go: the path is no longer there afterwards.)
        let lose: Vec<_> = (self.tracked_connections().into_iter())
            .filter(|conn| conn.close_reason().is_none() && affected(conn))
            .collect();
        let _ = tokio::time::timeout(RESELECT_WAIT, async {
            while lose.iter().any(selected_by_us) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        let affected = |conn: &iroh::endpoint::Connection| {
            lose.iter().any(|c| c.stable_id() == conn.stable_id()) || affected(conn)
        };
        let mut peers: HashSet<iroh::EndpointId> = HashSet::new();
        let (mut closed, mut kept) = (0usize, 0usize);
        let slots: Vec<(iroh::EndpointId, ConnectionSlot)> = self
            .connections
            .lock()
            .unwrap()
            .iter()
            .map(|(id, slot)| (*id, slot.clone()))
            .collect();
        for (id, slot) in slots {
            let mut slot = slot.lock().await;
            match slot.as_ref() {
                Some(conn) if conn.close_reason().is_none() && affected(conn) => {
                    if let Some(conn) = slot.take() {
                        conn.close(iroh::endpoint::VarInt::from_u32(0), why.as_bytes());
                    }
                    closed += 1;
                    peers.insert(id);
                }
                Some(conn) if conn.close_reason().is_none() => kept += 1,
                _ => {}
            }
        }
        for conn in self.tracked_connections() {
            if conn.close_reason().is_some() {
                continue;
            }
            if affected(&conn) {
                conn.close(iroh::endpoint::VarInt::from_u32(0), why.as_bytes());
                closed += 1;
                // A lane that lost its address says nothing of the peer's
                // control connection: it is closed (and dropped from the
                // lane map below), but the evict hook, which re-dials the
                // peer and re-forms gossip, is for the control plane.
                if conn.alpn() != BULK_ALPN {
                    peers.insert(conn.remote_id());
                }
            } else {
                kept += 1;
            }
        }
        self.prune_lanes();
        let hook = self.on_evict.lock().unwrap().clone();
        if let Some(hook) = hook {
            for id in peers {
                hook(id);
            }
        }
        (closed, kept)
    }

    /// Drop `stable`'s connection from the pool (if it is still the one
    /// pooled for `id`) and close it, so requests still waiting on it
    /// fail now instead of at their own timeouts; then close every other
    /// connection to `id` (see [`Pool`] for why).
    async fn evict(&self, id: iroh::EndpointId, stable: usize, why: &'static str) {
        let Some(gate) = self.gate(&id) else {
            return;
        };
        let Some(conn) = self.unpool(&gate, stable).await else {
            return;
        };
        self.invalidate_dials_to(id);
        close_unless_closed(&conn, why.as_bytes());
        let others = self.tracked.lock().unwrap().remove(&id).unwrap_or_default();
        self.drop_lanes(id);
        let mut closed = 0usize;
        for other in others.iter().filter_map(|weak| weak.upgrade()) {
            if other.close_reason().is_none() {
                other.close(
                    iroh::endpoint::VarInt::from_u32(0),
                    b"peer incarnation is dead; resetting",
                );
                closed += 1;
            }
        }
        tracing::debug!(peer = %id.fmt_short(), closed, "closed every connection to the peer");
        let hook = self.on_evict.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(id);
        }
    }
}

/// What a probe saw of one of the peer's other connections (a chunk lane
/// counts, as any tracked connection does): open, and how many datagrams it
/// had received when the probe began and ended, and the address its selected
/// path goes to.
#[derive(Debug, Clone)]
struct OtherConn {
    open: bool,
    /// A frame since the probe began.
    heard: bool,
    selected: Option<iroh::TransportAddr>,
}

/// Is the peer alive although the connection probed is silent? Another open
/// connection to one of the same addresses (the same incarnation: a
/// restarted one listens on a new port) heard from it meanwhile.
fn live_elsewhere(others: &[OtherConn], addrs: &[iroh::TransportAddr]) -> bool {
    others
        .iter()
        .any(|c| c.open && c.heard && c.selected.as_ref().is_some_and(|a| addrs.contains(a)))
}

/// Resets the connections that used a local address on an admitted
/// interface ([`AddrPolicy`]) when it disappears — an interface went down
/// or away, or lost its address.
///
/// noq does migrate a path whose local address vanished, but when the
/// vanished address is also the *remote* one — a peer on this same host,
/// reached over a local address — it re-opens the path to that same dead
/// address, still marked validated and available, and keeps scheduling
/// stream data onto it until the path idles out; a stream that had data in
/// flight there (gossip's long-lived ones) could stay stuck for minutes. A
/// fresh connection lands on an address that exists within a round trip,
/// so on such a loss every connection whose selected path had the lost
/// address at either end — or whose path cannot be told — is closed
/// (peers get the close frame and drop theirs at once), and the evict
/// hook re-dials each such peer and re-forms gossip ([`Pool::reset_using`]).
/// Connections to other peers, over other addresses, carry on. Addresses
/// on refused interfaces (container bridges, which come and go all the
/// time) never trigger this: the link does not use them (see
/// [`crate::addrs`]).
///
/// `CONSTELLATION_P2P_TEST_NO_ADDR_WATCH=1` turns the watch off. It is a
/// test switch, not a knob: with it (and the old address and path idle
/// settings) `tests/addr_churn.rs` measures the behaviour before this
/// fix.
async fn watch_local_addrs(pool: Weak<Pool>, policy: AddrPolicy) {
    use iroh::Watcher;
    if std::env::var("CONSTELLATION_P2P_TEST_NO_ADDR_WATCH").is_ok_and(|v| v == "1") {
        tracing::warn!("CONSTELLATION_P2P_TEST_NO_ADDR_WATCH: local address losses are ignored");
        return;
    }
    // Our own monitor, not iroh's address watch: without relays iroh
    // refreshes its direct addresses only on its 20–25 s periodic run
    // after the first link change, not on each one.
    let monitor = match netwatch::netmon::Monitor::new().await {
        Ok(monitor) => monitor,
        Err(error) => {
            // Expected in a container without netlink access; the paths
            // still idle out, only slower.
            tracing::info!(%error, "no network monitor; a lost local address is noticed only \
                 when the paths using it idle out");
            return;
        }
    };
    let mut state = monitor.interface_state();
    let mut known = policy.admitted_local_ips(&crate::addrs::interfaces_of(&state.get()));
    while let Ok(now) = state.updated().await {
        let now = policy.admitted_local_ips(&crate::addrs::interfaces_of(&now));
        let lost: Vec<std::net::IpAddr> = known.difference(&now).copied().collect();
        known = now;
        if lost.is_empty() {
            continue;
        }
        let Some(pool) = pool.upgrade() else {
            return;
        };
        let lost: HashSet<std::net::IpAddr> = lost.into_iter().collect();
        let (closed, kept) = pool.reset_using(&lost, "local address gone").await;
        tracing::info!(
            ?lost,
            closed,
            kept,
            "a local P2P address disappeared; reset the peer connections that used it, to \
             re-dial over the remaining ones"
        );
    }
}

/// How often one peer's P2P version mismatch is logged
/// ([`log_version_mismatch`]).
const VERSION_LOG_EVERY: Duration = Duration::from_secs(60);

/// When each peer's version mismatch was last logged (by endpoint id).
static VERSION_LOGGED: std::sync::LazyLock<Mutex<HashMap<[u8; 32], std::time::Instant>>> =
    std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));

/// Whether `peer`'s version mismatch is due to be logged (once per
/// [`VERSION_LOG_EVERY`]); marks it logged.
pub(crate) fn version_log_due(peer: &iroh::EndpointId) -> bool {
    let now = std::time::Instant::now();
    let mut logged = VERSION_LOGGED.lock().unwrap();
    logged.retain(|_, at| now.duration_since(*at) < VERSION_LOG_EVERY);
    match logged.entry(*peer.as_bytes()) {
        std::collections::hash_map::Entry::Occupied(_) => false,
        std::collections::hash_map::Entry::Vacant(v) => {
            v.insert(now);
            true
        }
    }
}

fn alpn_name(alpn: &[u8]) -> String {
    String::from_utf8_lossy(alpn).into_owned()
}

/// Whether a failed dial is the peer refusing every ALPN offered: the TLS
/// `no_application_protocol` alert, which rustls reports as "peer doesn't
/// support any known protocol" — a node of another P2P version.
pub(crate) fn refused_alpn(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut text = format!("{err} {err:?}");
    let mut source = err.source();
    while let Some(e) = source {
        text.push(' ');
        text.push_str(&e.to_string());
        source = e.source();
    }
    let text = text.to_ascii_lowercase();
    text.contains("known protocol")
        || text.contains("no_application_protocol")
        || text.contains("noapplicationprotocol")
}

/// Review should-fix 2 (chunk close-stall-metered): a P2P version
/// mismatch, logged by name — rate-limited per peer, at `warn`, since
/// nodes of different versions do not talk P2P at all (every forward,
/// stream and backup between them fails over to S3 paths). `theirs`:
/// the version the peer speaks, when known.
pub(crate) fn log_version_mismatch(peer: &iroh::EndpointId, theirs: Option<&[u8]>, inbound: bool) {
    let ours = alpn_name(ALPN);
    match theirs {
        Some(theirs) => tracing::warn!(
            peer = %peer.fmt_short(),
            ours,
            theirs = alpn_name(theirs),
            inbound,
            "P2P protocol version mismatch: the peer speaks another version and the two \
             nodes cannot talk P2P (a cluster upgrades all its nodes together)"
        ),
        None => tracing::warn!(
            peer = %peer.fmt_short(),
            ours,
            older = ?OLDER_ALPNS.iter().map(|a| alpn_name(a)).collect::<Vec<_>>(),
            "P2P protocol version mismatch: the peer refused this node's version and \
             none it knows (it runs a newer one?); the two nodes cannot talk P2P"
        ),
    }
}

/// Close `conn` once it has been without an open path for
/// [`PATHLESS_GRACE`]. No request has to run into it first, nor does a
/// probe have to find out that it is silent.
fn close_when_pathless(conn: &iroh::endpoint::Connection) {
    use futures_lite::StreamExt;
    let Ok(rt) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let (events, weak) = (conn.path_events(), conn.weak_handle());
    let open = {
        let weak = weak.clone();
        events.filter_map(move |event| {
            let rtt = match event {
                iroh::endpoint::PathEvent::Closed { last_stats, .. } => Some(last_stats.rtt),
                _ => None,
            };
            weak.upgrade().map(|conn| (conn.paths().len(), rtt))
        })
    };
    rt.spawn(async move {
        if !left_without_path(open).await {
            return;
        }
        if let Some(conn) = weak.upgrade() {
            tracing::info!(
                peer = %conn.remote_id().fmt_short(),
                "a P2P connection has no network path left; closing it, the next request dials"
            );
            close_unless_closed(&conn, b"no path left");
        }
    });
}

/// `open` tells the number of open paths at every change, and the round trip
/// time of a path that ended: whether the number stays 0 for the grace
/// ([`PATHLESS_GRACE`]). `false` once the connection has closed.
async fn left_without_path(
    open: impl futures_lite::Stream<Item = (usize, Option<Duration>)>,
) -> bool {
    use futures_lite::StreamExt;
    tokio::pin!(open);
    let mut until: Option<tokio::time::Instant> = None;
    let mut rtt = Duration::ZERO;
    loop {
        let next = match until {
            None => open.next().await,
            Some(at) => match tokio::time::timeout_at(at, open.next()).await {
                Ok(next) => next,
                Err(_) => return true,
            },
        };
        until = match next {
            None => return false,
            Some((open, ended)) => {
                rtt = ended.unwrap_or(rtt);
                let grace = (rtt * 3).clamp(PATHLESS_GRACE, PATHLESS_GRACE_MAX);
                (open == 0).then(|| until.unwrap_or_else(|| tokio::time::Instant::now() + grace))
            }
        };
    }
}

/// Close `conn` with `reason` unless it is closed already. The transport
/// takes a second close for a new reason, so a connection the peer had
/// just closed (with a goodbye, say) would read as closed locally to
/// whoever then asks why, and the probe that found it dead closes it
/// again as a matter of course.
fn close_unless_closed(conn: &iroh::endpoint::Connection, reason: &[u8]) {
    if conn.close_reason().is_none() {
        conn.close(iroh::endpoint::VarInt::from_u32(0), reason);
    }
}

/// The peer refused [`ALPN`]: dial it once with each of [`OLDER_ALPNS`]
/// to learn which version it speaks, close at once, and log the mismatch.
async fn probe_peer_version(endpoint: Endpoint, peer: EndpointAddr, limit: Duration) {
    let theirs = peer_version(&endpoint, &peer, limit).await;
    log_version_mismatch(&peer.id, theirs, false);
}

/// Which of [`OLDER_ALPNS`] `peer` accepts, if any (the connection is
/// closed at once).
async fn peer_version(
    endpoint: &Endpoint,
    peer: &EndpointAddr,
    limit: Duration,
) -> Option<&'static [u8]> {
    for &alpn in OLDER_ALPNS {
        if let Ok(Ok(conn)) =
            tokio::time::timeout(limit, endpoint.connect(peer.clone(), alpn)).await
        {
            conn.close(
                iroh::endpoint::VarInt::from_u32(VERSION_MISMATCH),
                &version_reason(),
            );
            return Some(alpn);
        }
    }
    None
}

/// The QUIC close code of a connection refused for its P2P version.
pub(crate) const VERSION_MISMATCH: u32 = 0x5645; // "VE"

/// The close reason naming this node's version.
pub(crate) fn version_reason() -> Vec<u8> {
    format!(
        "P2P protocol version mismatch: this node speaks {}",
        alpn_name(ALPN)
    )
    .into_bytes()
}

/// Watches every completed handshake: tracks the connection (for
/// [`Pool::evict`]), and on an inbound one — a peer dialing us afresh
/// may be a new incarnation behind a connection we still pool — has the
/// pooled connection probed.
///
/// An inbound handshake completes before any allowlist check: the QUIC
/// handshake proves only that the peer holds *some* key, and the
/// registry check happens later, in the ALPN handler. Tracking every
/// inbound connection here would let anyone who can reach the endpoint
/// grow [`Pool::tracked`] without bound — one entry per fresh random
/// key, each pinning its dead connection's allocation through the weak
/// handle — before ever being refused. So an inbound connection is
/// tracked and probed only when its key is already on the allowlist.
/// A peer that enrolled since the last registry read is tracked later,
/// once its key is enrolled ([`P2p::admitted`]): left untracked,
/// its connections outlived the eviction of its dead incarnation, and
/// kept iroh's selected path to it on the dead port
/// (`git-under-flock-causal`: the reader mounted a second after the lock
/// owner; after its restart the owner could not dial it for 35 minutes).
///
/// Plan 31 C8: it is also where [`Admission`] is enforced — an inbound
/// connection is refused right after its handshake while this endpoint is
/// dial-only or quiesced, and an outbound one before any packet is sent
/// while quiesced — so the refusal covers every ALPN (our requests and
/// gossip's) with no change to either protocol.
#[derive(Debug)]
struct InboundWatch {
    pool: Weak<Pool>,
    allow: Weak<Mutex<Allowlist>>,
    admission: Arc<Admission>,
}

/// Plan 31 C8: which connections this endpoint admits (`P2pMode::DialOnly`
/// refuses inbound ones; a host suspension refuses inbound ones and every
/// outbound dial but this node's own requests — gossip's). Plain atomics:
/// read once per handshake.
#[derive(Debug, Default)]
struct Admission {
    refuse_inbound: std::sync::atomic::AtomicBool,
    refuse_gossip: std::sync::atomic::AtomicBool,
}

/// The QUIC close code an inbound connection is refused with while this
/// endpoint does not accept (dial-only, or quiesced for a suspension).
const NOT_ACCEPTING: u32 = 0x4e41; // "NA"

impl iroh::endpoint::EndpointHooks for InboundWatch {
    fn before_connect<'a>(
        &'a self,
        _remote_addr: &'a EndpointAddr,
        alpn: &'a [u8],
    ) -> impl std::future::Future<Output = iroh::endpoint::BeforeConnectOutcome> + Send + 'a {
        let refuse = alpn != ALPN
            && self
                .admission
                .refuse_gossip
                .load(std::sync::atomic::Ordering::Relaxed);
        std::future::ready(if refuse {
            iroh::endpoint::BeforeConnectOutcome::Reject
        } else {
            iroh::endpoint::BeforeConnectOutcome::Accept
        })
    }

    fn after_handshake<'a>(
        &'a self,
        conn: &'a iroh::endpoint::Connection,
    ) -> impl std::future::Future<Output = iroh::endpoint::AfterHandshakeOutcome> + Send + 'a {
        let inbound = conn.side() == iroh::endpoint::Side::Server;
        if inbound
            && self
                .admission
                .refuse_inbound
                .load(std::sync::atomic::Ordering::Relaxed)
        {
            let refused = iroh::endpoint::AfterHandshakeOutcome::Reject {
                error_code: iroh::endpoint::VarInt::from_u32(NOT_ACCEPTING),
                reason: b"not accepting connections (dial-only or suspended)".to_vec(),
            };
            return std::future::ready(refused);
        }
        if let Some(pool) = self.pool.upgrade() {
            // `contains`, not `check`: the handler's own `check` must be
            // the one that arms the miss-refresh cooldown.
            let known = !inbound
                || self.allow.upgrade().is_some_and(|allow| {
                    allow
                        .lock()
                        .unwrap()
                        .contains(&crate::identity::hex32(conn.remote_id().as_bytes()))
                });
            // A chunk lane is not a sign of a restart: a requester dials
            // them lazily, only after its control connection is up, and the
            // control connection's own handshake is the one that raises it.
            if known && pool.track(conn) {
                close_when_pathless(conn);
                if inbound && conn.alpn() != BULK_ALPN {
                    pool.suspect(conn.remote_id(), Suspicion::Restarted);
                }
            }
        }
        std::future::ready(iroh::endpoint::AfterHandshakeOutcome::accept())
    }
}

/// Probes the pooled connection if the request it guards is dropped
/// before it completes — the only trace a caller's timeout leaves.
struct InFlight {
    pool: Arc<Pool>,
    id: iroh::EndpointId,
    done: bool,
}

impl InFlight {
    fn new(pool: &Arc<Pool>, id: iroh::EndpointId) -> Self {
        Self {
            pool: pool.clone(),
            id,
            done: false,
        }
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if !self.done {
            self.pool.suspect(self.id, Suspicion::Unanswered);
        }
    }
}

/// One hash-prefix bucket of a peer's cache bloom, as gossiped.
pub struct DigestSnapshot {
    pub node_id: u64,
    pub generation: u64,
    pub bits: Vec<u8>,
    pub nbits: u64,
    pub k: u32,
    pub n: u64,
    pub bucket: u32,
    pub buckets: u32,
}

/// Add-only bloom delta. `adds` are raw hashes; the receiver routes
/// each one with this sender's `buckets`.
pub struct DigestDelta {
    pub node_id: u64,
    pub generation: u64,
    pub adds: Vec<[u8; 32]>,
    pub buckets: u32,
}

/// A chunk to write to a requester, with the serving budget that bounds
/// its memory. The budget is released when this is dropped, so the
/// stream handler holds it until the body write has finished or failed.
#[must_use]
pub struct ServedChunk {
    data: Vec<u8>,
    _hold: Box<dyn std::any::Any + Send + Sync>,
}

impl ServedChunk {
    /// `data`, with `hold` (a budget guard) kept alive as long as it.
    pub fn new(data: Vec<u8>, hold: impl std::any::Any + Send + Sync) -> Self {
        Self {
            data,
            _hold: Box::new(hold),
        }
    }

    /// A chunk that holds no budget.
    pub fn unheld(data: Vec<u8>) -> Self {
        Self::new(data, ())
    }

    pub fn bytes(&self) -> &[u8] {
        &self.data
    }
}

impl std::fmt::Debug for ServedChunk {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServedChunk")
            .field("len", &self.data.len())
            .finish()
    }
}

/// One chunk pulled from a peer, with the timing the source selector
/// needs. `ttfb` is measured to the control reply, so `ttfb` and the
/// caller's end-to-end duration bracket the body transfer.
#[derive(Debug)]
pub struct ChunkFetch {
    pub data: Vec<u8>,
    pub ttfb: std::time::Duration,
    pub rtt: Option<std::time::Duration>,
    pub path: PathKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathKind {
    Direct,
    Relay,
    Unknown,
}

impl PathKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Relay => "relay",
            Self::Unknown => "unknown",
        }
    }
}

/// What the daemon gives the endpoint so it can serve peer requests.
/// Kept as a trait object so `cli` owns the shipper/lease logic and this
/// crate stays free of filesystem concerns.
///
/// `lease_requested` is async because answering it means flushing to S3;
/// doing that on a blocking call inside the accept task would stall a
/// runtime worker.
pub trait PeerService: Send + Sync + 'static {
    /// A peer published a segment: tail now instead of at the next poll
    /// (unless this node follows the holder's log stream, which carries
    /// it). Plan 30 §M7: a hint, never the segment itself.
    fn segment_published(&self, part: &str, seq: u64, epoch: u64);
    /// Plan 30 §M7: `requester` subscribes to this node's log stream from
    /// sequence `from`. The returned receiver yields what to write on the
    /// stream, in order; the stream ends when it closes (or after an
    /// [`LogEvent::End`]). `None` refuses at once (no log to serve).
    fn log_subscribe(
        &self,
        _requester: u64,
        _req_id: u64,
        _from: u64,
        _stamp: Option<crate::message::WireStamp>,
    ) -> Option<tokio::sync::mpsc::Receiver<LogEvent>> {
        None
    }
    /// A peer wants `part`'s lease. Returns the reply to send.
    /// `epoch_applied`: see `Payload::LeaseRequest`.
    fn lease_requested(
        &self,
        part: String,
        requester: u64,
        epoch_applied: Option<u64>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>>;
    /// A peer proposed a continuation epoch. Persist the promise, then
    /// reply with an ack. Default declines (P2P-disabled / tests).
    fn epoch_proposed(
        &self,
        _epoch_id: String,
        _members: Vec<u64>,
        _base: Vec<(String, u64)>,
        _proposer: u64,
        _epoch_slack: u32,
        _closed: Option<crate::message::EpochOver>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::EpochAck {
                epoch_id: String::new(),
                member: 0,
                accepted: false,
                claim: None,
                known: 0,
                sealed: Vec::new(),
                open: None,
            }
        })
    }
    /// A peer redistributed activation. Default is a no-op.
    fn epoch_activated(&self, _activation: crate::EpochActivation) {}
    /// Plan 30 §M10: a proposer abandoned `epoch_id`. Default no-op.
    fn epoch_aborted(&self, _epoch_id: String, _proposer: u64) {}
    /// ADR-99: a member asks what became of an epoch. Default: no answer.
    fn epoch_queried(&self, _epoch_id: &str, _retired: bool) -> crate::message::EpochVerdict {
        crate::message::EpochVerdict::Unknown
    }
    /// Plan 30 §M10: a would-be taker asks for a heartbeat promise.
    /// Default refuses (P2P-disabled / tests).
    fn promise_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _key: crate::LeaseKeyWire,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::PromiseReply {
                req_id,
                granted: false,
                epoch_slack: 0,
            }
        })
    }
    /// A peer whose lease release is in doubt asks for a fresh read of the
    /// lease object. Default answers that the read failed (P2P-disabled /
    /// tests).
    fn lease_probed(
        &self,
        _requester: u64,
        req_id: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LeaseProbeReply {
                req_id,
                read: crate::LeaseReadWire::Failed,
            }
        })
    }
    /// Cooperative-cache digest snapshot from a peer.
    fn cache_digest(&self, _digest: DigestSnapshot) {}
    fn cache_digest_delta(&self, _delta: DigestDelta) {}
    /// Plan 30 §M15: a peer's exact-membership heartbeat.
    fn cache_summary(&self, _node_id: u64, _summary: crate::reconcile::Summary) {}
    /// Plan 30 §M15: a peer's exact adds/removes for one publish tick.
    fn cache_set_delta(&self, _node_id: u64, _delta: crate::reconcile::Delta) {}
    /// Plan 30 §M15: answer one reconciliation round against this node's
    /// published chunk set. The default declines (`processed: 0`), which
    /// the initiator treats as "no progress" and abandons.
    fn reconcile_requested(
        &self,
        _queries: Vec<crate::reconcile::Query>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::ReconcileReply {
                reply: crate::reconcile::Reply {
                    summary: crate::reconcile::Summary {
                        incarnation: 0,
                        seq: 0,
                        root: [0; 16],
                        count: 0,
                    },
                    processed: 0,
                    answers: Vec::new(),
                },
            }
        })
    }
    /// Plan 47 P3: the deltas this node published after `after_seq` of
    /// `incarnation`. The default is unavailable, which sends the asker
    /// to a reconciliation session.
    fn replay_requested(
        &self,
        _incarnation: u64,
        _after_seq: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::ReplayReply {
                reply: crate::reconcile::ReplayReply::unavailable(),
            }
        })
    }
    /// Serve a clean/pinned chunk, or decline with the reason (busy,
    /// absent, or recently removed — see [`ChunkDecline`]). `from_hex`
    /// is the requester's node-key hex, used for the per-peer
    /// concurrency cap.
    ///
    /// Async for the same reason as `lease_requested`: answering means
    /// reading and verifying up to a whole chunk from disk, which must
    /// not happen inline on a runtime worker.
    ///
    /// The serving budget the answer holds travels with it
    /// ([`ServedChunk`]): the caller keeps the chunk, and so the budget,
    /// until the body is written or the write gives up.
    fn serve_chunk(
        &self,
        _hash: [u8; 32],
        _from_hex: String,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<ServedChunk, ChunkDecline>> + Send + '_>,
    > {
        Box::pin(async move { Err(ChunkDecline::Busy) })
    }
    /// EC2 finding 1: `requester` (which cannot reach S3) hands us chunks
    /// to fetch from it and upload. Default refuses.
    fn chunk_handoff_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _hashes: Vec<[u8; 32]>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::ChunkHandoffReply {
                req_id,
                uploaded: false,
            }
        })
    }
    /// Non-holder asked us to journal `op`. Default declines with an
    /// empty outcome; callers treat that as `MutateOutcome::Busy`.
    #[allow(clippy::too_many_arguments)]
    fn mutate_requested(
        &self,
        _part: String,
        _requester: u64,
        req_id: u64,
        _epoch_seen: u64,
        _op: Vec<u8>,
        _rid: (u64, u32, u64),
        _acked_through: u64,
        _deps: Vec<u8>,
        _pending: Vec<[u8; 32]>,
        _proven_under: Option<(u64, i64)>,
        _applied: u64,
        _lock_tag: Vec<(u64, u64, i64, i64, u64, i64)>,
        _settle: bool,
        _routed_gen: u64,
        _touched_gen: u64,
        _inbox_ever: bool,
        _echo: Option<crate::message::WireEcho>,
        _df: crate::message::WireDoubtFence,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::MutateReply {
                req_id,
                outcome: Vec::new(),
                base: None,
                position_seq: 0,
                position_pending: None,
                position_streams: Vec::new(),
                gen: 0,
                own_chunks: 0,
                own_inos: Vec::new(),
                own_rows: Vec::new(),
                committed: false,
                non_stealable: false,
                stamp: None,
            }
        })
    }
    /// Plan 32 Step 0.1: `requester` asks this node, as the root-lease
    /// holder, to execute a snapshot batch. The sender is already checked
    /// to be `requester` (the batch's rid keys this node's dedup). Default:
    /// not the holder (a node without a snapshot executor).
    fn snapshot_batch_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _rid: (u64, u32, u64),
        _items: Vec<crate::message::SnapshotItem>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::SnapshotBatchReply {
                req_id,
                outcome: crate::message::SnapshotBatchOutcome::NotHolder,
            }
        })
    }
    /// `from` reports chunks it forwarded as pending now durable in S3
    /// ([`Payload::ChunksDurable`]). Default: ignored.
    fn chunks_durable(
        &self,
        _from: u64,
        _hashes: Vec<[u8; 32]>,
        _proven_under: Option<(u64, i64, Option<String>)>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {})
    }
    /// A GC round published the condemned pointer `_epoch`
    /// ([`Payload::CondemnedPublished`]). Default: ignored.
    fn condemned_published(&self, _epoch: u64) {}
    /// Plan 30 §M11, one way: a delegate's stream batch for the root
    /// ([`Payload::DelegateStream`]; acknowledged by the root's own
    /// [`Payload::DelegateStreamAck`]). Default: ignored.
    #[allow(clippy::too_many_arguments)]
    fn delegate_stream(
        &self,
        _from: u64,
        _req_id: u64,
        _gen: u64,
        _round: u64,
        _txs: Vec<u8>,
        _leaving: Vec<u8>,
        _leaving_barriers: Vec<u8>,
        _released: Vec<u8>,
        _stamp: Option<crate::message::WireStamp>,
        _proven_under: Option<(u64, i64)>,
    ) {
    }
    /// Plan 30 §M11, one way: the root's acknowledgement of a delegate's
    /// stream. Default: ignored.
    #[allow(clippy::too_many_arguments)]
    fn delegate_stream_acked(
        &self,
        _from: u64,
        _req_id: u64,
        _gen: u64,
        _round: u64,
        _through: u64,
        _committed: u64,
        _refused: bool,
        _archive_bound: bool,
        _committed_on_group: u64,
    ) {
    }
    /// ReleaseCut round 8, one way: the root took generation `gen` on and
    /// now takes this delegate's stream ([`Payload::DelegateStreamResume`]).
    /// Default: ignored.
    fn delegate_stream_resume(&self, _from: u64, _gen: u64) {}
    /// Plan 30 §M11 phase 2b: a delegate's append to this backup.
    /// Default: sealed (nothing held).
    fn deleg_backup_append_requested(
        &self,
        _from: u64,
        req_id: u64,
        gen: u64,
        _txs: Vec<u8>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::DelegBackupAck {
                req_id,
                gen,
                acked: 0,
                sealed: true,
            }
        })
    }
    /// Plan 30 §M11 phase 2b: the root's seal request. `None` (the default):
    /// no answer. "Holds nothing" ends the generation without the rows only
    /// this backup has, so only its store may say it.
    fn deleg_seal_requested(
        &self,
        _root: u64,
        _req_id: u64,
        _gen: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Payload>> + Send + '_>> {
        Box::pin(async { None })
    }
    /// Plan 43 C1-3: a claimant of the lease asks this node to seal `epoch`
    /// and send its tail. Default: not a member of that group.
    fn seal_tail_requested(
        &self,
        _claimant: u64,
        req_id: u64,
        (epoch, _config_version, _from_seq): (u64, u64, u64),
        _key: crate::LeaseKeyWire,
        _kept: (bool, (u64, u64), bool),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::SealedTail {
                req_id,
                epoch,
                held: false,
                empty: false,
                txs: Vec::new(),
                through: 0,
                next: None,
                members: Vec::new(),
                sealed: Vec::new(),
                refused: 0,
                short: None,
                loose: Vec::new(),
            }
        })
    }
    /// Plan 30 §M11, one way: a delegate's renewal (answered by the
    /// root's own [`Payload::DelegRenewed`]). Default: ignored. The reply
    /// to the request itself is [`Payload::Ok`], or the returned payload
    /// (plan 41 R2: [`Payload::DelegRenewedOffCore`], the root's answer from
    /// outside its stuck core). The request is queued when the call is made;
    /// the returned future may wait for the root's off-core read of its lease
    /// (plan 41 D3) before it answers.
    #[allow(clippy::too_many_arguments)]
    fn deleg_renew(
        &self,
        _from: u64,
        _req_id: u64,
        _gen: u64,
        _round: u64,
        _backup: u64,
        _stream_head: u64,
        _stream_head_at: i64,
        _first: bool,
        _stamp: Option<crate::message::WireStamp>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Payload>> + Send + '_>> {
        Box::pin(async { None })
    }
    /// One way: a delegate's off-core renewal ([`Payload::DelegRenewOffCore`],
    /// answered by the root's [`Payload::DelegRenewed`]). Default: ignored;
    /// the reply is as [`Self::deleg_renew`]'s.
    fn deleg_renew_off_core(
        &self,
        _from: u64,
        _req_id: u64,
        _gen: u64,
        _round: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<Payload>> + Send + '_>> {
        Box::pin(async { None })
    }
    /// Plan 30 §M11, one way: the root's answer to a renewal. Default:
    /// ignored.
    #[allow(clippy::too_many_arguments)]
    fn deleg_renewed(
        &self,
        _from: u64,
        _req_id: u64,
        _gen: u64,
        _round: u64,
        _ttl_ms: u64,
        _locks: Vec<u8>,
        _lock_grace_ms: u64,
        _lock_floor: Vec<u8>,
        _lock_cut_at: i64,
        _lock_cut: Vec<u8>,
        _lock_barrier: i64,
        _lock_carry: Vec<u8>,
        _sent_at: i64,
        _ends: bool,
    ) {
    }
    /// Plan 46 M1.2 step 10, one way: the root asks this node to release
    /// subtrees of stream `gen` (`dirs`: postcard of `Vec<u64>`; `why`: 0 a
    /// recall, 1 a handover). Default:
    /// ignored.
    fn release_requested(&self, _root: u64, _req_id: u64, _gen: u64, _dirs: Vec<u8>, _why: u8) {}
    /// Plan 30 §M8: a strict reader's ReadIndex. Default: not the holder.
    #[allow(clippy::too_many_arguments)]
    fn read_index_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _ino: u64,
        _dir: bool,
        _name: Option<String>,
        _ahead: u8,
        _ahead_dir: u64,
        _ahead_name: String,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::ReadIndexReply {
                req_id,
                status: 1,
                holder: 0,
                gen: 0,
                position_seq: 0,
                position_pending: None,
                grant: None,
                position_streams: Vec::new(),
                ahead: None,
            }
        })
    }
    /// Plan 30 §M8: the sequencer recalls a read delegation. The default
    /// holds none, so it acks at once.
    fn read_recall_requested(
        &self,
        _holder: u64,
        req_id: u64,
        _ino: u64,
        _grant: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move { Payload::ReadRecalled { req_id } })
    }
    /// Plan 46 M1.3 step 13: the root abandons stream `gen`; this node
    /// stops honouring the read delegations its holder granted. The default
    /// holds none, so it acks at once.
    fn read_void_requested(
        &self,
        _root: u64,
        req_id: u64,
        _gen: u64,
        _restart: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move { Payload::ReadRecalled { req_id } })
    }
    /// Plan 30 §M9: the holder streams journal transactions to this node
    /// as its backup. Default: this node backs nobody (`sealed`, so the
    /// holder never counts it).
    #[allow(clippy::too_many_arguments)]
    fn backup_append_requested(
        &self,
        _holder: u64,
        req_id: u64,
        epoch: u64,
        _config_version_candidacy: (u64, u64),
        _from: u64,
        _txs: Vec<u8>,
        _through: u64,
        _stamp: (i64, i64, u64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::BackupAck {
                req_id,
                epoch,
                acked: 0,
                sealed: true,
                fresh: false,
                stamp: None,
            }
        })
    }
    /// Plan 30 §M9: backup-acked transactions streamed ahead of S3.
    /// Default ignores them.
    fn stream_ahead(
        &self,
        _from: u64,
        _epoch: u64,
        _base: u64,
        _txs: Vec<u8>,
        _committed: (bool, Vec<u64>),
    ) {
    }
    /// Plan 46 M1.4 step 1: an epoch member holds the hold owner's journal
    /// through `through`. Default ignores it.
    fn stream_ahead_ack(&self, _from: u64, _epoch: u64, _through: u64) {}
    /// ADR-51: an epoch member sealed the hold owner's stream for a
    /// claimant and refuses its batches. Default ignores it.
    fn stream_ahead_refused(&self, _from: u64, _epoch: u64, _sealed: bool) {}
    /// Plan 37 §8: the holder this node backs is being replaced on its
    /// own state dir; hold the seal watch (`Payload::BackupHold`).
    /// Default ignores it.
    fn backup_hold(&self, _holder: u64, _epoch: u64, _for_ms: u64) {}
    /// The lease holder's off-core liveness heartbeat
    /// ([`Payload::HolderAlive`]); the answer is whether this node's
    /// authority core is responsive ([`Payload::HolderAliveAck`]).
    /// Default ignores it and answers no.
    fn holder_alive(
        &self,
        _holder: u64,
        _epoch: u64,
        _candidacy: u64,
        _listed: bool,
        _beat: crate::message::Beat,
    ) -> bool {
        false
    }
    /// Plan 30 §M14: a node asks this one, as the owning sequencer, for
    /// a lock grant. Default: busy (no lock service here).
    #[allow(clippy::too_many_arguments)]
    fn lock_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _ino: u64,
        _exclusive: bool,
        _blocking: bool,
        _sent: i64,
        _clock: u64,
        _incarnation: u32,
        _waited_ms: u64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LockReply {
                req_id,
                outcome: crate::message::LockOutcomeWire::Busy,
            }
        })
    }
    /// Plan 30 §M14: the owner recalls a grant this node holds. Default:
    /// holds none, acks at once.
    fn lock_recall_requested(
        &self,
        _owner: u64,
        req_id: u64,
        _ino: u64,
        _grant: (u64, u64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LockRecalled {
                req_id,
                again: false,
            }
        })
    }
    /// Plan 30 §M14: a holder renews its grants here. Default: not the
    /// owner of any of them.
    fn lock_renew_requested(
        &self,
        _from: u64,
        req_id: u64,
        entries: Vec<crate::message::LockRenewWire>,
        _sent: (u64, i64),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LockRenewed {
                req_id,
                results: entries
                    .into_iter()
                    .map(|e| {
                        (
                            e.ino,
                            e.grant,
                            crate::message::LockRenewResultWire::NotOwner { owner: 0, gen: 0 },
                        )
                    })
                    .collect(),
            }
        })
    }
    /// Plan 30 §M14: `getlk` against this node as the owner. Default: not
    /// the owner.
    fn lock_test_requested(
        &self,
        _requester: u64,
        req_id: u64,
        _ino: u64,
        _exclusive: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
        Box::pin(async move {
            Payload::LockTestReply {
                req_id,
                outcome: crate::message::LockTestOutcomeWire::NotOwner { owner: 0 },
            }
        })
    }
    /// Plan 30 §M14, one way: a parked request's grant, pushed.
    fn lock_granted(
        &self,
        _from: u64,
        _ino: u64,
        _sent: i64,
        _outcome: crate::message::LockOutcomeWire,
        _clock: u64,
    ) {
    }
    /// One way: `from` no longer waits for `ino` in the modes named.
    fn lock_cancel(&self, _from: u64, _ino: u64, _exclusive: bool, _shared: bool, _upto: i64) {}
    /// Plan 30 §M14, one way: a holder released a grant.
    fn lock_released(&self, _from: u64, _ino: u64, _grant: (u64, u64), _position: &[u8]) {}
    /// Plan 30 §M14, one way: the holder's grant table, for a backup.
    fn lock_mirror(
        &self,
        _from: u64,
        _ver: u64,
        _grants: Vec<u8>,
        _floor: Vec<u8>,
        _final_for: Option<(u64, u64, i64, u64)>,
    ) {
    }
    /// FX-5, one way: `from` gave the epoch hold of the carried lease
    /// `key` (node, epoch, expiry) as transfer `n` to this node and holds
    /// nothing. Default ignores it.
    fn epoch_hold_nudged(&self, _from: u64, _key: (u64, u64, i64), _n: u32) {}
    /// Holder offered us this lease (placement). Default ignores it.
    fn lease_offered(&self, _part: String, _epoch: u64) {}
    /// A peer gossiped its RTT vector. Default ignores it.
    fn peer_rtts(&self, _node_id: u64, _rtts: Vec<(u64, u16)>) {}
    /// This node's id, for `Ping`/`Pong`.
    fn node_id(&self) -> u64;
    /// EC2 follow-up 3c: probe this node's own S3 path now, for a
    /// `PingS3`'s `Pong::s3_ok`. Default: unknown (`false`).
    fn s3_probe(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send + '_>> {
        Box::pin(async { false })
    }
}

/// A live P2P endpoint.
/// Plan 30 §M7: one event on a log stream, as the holder writes it and
/// the subscriber reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogEvent {
    /// Frame `n`: a segment (`(seq, S3 object bytes)`) or a heartbeat.
    Frame {
        n: u64,
        epoch: u64,
        head: u64,
        segment: Option<(u64, Vec<u8>)>,
        /// ADR-88: the holder's own stamp and the stamps it relays.
        stamp: Option<crate::message::WireStamp>,
        relayed: Vec<crate::message::WireStamp>,
    },
    /// The holder ended the subscription (`refused`: it never held).
    End { refused: bool },
}

/// How long a holder waits for one log-stream frame to be taken by a
/// subscriber before giving that subscriber up (it falls back to S3).
pub const LOG_FRAME_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

pub struct P2p {
    endpoint: Endpoint,
    gossip: Gossip,
    topic: TopicId,
    key: SecretKey,
    allow: Arc<Mutex<Allowlist>>,
    /// Registry-sourced peer addresses, fed to iroh so gossip (which
    /// bootstraps from bare endpoint ids) can actually dial them. With
    /// address publishing disabled this is the only address source.
    lookup: MemoryLookup,
    /// Broadcast handle for the joined topic, once it exists.
    sender: Arc<tokio::sync::Mutex<Option<iroh_gossip::api::GossipSender>>>,
    /// One gate per remote prevents dial storms while allowing unrelated
    /// peers to connect concurrently. QUIC streams multiplex over the
    /// retained connection. See [`Pool`] for how dead ones are evicted.
    pool: Arc<Pool>,
    /// Active relay policy label (`disabled` / `default` / URL…).
    relay: String,
    /// Plan 31 C8: dial-only and quiesced ([`InboundWatch`]).
    admission: Arc<Admission>,
    /// The path selector, fed each peer's published addresses
    /// ([`crate::addrs`]).
    preferred: Arc<PreferredPaths>,
    /// Which local interfaces' addresses [`Self::advertised_addr`] keeps.
    policy: AddrPolicy,
    /// `CONSTELLATION_P2P_DIAL_TIMEOUT_MS`, read at spawn.
    dial_timeout: Duration,
    dial_watch: Arc<DialWatch>,
    /// Failures and delays injected into the pool's dials, for tests.
    #[cfg(test)]
    test_dial: Arc<TestDial>,
    /// The liveness lane ([`Self::request_liveness`]): one connection per
    /// peer of its own, apart from [`Self::pool`].
    liveness: Mutex<HashMap<iroh::EndpointId, ConnectionSlot>>,
    /// Whether this endpoint accepts chunk lanes (always, outside tests,
    /// which build a holder as it was before them).
    speaks_lanes: bool,
}

/// Derive the gossip topic. Prefers the `gossip_secret` from
/// `meta.json` so topic membership is not guessable from a bucket name;
/// falls back to hashing the filesystem UUID for filesystems created
/// before the secret existed (weaker: anyone who learns the UUID can
/// join the topic, but messages are still signed and the allowlist still
/// gates direct connections, so the worst case is unsolicited traffic).
pub fn topic_for(gossip_secret: Option<&[u8; 32]>, fs_uuid: &str) -> TopicId {
    match gossip_secret {
        Some(s) => TopicId::from_bytes(*s),
        None => TopicId::from_bytes(*blake3::hash(fs_uuid.as_bytes()).as_bytes()),
    }
}

impl P2p {
    /// Bind the endpoint and spawn gossip. Errors are the caller's cue to
    /// run without a fast path.
    ///
    /// Relay behaviour comes from [`RelayPolicy::from_env`] unless
    /// `relay` is passed explicitly (tests).
    pub async fn spawn(key: SecretKey, topic: TopicId) -> Result<Self> {
        Self::spawn_with(key, topic, RelayPolicy::from_env()?).await
    }

    pub async fn spawn_with(key: SecretKey, topic: TopicId, relay: RelayPolicy) -> Result<Self> {
        Self::spawn_inner(key, topic, relay, true).await
    }

    /// A holder that does not speak the chunk lane ALPN, as one built
    /// before lanes: its handshakes on it are refused.
    #[cfg(test)]
    pub(crate) async fn spawn_without_lanes(key: SecretKey, topic: TopicId) -> Result<Self> {
        Self::spawn_inner(key, topic, RelayPolicy::from_env()?, false).await
    }

    async fn spawn_inner(
        key: SecretKey,
        topic: TopicId,
        relay: RelayPolicy,
        speaks_lanes: bool,
    ) -> Result<Self> {
        let lookup = MemoryLookup::new();
        let pool = Arc::new(Pool::new(path_idle_timeout()));
        let allow = Arc::new(Mutex::new(Allowlist::new()));
        let relay_mode = relay.to_iroh()?;
        let relay_label = relay.label();
        let admission = Arc::new(Admission::default());
        let preferred = Arc::new(PreferredPaths::default());
        let endpoint = Endpoint::builder(presets::Minimal)
            // Registry remains the peer directory (DESIGN.md §8). Relays
            // are optional connectivity help when direct addrs cannot
            // reach (NAT / no shared L3). See docs/reference/features/p2p-relays.md.
            .relay_mode(relay_mode)
            .secret_key(key.clone())
            .address_lookup(lookup.clone())
            .alpns(
                [ALPN, iroh_gossip::ALPN]
                    .into_iter()
                    .chain(speaks_lanes.then_some(BULK_ALPN))
                    .chain(OLDER_ALPNS.iter().copied())
                    .map(<[u8]>::to_vec)
                    .collect(),
            )
            .transport_config(transport_config(path_idle_timeout()))
            .path_selector(preferred.clone())
            .hooks(InboundWatch {
                pool: Arc::downgrade(&pool),
                allow: Arc::downgrade(&allow),
                admission: admission.clone(),
            })
            .bind()
            .await
            .context("binding the iroh endpoint")?;
        let policy = AddrPolicy::from_env();
        tokio::spawn(watch_local_addrs(Arc::downgrade(&pool), policy.clone()));
        let gossip = Gossip::builder()
            .max_message_size(crate::message::GOSSIP_MAX_MESSAGE_SIZE)
            .spawn(endpoint.clone());
        Ok(Self {
            endpoint,
            gossip,
            topic,
            key,
            allow,
            lookup,
            sender: Arc::new(tokio::sync::Mutex::new(None)),
            pool,
            relay: relay_label,
            admission,
            preferred,
            policy,
            dial_timeout: dial_timeout(),
            dial_watch: Arc::new(DialWatch::default()),
            #[cfg(test)]
            test_dial: Arc::new(TestDial::default()),
            liveness: Mutex::new(HashMap::new()),
            speaks_lanes,
        })
    }

    /// Plan 31 C8: refuse (or accept again) every inbound connection, of
    /// any ALPN, right after its handshake — `P2pMode::DialOnly`, and a
    /// suspension. Connections already open are not touched (see
    /// [`Self::close_all`]).
    pub fn set_accept_inbound(&self, accept: bool) {
        self.admission
            .refuse_inbound
            .store(!accept, std::sync::atomic::Ordering::Relaxed);
    }

    /// Plan 31 C8: refuse (or allow again) every outbound dial except
    /// this node's own requests (our ALPN) — gossip's re-dials, while
    /// suspended: the node leaves the mesh, but an op that still arrives
    /// can forward to the holder directly.
    pub fn set_gossip(&self, allow: bool) {
        self.admission
            .refuse_gossip
            .store(!allow, std::sync::atomic::Ordering::Relaxed);
    }

    /// Whether every dial has timed out for longer than twice the dial
    /// timeout (`constellation_p2p_dial_stalled`).
    pub fn dial_stalled(&self) -> bool {
        self.dial_watch.is_stalled()
    }

    /// Whether inbound connections are admitted.
    pub fn accepts_inbound(&self) -> bool {
        !self
            .admission
            .refuse_inbound
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether gossip may dial out.
    pub fn gossips(&self) -> bool {
        !self
            .admission
            .refuse_gossip
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Plan 31 C8: close every connection this endpoint has, either side,
    /// any ALPN, with a close frame, so each peer learns at once rather
    /// than at its idle timeout (a peer's pooled request fails now and
    /// its routing moves on). Returns how many were open.
    pub async fn close_all(&self, why: &'static str) -> usize {
        self.pool.close_all(why).await
    }

    /// A node that hands its identity to a successor process (the
    /// in-place upgrade's `exec`, the local handoff's exit) says goodbye:
    /// refuse new inbound connections and gossip, close every connection
    /// with a close frame ([`Self::close_all`]), then close the endpoint,
    /// which closes what is left (the liveness lane's connections are not
    /// pooled, `Pool::tracked`) and waits for the peers' acknowledgements.
    /// The endpoint is unusable afterwards.
    ///
    /// Without it the old image's UDP socket just disappears with the
    /// process: no peer is told, and each keeps its pooled connection to
    /// the dead incarnation. The successor has the same node key (the same
    /// `EndpointId`) on a new port, and a peer that sees it dial in afresh
    /// only *suspects* a restart (`Suspicion::Restarted`): it keeps
    /// sending over the old connection until its probe window
    /// (`RESTART_PROBE_WINDOW`, 2 s) closes it. A peer's answer to the
    /// successor's first request (a delegation's first renewal, say) goes
    /// into the dead connection and is lost, so that request waited out the
    /// window. A closed connection is dropped by the pool at once and with
    /// no connection left iroh forgets the dead address, so the peer's
    /// next dial reaches the successor. For a crash nothing can be said,
    /// and the probe stays; for a planned handover the old image is alive
    /// until the `exec`.
    ///
    /// `Endpoint::close` can take seconds when a peer does not answer;
    /// callers bound it. A plain daemon exit could say goodbye the same
    /// way. Returns the connections [`Self::close_all`] closed.
    pub async fn close_for_successor(&self) -> usize {
        self.set_accept_inbound(false);
        self.set_gossip(false);
        self.pool
            .closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let closed = self.pool.close_all("handed over").await;
        self.endpoint.close().await;
        closed
    }

    /// Plan 31 C8 / plan 36 settled decision 20: the host says the
    /// network changed (an interface, a route, Wi-Fi to cellular); iroh
    /// re-probes its paths now instead of when it next notices.
    pub async fn network_change(&self) {
        self.endpoint.network_change().await;
    }

    /// Teach iroh how to reach a peer learned from the registry, and
    /// prefer paths to those addresses ([`crate::addrs`]).
    pub fn learn_addr(&self, addr: EndpointAddr) {
        self.preferred.learn(&addr);
        self.lookup.add_endpoint_info(addr);
    }

    /// Every address iroh knows for this endpoint, container bridges
    /// included. What peers should dial is [`Self::advertised_addr`].
    pub fn addr(&self) -> EndpointAddr {
        self.endpoint.addr()
    }

    /// The address to publish in the registry: [`Self::addr`] without the
    /// addresses of interfaces the [`AddrPolicy`] refuses. Waits up to
    /// [`ADDR_SCAN_WAIT`] for iroh's first interface scan, so a node that
    /// mounts right after binding does not publish an empty address.
    pub async fn advertised_addr(&self) -> EndpointAddr {
        let deadline = tokio::time::Instant::now() + ADDR_SCAN_WAIT;
        while self.endpoint.addr().addrs.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.advertised_addr_now().await
    }

    /// [`Self::advertised_addr`] without the wait: for a periodic check
    /// that must not stall while the node has no address at all.
    pub async fn advertised_addr_now(&self) -> EndpointAddr {
        self.policy.filter_now(&self.endpoint.addr()).await
    }

    /// Relay policy label active on this endpoint.
    pub fn relay_label(&self) -> &str {
        &self.relay
    }

    pub fn pubkey_hex(&self) -> String {
        crate::identity::pubkey_hex(&self.key.public())
    }

    /// Update the accept-time allowlist from the registry.
    pub fn set_allowed(&self, keys: impl IntoIterator<Item = String>) {
        self.allow.lock().unwrap().replace(keys);
    }

    /// Add keys to the allowlist without removing any (a registry scan
    /// that did not read every record).
    pub fn extend_allowed(&self, keys: impl IntoIterator<Item = String>) {
        self.allow.lock().unwrap().extend(keys);
    }

    pub fn allowed_len(&self) -> usize {
        self.allow.lock().unwrap().len()
    }

    /// An inbound connection whose key is on the allowlist now (our ALPN
    /// handler admitted it, or gossip's saw the key enrolled). The
    /// handshake hook passed it over if the key was not enrolled yet then
    /// ([`InboundWatch`]): track it, and have the pooled connection
    /// probed as for any fresh inbound one.
    pub(crate) fn admitted(&self, conn: &iroh::endpoint::Connection) {
        if self.pool.track(conn) {
            close_when_pathless(conn);
            self.pool.suspect(conn.remote_id(), Suspicion::Restarted);
        }
    }

    /// An inbound chunk lane whose key is enrolled: track it (the handshake
    /// hook passed it over if the key was not enrolled yet), and nothing
    /// else: a lane raises no restart suspicion.
    pub(crate) fn admitted_bulk(&self, conn: &iroh::endpoint::Connection) {
        if self.pool.track(conn) {
            close_when_pathless(conn);
        }
    }

    /// Is `pubkey_hex` enrolled? Unlike [`P2p::check`], a miss neither
    /// asks for a registry read nor arms the refresh cooldown.
    pub(crate) fn is_allowed(&self, pubkey_hex: &str) -> bool {
        self.allow.lock().unwrap().contains(pubkey_hex)
    }

    /// Is `pubkey_hex` currently permitted? `Refresh` is reported as not
    /// allowed; the caller refreshes and asks again.
    pub fn check(&self, pubkey_hex: &str) -> Decision {
        self.allow.lock().unwrap().check(pubkey_hex)
    }

    /// Join the gossip topic, bootstrapping from `peers`, and return the
    /// receiver so the caller can drive incoming events. The sender is
    /// retained for [`P2p::broadcast`].
    pub async fn join(
        &self,
        peers: Vec<iroh::EndpointId>,
    ) -> Result<iroh_gossip::api::GossipReceiver> {
        let topic = self.gossip.subscribe(self.topic, peers).await?;
        let (tx, rx) = topic.split();
        *self.sender.lock().await = Some(tx);
        Ok(rx)
    }

    /// Broadcast a signed payload to the topic. Gossip stays signed: it is
    /// forwarded by other peers, so the transport peer is not the author. Best effort: a failure
    /// only means peers learn from their next poll instead.
    ///
    /// Gossip delivers whole datagrams, so this sends bare postcard —
    /// the 4-byte length prefix of a direct-stream frame
    /// ([`crate::message::write_payload`]) exists only to frame messages on
    /// a byte stream, and including it here would make every receiver's
    /// decode fail silently.
    pub async fn broadcast(&self, payload: &Payload) -> Result<()> {
        let msg = Signed::new(&self.key, payload)?;
        let body = msg.encode_bare()?;
        anyhow::ensure!(
            body.len() <= crate::message::GOSSIP_CONTENT_LIMIT,
            "gossip content is {} bytes, limit is {}",
            body.len(),
            crate::message::GOSSIP_CONTENT_LIMIT
        );
        let guard = self.sender.lock().await;
        let Some(tx) = guard.as_ref() else {
            anyhow::bail!("gossip topic not joined yet");
        };
        tx.broadcast(body.into()).await?;
        Ok(())
    }

    /// Broadcast `bytes` as they are, for tests of the receive path.
    #[cfg(test)]
    pub(crate) async fn broadcast_raw(&self, bytes: Vec<u8>) -> Result<()> {
        let guard = self.sender.lock().await;
        let Some(tx) = guard.as_ref() else {
            anyhow::bail!("gossip topic not joined yet");
        };
        tx.broadcast(bytes.into()).await?;
        Ok(())
    }

    /// Ask `peer` to (re)join our gossip topic neighborhood — a `Join`,
    /// as at bootstrap. Used after a peer's dead incarnation was evicted
    /// and every connection to it closed: that drops it from the active
    /// view, and neither side would otherwise re-form the link (the new
    /// incarnation's own `Join` may already have been swallowed while
    /// the stale neighbor state still stood).
    pub async fn rejoin(&self, peer: iroh::EndpointId) -> Result<()> {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering::SeqCst;
            self.test_dial.rejoins.fetch_add(1, SeqCst);
            let failed = self
                .test_dial
                .rejoin_fail
                .fetch_update(SeqCst, SeqCst, |n| n.checked_sub(1))
                .is_ok();
            anyhow::ensure!(!failed, "injected rejoin failure");
        }
        let guard = self.sender.lock().await;
        let Some(tx) = guard.as_ref() else {
            anyhow::bail!("gossip topic not joined yet");
        };
        tx.join_peers(vec![peer]).await?;
        Ok(())
    }

    /// Send `payload` to one peer and wait for a single reply.
    ///
    /// `peer` is the full [`EndpointAddr`] from the registry, not just a
    /// key: with address publishing disabled the registry record is the
    /// only way to learn how to dial.
    pub async fn request(&self, peer: EndpointAddr, payload: &Payload) -> Result<Payload> {
        self.request_carried(peer, payload)
            .await
            .map(|(reply, _)| reply)
    }

    /// [`Self::request`], with when the connection that carried it was
    /// established (`None`: not known).
    pub(crate) async fn request_carried(
        &self,
        peer: EndpointAddr,
        payload: &Payload,
    ) -> Result<(Payload, Option<Instant>)> {
        let expect = peer.id;
        let conn = self.connection(&peer).await?;
        let mut in_flight = InFlight::new(&self.pool, expect);
        let result = async {
            let opening = std::time::Instant::now();
            let (mut send, mut recv) = conn.open_bi().await.context("opening a stream")?;
            if opening.elapsed() >= Duration::from_secs(1) {
                tracing::debug!(
                    peer = %expect.fmt_short(),
                    waited_ms = opening.elapsed().as_millis() as u64,
                    "opening a stream to the peer waited (its stream limit)"
                );
            }
            // No signature on a direct stream: the connection is TLS 1.3
            // with raw public keys, so `remote_id()` is the key the peer
            // proved in the handshake, and that is the author of the reply.
            // Frames are never sent as 0-RTT early data (replayable): iroh
            // enables it in the TLS config without a switch, so clippy's
            // `disallowed-methods` forbids `into_0rtt`.
            ensure_remote(&conn, expect)?;
            write_payload(&mut send, payload).await?;
            send.finish().ok();
            read_payload(&mut recv).await
        }
        .await;
        in_flight.done = true;
        if result.is_err() {
            self.invalidate_connection(expect, conn.stable_id()).await;
        }
        let established = self.pool.established(&expect, &conn);
        result.map(|reply| (reply, established))
    }

    /// [`Self::request`] on the liveness lane: a connection to `peer` of
    /// its own, dialed by the first liveness request — and so driven,
    /// like every QUIC connection, by tasks of the runtime that dialed
    /// it (noq spawns a connection's driver where it is created). The
    /// holder's heartbeat runs on a thread with a runtime of its own;
    /// over a pooled connection, whose driver is a task of the daemon's
    /// shared runtime, a beat went out only when that runtime got to it,
    /// and a runtime held up for seconds (every worker inside a slow
    /// store call, a busy host) silenced the holder until its backup
    /// sealed it. On this lane a beat leaves the process whatever the
    /// shared runtime is doing. Only the beat uses it: nothing here
    /// probes, evicts or counts toward the pool's dial watch (the pool
    /// tracks the connection like any other, so an eviction of the peer
    /// closes it too, and the next request re-dials).
    pub async fn request_liveness(&self, peer: EndpointAddr, payload: &Payload) -> Result<Payload> {
        let expect = peer.id;
        let gate = self
            .liveness
            .lock()
            .unwrap()
            .entry(peer.id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone();
        let conn = {
            let mut slot = gate.lock().await;
            match slot.as_ref() {
                Some(conn) if conn.close_reason().is_none() => conn.clone(),
                _ => {
                    let conn = tokio::time::timeout(
                        self.dial_timeout,
                        self.endpoint.connect(peer.clone(), ALPN),
                    )
                    .await
                    .map_err(|_| anyhow::anyhow!("dialing peer timed out (liveness lane)"))?
                    .context("dialing peer (liveness lane)")?;
                    *slot = Some(conn.clone());
                    conn
                }
            }
        };
        let result = async {
            let (mut send, mut recv) = conn.open_bi().await.context("opening a stream")?;
            // Unsigned, as in `request`: the connection's key is the author.
            ensure_remote(&conn, expect)?;
            write_payload(&mut send, payload).await?;
            send.finish().ok();
            read_payload(&mut recv).await
        }
        .await;
        if result.is_err() {
            let mut slot = gate.lock().await;
            if slot
                .as_ref()
                .is_some_and(|c| c.stable_id() == conn.stable_id())
            {
                *slot = None;
            }
        }
        result
    }

    /// Fetch one chunk from `peer`. The control frames use the same
    /// unsigned postcard framing as every direct stream; the payload (up to the FS chunk
    /// size) follows as `u64be length + bytes` so we never shove 4 MiB
    /// through [`crate::message::MAX_FRAME`]. `Ok(Err(reason))` is a
    /// clean decline, distinct from a transport failure. A body longer than
    /// `max_len` is refused before anything is allocated for it.
    ///
    /// The body goes on one of the peer's chunk lanes when one is open
    /// ([`lanes`]), else on the control connection, at most
    /// [`MAX_CONTROL_CHUNK_STREAMS`] at a time. A fetch that fails on a
    /// lane is tried once on the control connection. Nothing a lane does
    /// reaches the control slot, the evict hook or the peer directory.
    pub async fn request_chunk(
        &self,
        peer: EndpointAddr,
        hash: &[u8; 32],
        max_len: u64,
    ) -> Result<std::result::Result<ChunkFetch, ChunkDecline>> {
        let expect = peer.id;
        // The control connection first: a lane is dialed only while it is
        // open, and it is where the fetch goes when no lane is.
        let control = self.connection(&peer).await?;
        let _count = self.pool.lane_request(expect);
        self.ensure_lanes(&peer);
        let mut lane_error = None;
        if let Some(lane) = self.pool.pick_lane(expect) {
            // A fetch dropped on a lane starts that lane's probe (its
            // `LaneUse`) and, as on the control connection, the control
            // probe.
            let mut in_flight = InFlight::new(&self.pool, expect);
            match self
                .request_chunk_on(&lane.conn, expect, hash, max_len)
                .await
            {
                Ok(value) => {
                    lane.finished();
                    in_flight.done = true;
                    return Ok(value);
                }
                Err(error) => {
                    tracing::debug!(peer = %expect.fmt_short(), %error, "chunk fetch failed on a lane; trying the control connection");
                    lane.failed();
                    self.pool.lane_fell_back();
                    in_flight.done = true;
                    lane_error = Some(error);
                }
            }
        }
        let _stream = self
            .pool
            .control_chunk_streams(expect)
            .acquire_owned()
            .await
            .map_err(|_| anyhow::anyhow!("the chunk stream limit closed"))?;
        // After the permit: a fetch that only queued behind the control
        // cap and timed out says nothing about the connection.
        let mut in_flight = InFlight::new(&self.pool, expect);
        let first = if control.close_reason().is_none() {
            control
        } else {
            self.connection(&peer).await?
        };
        let result = match self.request_chunk_on(&first, expect, hash, max_len).await {
            Ok(value) => Ok(value),
            Err(first_error) => {
                // Only a closed connection leaves the control slot: a
                // stream-scoped failure (a reset, a short body, a bad
                // length) says nothing about the connection, and emptying
                // the slot made `connection_alive` false, which a settle
                // in its late window reads as an outage.
                if first.close_reason().is_some() {
                    self.invalidate_connection(expect, first.stable_id()).await;
                }
                let retry = self.connection(&peer).await?;
                self.request_chunk_on(&retry, expect, hash, max_len)
                    .await
                    .with_context(|| match &lane_error {
                        Some(lane) => format!(
                            "chunk stream failed after redial: {first_error:#} (lane: {lane:#})"
                        ),
                        None => format!("chunk stream failed after redial: {first_error:#}"),
                    })
            }
        };
        in_flight.done = true;
        result
    }

    /// Install the callback run after a dead pooled connection is
    /// evicted (the peer directory marks the peer down and re-dials).
    pub fn set_evict_hook(&self, hook: EvictHook) {
        *self.pool.on_evict.lock().unwrap() = Some(hook);
    }

    /// The peer `id` may have restarted (its registry record changed):
    /// probe the connection pooled for it and evict it if it is dead.
    pub fn suspect_restart(&self, id: iroh::EndpointId) {
        self.pool.suspect(id, Suspicion::Restarted);
    }

    /// The peer `id` re-published a record whose direct addresses are
    /// not the ones it published before (`published` are the new ones,
    /// [`crate::addrs::direct_addrs`]): probe the pooled connection as
    /// [`Self::suspect_restart`] does, unless its selected path goes to
    /// one of `published` — that address is still the peer's, so the
    /// connection is fine whatever else moved. A restart publishes a new
    /// port (iroh binds port 0), so it is never mistaken for that.
    pub fn suspect_moved(
        &self,
        id: iroh::EndpointId,
        published: &std::collections::BTreeSet<std::net::SocketAddr>,
    ) {
        let selected = self.path_summary_now(id).and_then(|s| s.selected_addr);
        if selected.is_some_and(|a| published.contains(&crate::addrs::canonical(a))) {
            return;
        }
        self.pool.suspect(id, Suspicion::Restarted);
    }

    /// Plan 30 §M7: open a log stream to `peer` (the holder) and return
    /// the events read from it. The subscription frame goes out on a new
    /// bidirectional stream of the pooled connection; a reader task then
    /// reads each frame, reads the segment bytes that follow
    /// it and checks their hash, and forwards them in order. The channel
    /// closes when the stream ends or breaks — the caller's cue to fall
    /// back to S3 — and dropping the receiver ends the stream from this
    /// side.
    pub async fn open_log_stream(
        &self,
        peer: EndpointAddr,
        payload: &Payload,
    ) -> Result<tokio::sync::mpsc::Receiver<LogEvent>> {
        self.open_log_stream_carried(peer, payload)
            .await
            .map(|(rx, _)| rx)
    }

    /// [`Self::open_log_stream`], with what [`Self::request_carried`] says
    /// of its connection.
    pub(crate) async fn open_log_stream_carried(
        &self,
        peer: EndpointAddr,
        payload: &Payload,
    ) -> Result<(tokio::sync::mpsc::Receiver<LogEvent>, Option<Instant>)> {
        let expect = peer.id;
        let conn = self.connection(&peer).await?;
        let opened = async {
            let (mut send, recv) = conn.open_bi().await.context("opening a log stream")?;
            ensure_remote(&conn, expect)?;
            write_payload(&mut send, payload).await?;
            send.finish().ok();
            anyhow::Ok(recv)
        }
        .await;
        let mut recv = match opened {
            Ok(recv) => recv,
            Err(e) => {
                self.invalidate_connection(expect, conn.stable_id()).await;
                return Err(e);
            }
        };
        let (tx, rx) = tokio::sync::mpsc::channel(256);
        tokio::spawn(async move {
            loop {
                // Every frame is the connection's peer's (checked against
                // the dialed id before the subscription went out).
                let body = match read_payload(&mut recv).await {
                    Ok(body) => body,
                    Err(_) => return,
                };
                let event = match body {
                    Payload::LogFrame {
                        n,
                        epoch,
                        head,
                        segment,
                        stamp,
                        relayed,
                        ..
                    } => {
                        let segment = match segment {
                            None => None,
                            Some((seq, len, hash)) => {
                                if len > crate::message::MAX_LOG_SEGMENT {
                                    return;
                                }
                                let mut bytes = vec![0u8; len as usize];
                                if recv.read_exact(&mut bytes).await.is_err() {
                                    return;
                                }
                                if *blake3::hash(&bytes).as_bytes() != hash {
                                    tracing::warn!(
                                        seq,
                                        "log stream segment hash mismatch; closing"
                                    );
                                    return;
                                }
                                Some((seq, bytes))
                            }
                        };
                        LogEvent::Frame {
                            n,
                            epoch,
                            head,
                            segment,
                            stamp,
                            relayed,
                        }
                    }
                    Payload::LogEnd { refused, .. } => {
                        let _ = tx.send(LogEvent::End { refused }).await;
                        return;
                    }
                    _ => return,
                };
                if tx.send(event).await.is_err() {
                    return;
                }
            }
        });
        Ok((rx, self.pool.established(&expect, &conn)))
    }

    /// Plan 30 §M4: every open path of the pooled connection to `id`,
    /// without waiting (`None` if none is pooled, or one is being dialed
    /// right now). For `status`, which must not block.
    pub fn path_summary_now(&self, id: iroh::EndpointId) -> Option<crate::paths::PathSummary> {
        let gate = self.pool.gate(&id)?;
        let slot = gate.try_lock().ok()?;
        slot.as_ref().map(crate::paths::PathSummary::of)
    }

    /// Whether a pooled, still-open QUIC connection to `id` exists right
    /// now. A request that timed out at the application level leaves
    /// the connection in the pool as long as the peer's transport still
    /// answers (see [`Pool`]: the timeout only triggers a probe, which
    /// evicts nothing that receives so much as an ACK), so this
    /// distinguishes "slow to answer" from "cannot be reached": a dial
    /// failure never pools anything, a transport error evicts it, a
    /// peer that closed it closed it, and a peer that died or restarted
    /// fails the probe. Plan 30 §M13 uses it to start a P2P outage only
    /// from the latter. It is the control connection's slot and nothing
    /// else: a chunk stream's failure that leaves the connection open, and
    /// anything a chunk lane does, leave it as it was.
    pub async fn connection_alive(&self, id: iroh::EndpointId) -> bool {
        let gate = self.pool.gate(&id);
        let Some(gate) = gate else {
            return false;
        };
        let slot = gate.lock().await;
        slot.as_ref()
            .is_some_and(|conn| conn.close_reason().is_none())
    }

    /// Selected-path kind for a pooled connection, if any.
    pub async fn path_kind(&self, id: iroh::EndpointId) -> PathKind {
        let gate = self.pool.gate(&id);
        let Some(gate) = gate else {
            return PathKind::Unknown;
        };
        let slot = gate.lock().await;
        match slot.as_ref() {
            Some(conn) => transport_observation(conn).1,
            None => PathKind::Unknown,
        }
    }

    async fn request_chunk_on(
        &self,
        conn: &iroh::endpoint::Connection,
        expect: iroh::EndpointId,
        hash: &[u8; 32],
        max_len: u64,
    ) -> Result<std::result::Result<ChunkFetch, ChunkDecline>> {
        use tokio::io::AsyncReadExt;
        let started = std::time::Instant::now();
        let (mut send, mut recv) = conn.open_bi().await.context("opening a chunk stream")?;
        ensure_remote(conn, expect)?;
        write_payload(&mut send, &Payload::ChunkRequest { hash: *hash }).await?;
        send.finish().ok();
        let body = read_payload(&mut recv).await?;
        // The control reply precedes the body, so this is a true
        // first-byte mark: everything after it is transfer time.
        let ttfb = started.elapsed();
        match body {
            Payload::ChunkResponse {
                status: ChunkStatus::Declined(why),
                ..
            } => Ok(Err(why)),
            Payload::ChunkResponse {
                status: ChunkStatus::Found,
                ..
            } => {
                let len = recv.read_u64().await.context("chunk length")?;
                anyhow::ensure!(
                    len > 0 && len <= max_len,
                    "implausible chunk length {len} (at most {max_len})"
                );
                let len = usize::try_from(len).context("chunk length")?;
                let mut data = vec![0u8; len];
                recv.read_exact(&mut data).await?;
                let (rtt, path) = transport_observation(conn);
                Ok(Ok(ChunkFetch {
                    data,
                    ttfb,
                    rtt,
                    path,
                }))
            }
            other => anyhow::bail!("unexpected chunk reply {other:?}"),
        }
    }

    async fn connection(&self, peer: &EndpointAddr) -> Result<iroh::endpoint::Connection> {
        let gate = self
            .pool
            .connections
            .lock()
            .unwrap()
            .entry(peer.id)
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(None)))
            .clone();
        let mut slot = gate.lock().await;
        if let Some(conn) = slot.as_ref() {
            // Not `weak_handle().upgrade()`: the pool's own strong handle
            // makes that always succeed, so a connection closed by the
            // peer or the idle timeout used to be handed out again.
            if conn.close_reason().is_none() {
                return Ok(conn.clone());
            }
            *slot = None;
        }
        #[cfg(test)]
        self.test_dial.pause_after_slot().await;
        // The dial runs on a task of its own, bounded by `dial_timeout`,
        // and the callers wait for it: a caller's own timeout (the lease
        // path's 500 ms) drops its wait, not the handshake. Before, the
        // dial lived in the caller's future, so on a loaded host every
        // request cancelled its dial before the handshake finished and the
        // next one started over — a path never came back. One dial per
        // peer at a time; a caller that arrives meanwhile joins it.
        //
        // The slot stays locked while the map is looked at: the dial
        // installs its connection and leaves the map under the same lock,
        // so a caller either sees the connection or sees the dial, never
        // neither (which started a second dial that replaced the first's
        // connection and orphaned it).
        let mut rx = {
            let mut dialing = self.pool.dialing.lock().unwrap();
            match dialing.get(&peer.id) {
                Some(rx) => rx.clone(),
                None => {
                    anyhow::ensure!(!self.pool.is_closed(), "the node said goodbye");
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    dialing.insert(peer.id, rx.clone());
                    let epoch = self.pool.epoch_of(&peer.id);
                    self.spawn_dial(peer.clone(), gate.clone(), tx, epoch);
                    rx
                }
            }
        };
        drop(slot);
        let outcome = rx
            .wait_for(|outcome| outcome.is_some())
            .await
            .map_err(|_| anyhow::anyhow!("the dial task ended without an answer"))?
            .clone()
            .expect("waited for an outcome");
        outcome.map_err(|why| anyhow::anyhow!(why))
    }

    fn spawn_dial(
        &self,
        peer: EndpointAddr,
        gate: ConnectionSlot,
        tx: tokio::sync::watch::Sender<Option<DialOutcome>>,
        epoch: (u64, u64),
    ) {
        let endpoint = self.endpoint.clone();
        let pool = self.pool.clone();
        let watch = self.dial_watch.clone();
        let limit = self.dial_timeout;
        #[cfg(test)]
        let test_dial = self.test_dial.clone();
        #[cfg(test)]
        let stuck_after = test_dial
            .stuck_after
            .lock()
            .unwrap()
            .unwrap_or(DIAL_STUCK_AFTER);
        #[cfg(not(test))]
        let stuck_after = DIAL_STUCK_AFTER;
        let mut seen = pool.stuck_seen(peer.id);
        let open = pool.live_connections(peer.id).into_iter();
        let open: HashSet<u64> = open.map(|(seq, _)| seq).collect();
        #[cfg(test)]
        let stuck_gate = test_dial.stuck_gate.lock().unwrap().clone();
        tokio::spawn(async move {
            // Out of the map however this task ends, a panic included.
            let mut entry = DialEntry {
                pool: pool.clone(),
                id: peer.id,
                armed: true,
            };
            let _stuck = StuckTimer(tokio::spawn({
                let (pool, id) = (pool.clone(), peer.id);
                #[cfg(test)]
                let test_dial = test_dial.clone();
                async move {
                    // Look every interval for as long as the dial runs: a
                    // connection that comes up during it is judged at a
                    // later look, not exempt for the whole dial.
                    loop {
                        #[cfg(test)]
                        match &stuck_gate {
                            Some(gate) => gate.acquire().await.unwrap().forget(),
                            None => tokio::time::sleep(stuck_after).await,
                        }
                        #[cfg(not(test))]
                        tokio::time::sleep(stuck_after).await;
                        pool.unstick(id, &mut seen, |conn| {
                            #[cfg(test)]
                            if let Some(only) = *test_dial.selected_only.lock().unwrap() {
                                return Some(conn.stable_id()) == only;
                            }
                            has_selected_path(conn)
                        });
                        #[cfg(test)]
                        test_dial
                            .stuck_looks
                            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    }
                }
            }));
            let dial = async {
                #[cfg(test)]
                test_dial.before().await?;
                endpoint
                    .connect(peer.clone(), ALPN)
                    .await
                    .map_err(anyhow::Error::from)
            };
            let outcome = match tokio::time::timeout(limit, dial).await {
                Err(_) => {
                    watch.timed_out(Instant::now(), limit);
                    let cut = pool.cut_stuck(peer.id, &open, |conn| {
                        #[cfg(test)]
                        if let Some(only) = *test_dial.selected_only.lock().unwrap() {
                            return Some(conn.stable_id()) == only;
                        }
                        has_selected_path(conn)
                    });
                    if cut {
                        // iroh drops the selection once it has seen them close:
                        // before the caller dials again.
                        tokio::time::sleep(PROBE_TICK).await;
                    }
                    Err(format!("dialing peer timed out after {limit:?}"))
                }
                Ok(Ok(conn)) => {
                    watch.answered();
                    pool.cut.lock().unwrap().remove(&peer.id);
                    #[cfg(test)]
                    test_dial.dialed.lock().unwrap().push(conn.clone());
                    let mut slot = gate.lock().await;
                    let outcome = if conn.alpn() != ALPN {
                        // A slot of the control ALPN holds only its own.
                        close_unless_closed(&conn, b"not a control connection");
                        Err("the dial did not negotiate the control protocol".to_string())
                    } else if pool.is_closed() || pool.epoch_of(&peer.id) != epoch {
                        // A reset overtook the handshake (it may have run
                        // over an address the reset tore down): the
                        // callers get an error and dial again.
                        close_unless_closed(&conn, b"dial overtaken by a reset");
                        Err("the dial was overtaken by a reset".to_string())
                    } else if let Some(pooled) = slot
                        .as_ref()
                        .filter(|pooled| pooled.close_reason().is_none())
                    {
                        close_unless_closed(&conn, b"duplicate connection");
                        Ok(pooled.clone())
                    } else {
                        *slot = Some(conn.clone());
                        Ok(conn)
                    };
                    // Under the slot lock, see `connection`.
                    entry.remove();
                    outcome
                }
                Ok(Err(e)) => {
                    watch.answered();
                    if refused_alpn(e.as_ref()) && version_log_due(&peer.id) {
                        tokio::spawn(probe_peer_version(endpoint.clone(), peer.clone(), limit));
                    }
                    Err(format!("{:#}", e.context("dialing peer")))
                }
            };
            // Out of the map before the answer goes out, so a caller that
            // sees a failure and dials again starts a new attempt.
            entry.remove();
            let _ = tx.send(Some(outcome));
        });
    }

    async fn invalidate_connection(&self, peer: iroh::EndpointId, stable_id: usize) {
        let gate = self.pool.gate(&peer);
        if let Some(gate) = gate {
            let mut slot = gate.lock().await;
            if slot
                .as_ref()
                .is_some_and(|conn| conn.stable_id() == stable_id)
            {
                *slot = None;
            }
        }
    }

    /// How many probes of a pooled connection were started.
    #[cfg(test)]
    pub(crate) fn probes_started(&self) -> usize {
        self.pool.probes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// How many remote endpoint ids have a tracked connection.
    #[cfg(test)]
    pub(crate) fn tracked_peers(&self) -> usize {
        self.pool.tracked.lock().unwrap().len()
    }

    /// How many tracked connections are open.
    #[cfg(test)]
    pub(crate) fn tracked_open(&self) -> usize {
        self.pool
            .tracked
            .lock()
            .unwrap()
            .values()
            .flatten()
            .filter(|weak| weak.upgrade().is_some_and(|c| c.close_reason().is_none()))
            .count()
    }

    /// The stable ids of the peer's open lanes, by index.
    #[cfg(test)]
    pub(crate) fn lane_ids(&self, peer: iroh::EndpointId) -> Vec<Option<usize>> {
        self.pool.lane_ids(peer)
    }

    /// How many lane dials got as far as the network.
    #[cfg(test)]
    pub(crate) fn lane_dial_attempts(&self) -> usize {
        self.pool
            .lanes
            .dial_attempts
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// How many lane probes were started.
    #[cfg(test)]
    pub(crate) fn lane_probes_started(&self) -> usize {
        self.pool
            .lanes
            .probe_starts
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Lane dials wait (before the network) for [`Self::release_lane_dials`].
    #[cfg(test)]
    pub(crate) fn hold_lane_dials(&self) {
        self.test_dial
            .lane_hold
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn release_lane_dials(&self, n: usize) {
        self.test_dial.lane_release.add_permits(n);
    }

    /// Close lane `idx` of `peer` the way the peer would (without
    /// unpooling it).
    #[cfg(test)]
    pub(crate) fn close_lane_for_test(&self, peer: iroh::EndpointId, idx: usize) -> bool {
        let conn = {
            let lanes = self.pool.lanes.peers.lock().unwrap();
            lanes
                .get(&peer)
                .and_then(|p| p.slots.get(idx))
                .and_then(Option::as_ref)
                .map(|l| l.conn.clone())
        };
        conn.inspect(|c| c.close(iroh::endpoint::VarInt::from_u32(7), b"test lane close"))
            .is_some()
    }

    /// How many other open connections to `peer` the probe of its control
    /// connection looks at (lanes are among them).
    #[cfg(test)]
    pub(crate) async fn probe_others(&self, peer: iroh::EndpointId) -> usize {
        let gate = self.pool.gate(&peer).expect("a pooled slot");
        let stable = gate.lock().await.as_ref().map(|c| c.stable_id());
        stable.map_or(0, |s| self.pool.other_connections(peer, s).len())
    }

    /// How many of `peer`'s chunk lanes are open.
    pub fn open_lanes(&self, peer: iroh::EndpointId) -> usize {
        self.pool
            .lanes
            .peers
            .lock()
            .unwrap()
            .get(&peer)
            .map_or(0, |p| {
                p.slots
                    .iter()
                    .flatten()
                    .filter(|l| l.conn.close_reason().is_none())
                    .count()
            })
    }

    /// What the chunk lanes have done, one counter per cause.
    pub fn lane_stats(&self) -> LaneStats {
        self.pool.lane_stats()
    }

    /// The lane dial and probe single-flight keys held now.
    #[cfg(test)]
    pub(crate) fn lane_flight_keys(&self) -> (usize, usize) {
        (
            self.pool.lanes.dialing.lock().unwrap().len(),
            self.pool.lanes.probing.lock().unwrap().len(),
        )
    }

    /// Abort the lane tasks as a quiesce does, closing nothing else.
    #[cfg(test)]
    pub(crate) fn quiesce_lanes_for_test(&self) {
        self.pool.drop_all_lanes("test quiesce");
    }

    /// Start a probe of lane `idx` of `peer` as a cancelled fetch does.
    #[cfg(test)]
    pub(crate) fn spawn_lane_probe_for_test(&self, peer: iroh::EndpointId, idx: usize) {
        self.pool.spawn_lane_probe(peer, idx);
    }

    /// Start a dial of lane `idx` of `peer`.
    #[cfg(test)]
    pub(crate) fn spawn_lane_dial_for_test(&self, peer: &EndpointAddr, idx: usize) {
        self.spawn_lane_dial(peer.clone(), idx);
    }

    /// The open lane connections to `peer`.
    #[cfg(test)]
    pub(crate) fn lane_connections(
        &self,
        peer: iroh::EndpointId,
    ) -> Vec<iroh::endpoint::Connection> {
        self.pool
            .lanes
            .peers
            .lock()
            .unwrap()
            .get(&peer)
            .map(|p| p.slots.iter().flatten().map(|l| l.conn.clone()).collect())
            .unwrap_or_default()
    }

    /// Fetches in flight on all of `peer`'s lanes.
    #[cfg(test)]
    pub(crate) fn lane_in_flight(&self, peer: iroh::EndpointId) -> u32 {
        self.pool
            .lanes
            .peers
            .lock()
            .unwrap()
            .get(&peer)
            .map(|p| {
                p.slots
                    .iter()
                    .flatten()
                    .map(|l| {
                        l.counters
                            .in_flight
                            .load(std::sync::atomic::Ordering::SeqCst)
                    })
                    .sum()
            })
            .unwrap_or(0)
    }

    /// Close the lanes with no fetch in flight that were idle `idle` or
    /// longer, once (the pool's own reaper keeps the stored bound).
    #[cfg(test)]
    pub(crate) fn reap_idle_lanes_now(&self, idle: Duration) -> usize {
        self.pool
            .reap_lanes_idle_for(u64::try_from(idle.as_millis()).unwrap_or(u64::MAX))
    }

    /// Ask for the lanes `want` concurrent chunk requests call for, with
    /// those requests counted until the returned guard drops.
    #[cfg(test)]
    pub(crate) fn want_lanes_for_test(
        &self,
        peer: &EndpointAddr,
        want: usize,
    ) -> Vec<Box<dyn std::any::Any + Send>> {
        let counts: Vec<Box<dyn std::any::Any + Send>> = (0..want)
            .map(|_| Box::new(self.pool.lane_request(peer.id)) as Box<dyn std::any::Any + Send>)
            .collect();
        self.ensure_lanes(peer);
        counts
    }

    /// Offer `conn` as lane `idx` of `peer`, as a lane dial that began now
    /// would; the verdict.
    #[cfg(test)]
    pub(crate) fn install_lane_for_test(
        &self,
        peer: iroh::EndpointId,
        idx: usize,
        conn: &iroh::endpoint::Connection,
    ) -> std::result::Result<(), &'static str> {
        self.pool
            .install_lane(peer, idx, conn, self.pool.epoch_of(&peer))
    }

    /// [`Pool::evict`] of the pooled connection, for tests.
    #[cfg(test)]
    pub(crate) async fn evict_for_test(&self, peer: iroh::EndpointId) {
        let gate = self.pool.gate(&peer).expect("a pooled slot");
        let stable = gate.lock().await.as_ref().map(|c| c.stable_id());
        if let Some(stable) = stable {
            self.pool.evict(peer, stable, "test evict").await;
        }
    }

    /// [`Pool::close_all`], for tests.
    #[cfg(test)]
    pub(crate) async fn close_all_for_test(&self) -> usize {
        self.pool.close_all("test close all").await
    }

    /// The pooled control connection's ALPN.
    #[cfg(test)]
    pub(crate) async fn pooled_alpn(&self, peer: iroh::EndpointId) -> Option<Vec<u8>> {
        let gate = self.pool.gate(&peer)?;
        let alpn = gate.lock().await.as_ref().map(|c| c.alpn().to_vec());
        alpn
    }

    /// [`Pool::reset_using`] affecting only chunk lanes, for tests: the
    /// lost local address that only a lane used.
    #[cfg(test)]
    pub(crate) async fn reset_lanes_only_for_test(&self) -> (usize, usize) {
        self.pool
            .affect_only_lanes
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let r = self.pool.reset_using(&HashSet::new(), "test reset").await;
        self.pool
            .affect_only_lanes
            .store(false, std::sync::atomic::Ordering::SeqCst);
        r
    }

    /// Delay every dial by `delay` and fail the first `fail` of them.
    #[cfg(test)]
    pub(crate) fn inject_dial(&self, delay: Duration, fail: usize) {
        *self.test_dial.delay.lock().unwrap() = delay;
        self.test_dial
            .fail
            .store(fail, std::sync::atomic::Ordering::SeqCst);
    }

    /// Fail the next `fail` gossip rejoins.
    #[cfg(test)]
    pub(crate) fn inject_rejoin_failures(&self, fail: usize) {
        self.test_dial
            .rejoin_fail
            .store(fail, std::sync::atomic::Ordering::SeqCst);
    }

    /// How many gossip rejoins were attempted.
    #[cfg(test)]
    pub(crate) fn rejoins(&self) -> usize {
        self.test_dial
            .rejoins
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Hold every dial before it touches the network until
    /// [`Self::release_dials`] gives it a permit.
    #[cfg(test)]
    pub(crate) fn hold_dials(&self) {
        self.test_dial
            .hold
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn release_dials(&self, n: usize) {
        self.test_dial.release.add_permits(n);
    }

    /// How many dials began.
    #[cfg(test)]
    pub(crate) fn dials_started(&self) -> usize {
        self.test_dial
            .started
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The next dial panics.
    #[cfg(test)]
    pub(crate) fn inject_dial_panic(&self) {
        self.test_dial
            .panic_next
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Every connection a dial completed so far.
    #[cfg(test)]
    pub(crate) fn dialed_connections(&self) -> Vec<iroh::endpoint::Connection> {
        self.test_dial.dialed.lock().unwrap().clone()
    }

    /// Make the next caller that finds no pooled connection wait after
    /// looking at the slot; `paused_callers` says when it does.
    #[cfg(test)]
    pub(crate) fn arm_pause(&self) {
        self.test_dial
            .pause
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    #[cfg(test)]
    pub(crate) fn paused_callers(&self) -> usize {
        self.test_dial
            .paused
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn resume_paused(&self) {
        self.test_dial.pause_gate.add_permits(1);
    }

    /// Peers with a dial in flight.
    #[cfg(test)]
    pub(crate) fn dialing_entries(&self) -> usize {
        self.pool.dialing.lock().unwrap().len()
    }

    /// [`Pool::reset_using`] for tests.
    #[cfg(test)]
    pub(crate) async fn reset_using_for_test(&self) -> (usize, usize) {
        self.pool.reset_using(&HashSet::new(), "test reset").await
    }

    /// Make the stuck timer of dials look only when [`Self::stuck_look`]
    /// says so, with `selected_only` as in [`Self::stick_dials_after`].
    /// For tests that must not race the clock.
    #[cfg(test)]
    pub(crate) fn stick_dials_by_hand(&self, selected_only: Option<usize>) {
        *self.test_dial.stuck_gate.lock().unwrap() = Some(Arc::new(tokio::sync::Semaphore::new(0)));
        *self.test_dial.selected_only.lock().unwrap() = Some(selected_only);
    }

    /// Let the stuck timer of a dial look once (see
    /// [`Self::stick_dials_by_hand`]).
    #[cfg(test)]
    pub(crate) fn stuck_look(&self) {
        if let Some(gate) = &*self.test_dial.stuck_gate.lock().unwrap() {
            gate.add_permits(1);
        }
    }

    /// How many looks the stuck timers have finished.
    #[cfg(test)]
    pub(crate) fn stuck_looks(&self) -> usize {
        self.test_dial
            .stuck_looks
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Make a dial that runs for `after` check for the stall, with
    /// `selected_only` (a stable id; `None`: none) standing for the
    /// connection that holds iroh's selected path. For tests.
    #[cfg(test)]
    pub(crate) fn stick_dials_after(&self, after: Duration, selected_only: Option<usize>) {
        *self.test_dial.stuck_after.lock().unwrap() = Some(after);
        *self.test_dial.selected_only.lock().unwrap() = Some(selected_only);
    }

    /// [`Pool::unstick`] with iroh's real selected-path check, for tests.
    #[cfg(test)]
    pub(crate) fn unstick_for_test(&self, id: iroh::EndpointId) -> usize {
        let mut seen = self.pool.stuck_seen(id);
        self.pool.unstick(id, &mut seen, has_selected_path)
    }

    /// A chunk lane of its own, not in the pool's lanes.
    #[cfg(test)]
    pub(crate) async fn connect_lane_for_test(
        &self,
        addr: EndpointAddr,
    ) -> Result<iroh::endpoint::Connection> {
        Ok(self.endpoint.connect(addr, BULK_ALPN).await?)
    }

    /// How often a stuck dial closed a peer's live connections.
    pub(crate) fn live_cuts(&self) -> usize {
        self.pool
            .live_cuts
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// A connection to `addr` dialed outside the pool (the handshake hook
    /// still tracks it), for tests.
    #[cfg(test)]
    pub(crate) async fn connect_for_test(
        &self,
        addr: EndpointAddr,
    ) -> Result<iroh::endpoint::Connection> {
        Ok(self.endpoint.connect(addr, ALPN).await?)
    }

    /// Whether the pool holds a connection for `peer`, open or not.
    #[cfg(test)]
    pub(crate) async fn pooled_any(&self, peer: iroh::EndpointId) -> bool {
        match self.pool.gate(&peer) {
            Some(gate) => gate.lock().await.is_some(),
            None => false,
        }
    }

    /// Whether the node said goodbye to a successor.
    pub(crate) fn is_closed(&self) -> bool {
        self.pool.is_closed()
    }

    /// Whether the gossip topic was joined.
    pub async fn gossip_joined(&self) -> bool {
        self.sender.lock().await.is_some()
    }

    /// Run the evict hook for `id`, as a lost address or a dead
    /// connection does.
    #[cfg(test)]
    pub(crate) fn fire_evict_hook(&self, id: iroh::EndpointId) {
        let hook = self.pool.on_evict.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook(id);
        }
    }

    /// The pooled connection's id, to tell whether it was replaced. For
    /// tests (`tests/addr_churn.rs` is an integration test, hence `pub`).
    #[doc(hidden)]
    pub async fn pooled_connection_id(&self, peer: iroh::EndpointId) -> Option<usize> {
        let gate = self.pool.gate(&peer)?;
        let id = gate.lock().await.as_ref().map(|conn| conn.stable_id());
        id
    }

    /// A watch on the connection pooled to `peer` right now: resolves,
    /// when that very connection closes, to why (the peer's close reason,
    /// or the transport's error). Unlike [`Self::connection_alive`] it
    /// does not go through the pool's gate, which a request re-dialing a
    /// peer that just said goodbye holds until its own timeout; and it
    /// tells a close frame from an idle timeout. For tests.
    #[doc(hidden)]
    pub async fn watch_pooled_connection(
        &self,
        peer: iroh::EndpointId,
    ) -> Option<impl std::future::Future<Output = String> + Send + 'static> {
        let gate = self.pool.gate(&peer)?;
        let conn = gate.lock().await.clone()?;
        Some(async move { conn.closed().await.to_string() })
    }

    /// The pooled control connection to `peer`, dialed if need be.
    #[cfg(test)]
    pub(crate) async fn test_connection(
        &self,
        peer: &EndpointAddr,
    ) -> Result<iroh::endpoint::Connection> {
        self.connection(peer).await
    }

    #[cfg(test)]
    pub(crate) async fn close_pooled_connection(&self, peer: iroh::EndpointId) {
        let gate = self.pool.gate(&peer);
        if let Some(gate) = gate {
            if let Some(conn) = gate.lock().await.as_ref() {
                conn.close(iroh::endpoint::VarInt::from_u32(0), b"test close");
            }
        }
    }

    /// Whether chunk lanes are accepted here ([`crate::message::BULK_ALPN`]).
    pub(crate) fn speaks_lanes(&self) -> bool {
        self.speaks_lanes
    }

    pub fn endpoint(&self) -> &Endpoint {
        &self.endpoint
    }

    /// The gossip actor, so the router can dispatch its ALPN.
    pub fn gossip(&self) -> &Gossip {
        &self.gossip
    }

    pub fn secret_key(&self) -> &SecretKey {
        &self.key
    }
}

fn transport_observation(
    conn: &iroh::endpoint::Connection,
) -> (Option<std::time::Duration>, PathKind) {
    let paths = conn.paths();
    let selected = paths.iter().find(|path| path.is_selected());
    match selected {
        Some(path) if path.is_relay() => (Some(path.rtt()), PathKind::Relay),
        Some(path) if path.is_ip() => (Some(path.rtt()), PathKind::Direct),
        Some(path) => (Some(path.rtt()), PathKind::Unknown),
        None => (None, PathKind::Unknown),
    }
}

/// The connection's key, proved by the TLS handshake, is the id that was
/// dialed. Direct-stream frames carry no signature, so this is what binds a
/// reply to the peer it was asked of; it costs nothing and keeps the
/// binding explicit should the pool ever stop keying by `remote_id`.
fn ensure_remote(conn: &iroh::endpoint::Connection, expect: iroh::EndpointId) -> Result<()> {
    anyhow::ensure!(
        conn.remote_id() == expect,
        "connection is to an unexpected key"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// (test 11) The probe's verdict on a silent control connection: a
    /// chunk lane (any other connection) that is open, on the same address
    /// and receiving proves the peer alive, so only the silent connection
    /// is replaced; silent lanes, closed ones and ones on another address
    /// prove nothing, so the peer is evicted whole.
    #[test]
    fn a_receiving_lane_keeps_the_peer_a_silent_lane_does_not() {
        let here: iroh::TransportAddr = iroh::TransportAddr::Ip("127.0.0.1:4000".parse().unwrap());
        let there: iroh::TransportAddr = iroh::TransportAddr::Ip("127.0.0.1:4001".parse().unwrap());
        let lane = |open, heard, at: &iroh::TransportAddr| OtherConn {
            open,
            heard,
            selected: Some(at.clone()),
        };
        let addrs = [here.clone()];
        assert!(
            live_elsewhere(&[lane(true, true, &here)], &addrs),
            "a receiving lane"
        );
        assert!(
            live_elsewhere(&[lane(true, false, &here), lane(true, true, &here)], &addrs),
            "one of two lanes receiving"
        );
        assert!(
            !live_elsewhere(
                &[lane(true, false, &here), lane(true, false, &here)],
                &addrs
            ),
            "silent lanes"
        );
        assert!(
            !live_elsewhere(&[lane(false, true, &here)], &addrs),
            "a closed lane"
        );
        assert!(
            !live_elsewhere(&[lane(true, true, &there)], &addrs),
            "another incarnation's address"
        );
        assert!(!live_elsewhere(&[], &addrs), "no other connection");
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn answers(rtt: Duration) -> AnswerWait {
        AnswerWait::new(Frames { asked: 7, heard: 7 }, PROBE_WINDOW, rtt)
    }

    /// The time of the look at which `wait` decides, and what, if the peer
    /// is asked `asked` after the first look and heard `heard` after it.
    fn decided(mut wait: AnswerWait, asked: u64, heard: u64) -> Option<(u64, bool)> {
        (1..4_000).find_map(|look| {
            let at = look * PROBE_TICK.as_millis() as u64;
            let now = Frames {
                asked: 7 + u64::from(at >= asked),
                heard: 7 + u64::from(at >= heard),
            };
            wait.look(now, PROBE_TICK).map(|alive| (at, alive))
        })
    }

    /// Datagrams that are not of the connection (a reset this end does not
    /// recognise) do not keep it: only decrypted frames do.
    #[test]
    fn only_a_decrypted_frame_is_a_sign_of_life() {
        let mut stats = iroh::endpoint::ConnectionStats::default();
        let before = Frames::counted(&stats);
        stats.udp_rx.datagrams += 144;
        stats.udp_rx.bytes += 144 * 35;
        assert!(!Frames::counted(&stats).heard_since(&before));
        stats.frame_rx.path_acks += 1;
        assert!(Frames::counted(&stats).heard_since(&before));
        let (at, alive) = decided(answers(ms(1)), 0, u64::MAX).unwrap();
        assert!(!alive && ms(at) == PROBE_WINDOW, "dead after {at} ms");
    }

    /// Nothing sent that needs an answer: silence says nothing.
    #[test]
    fn an_idle_connection_is_not_dead() {
        assert_eq!(decided(answers(ms(1)), u64::MAX, u64::MAX), None);
        // Asked late (blocked before): the whole window from then on.
        let (at, alive) = decided(answers(ms(1)), 20_000, u64::MAX).unwrap();
        assert!(!alive && ms(at) >= ms(20_000 - 25) + PROBE_WINDOW, "{at}");
    }

    /// A lost packet is repeated after some round trips.
    #[test]
    fn a_slow_connection_has_the_time_for_a_lost_packet() {
        let rtt = ms(1_000);
        assert_eq!(decided(answers(rtt), 0, 6_000), Some((6_000, true)));
        let (at, alive) = decided(answers(rtt), 0, u64::MAX).unwrap();
        assert!(!alive && ms(at) == rtt * PROBE_ROUND_TRIPS, "{at}");
        let (at, alive) = decided(answers(ms(5_000)), 0, u64::MAX).unwrap();
        assert!(!alive && ms(at) == PROBE_WINDOW_MAX, "{at}");
    }

    /// This process did not run for a while: the answer is read next.
    #[test]
    fn a_pause_of_this_process_is_no_silence_of_the_peer() {
        let mut wait = answers(ms(1));
        let asked = Frames { asked: 8, heard: 7 };
        assert_eq!(wait.look(asked, PROBE_TICK), None);
        assert_eq!(wait.look(asked, ms(60_000)), None);
        let heard = Frames { asked: 8, heard: 8 };
        assert_eq!(wait.look(heard, PROBE_TICK), Some(true));
    }

    /// iroh's limit on a peer's addresses is not public: both numbers are read
    /// from the configuration as it is printed.
    #[test]
    fn a_connection_has_a_path_id_for_every_address_of_a_peer() {
        let config = format!("{:?}", transport_config(Duration::from_secs(15)));
        let number = |field: &str| -> u32 {
            let (_, rest) = config.split_once(&format!("{field}: Some(")).expect(field);
            let (number, _) = rest.split_once(')').expect(field);
            number.parse().expect(field)
        };
        let ids = number("max_concurrent_multipath_paths");
        let addresses = number("max_remote_nat_traversal_addresses");
        assert_eq!(ids, MAX_PATHS);
        assert!(
            ids > addresses,
            "{ids} path ids for {addresses} addresses and the relay"
        );
    }

    /// A connection counts as left without a path only if none opens within
    /// the grace, counted from when the last one ended.
    #[tokio::test(start_paused = true)]
    async fn a_connection_is_pathless_after_the_grace_and_not_while_it_switches() {
        use futures_lite::StreamExt;
        let ms = Duration::from_millis;
        // The open paths after each wait; the stream then stays silent.
        let told = |rtt: Duration, steps: Vec<(Duration, usize)>| {
            futures_lite::stream::unfold(steps.into_iter(), move |mut steps| async move {
                let (wait, open) = steps.next()?;
                tokio::time::sleep(wait).await;
                Some(((open, (open == 0).then_some(rtt)), steps))
            })
        };
        let near = ms(1);
        let silent = futures_lite::stream::pending::<(usize, Option<Duration>)>;

        let t0 = tokio::time::Instant::now();
        // A second report of "none" does not start the grace anew.
        let gone = told(near, vec![(ms(0), 2), (ms(10), 0), (ms(400), 0)]).chain(silent());
        assert!(left_without_path(gone).await);
        assert_eq!(t0.elapsed(), ms(10) + PATHLESS_GRACE);

        // A new path in time, then the connection closes.
        let switched = told(near, vec![(ms(0), 0), (ms(400), 1), (ms(5000), 1)]);
        assert!(!left_without_path(switched).await);
        // Every path ends with the connection itself.
        assert!(!left_without_path(told(near, vec![(ms(0), 1), (ms(0), 0)])).await);
        // A later loss gets a grace of its own.
        let t0 = tokio::time::Instant::now();
        let again = told(near, vec![(ms(0), 0), (ms(400), 1), (ms(200), 0)]).chain(silent());
        assert!(left_without_path(again).await);
        assert_eq!(t0.elapsed(), ms(600) + PATHLESS_GRACE);

        // A far peer needs longer for its two round trips.
        let far = told(ms(400), vec![(ms(0), 1), (ms(10), 0), (ms(800), 1)]);
        assert!(!left_without_path(far).await);
        for (rtt, grace) in [(400, ms(1200)), (5000, PATHLESS_GRACE_MAX)] {
            let t0 = tokio::time::Instant::now();
            assert!(left_without_path(told(ms(rtt), vec![(ms(0), 0)]).chain(silent())).await);
            assert_eq!(t0.elapsed(), grace);
        }
    }

    /// Review (p2p-restart-auth): a minute of timed-out dials was silent.
    /// The watch trips only after every dial of a run, longer than
    /// 2 × the limit, timed out, warns once per window, and clears when
    /// one dial gets an answer.
    #[test]
    fn dial_watch_trips_on_a_run_of_timeouts_and_clears_on_an_answer() {
        let w = DialWatch::default();
        let limit = Duration::from_secs(5);
        let t0 = Instant::now();
        assert!(!w.timed_out(t0, limit));
        assert!(!w.timed_out(t0 + limit, limit));
        assert!(
            !w.timed_out(t0 + 2 * limit, limit),
            "exactly 2x is not over"
        );
        assert!(!w.is_stalled());
        assert!(
            w.timed_out(t0 + 3 * limit, limit),
            "the first over 2x warns"
        );
        assert!(w.is_stalled());
        assert!(
            !w.timed_out(t0 + 4 * limit, limit),
            "rate-limited: one warning per window"
        );
        assert!(w.is_stalled());
        assert!(w.timed_out(t0 + 3 * limit + DialWatch::WARN_EVERY, limit));
        w.answered();
        assert!(!w.is_stalled(), "one answered dial clears it");
        // A new run starts from scratch.
        let t1 = t0 + Duration::from_secs(600);
        assert!(!w.timed_out(t1, limit));
        assert!(!w.is_stalled());
    }

    #[test]
    fn topic_prefers_the_secret_over_the_uuid() {
        let secret = [7u8; 32];
        let from_secret = topic_for(Some(&secret), "uuid-a");
        assert_eq!(
            from_secret,
            topic_for(Some(&secret), "uuid-b"),
            "the secret alone determines the topic"
        );
        let a = topic_for(None, "uuid-a");
        let b = topic_for(None, "uuid-b");
        assert_ne!(a, b, "legacy filesystems get distinct topics per uuid");
        assert_ne!(from_secret, a);
        // Deterministic, so every node of one filesystem agrees.
        assert_eq!(a, topic_for(None, "uuid-a"));
    }

    /// Review should-fix 2 (chunk close-stall-metered): a node of the
    /// previous P2P version (an endpoint speaking only `constellation/2`)
    /// refuses this node's dial; the failure is recognized as a version
    /// refusal (not a generic dial error), and the probe learns the peer's
    /// version, so the log names both. The other way round, an old node's
    /// dial is accepted at the handshake only to be closed with a reason
    /// naming this node's version.
    #[tokio::test]
    async fn a_peer_of_another_version_is_named() {
        let topic = topic_for(Some(&[2u8; 32]), "fs");
        let new = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        let old = Endpoint::builder(presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .secret_key(SecretKey::generate())
            .alpns(vec![OLDER_ALPNS[0].to_vec()])
            .bind()
            .await
            .unwrap();
        // The old node's accept loop (a handshake runs only once an
        // incoming connection is accepted).
        let ep = old.clone();
        let serve = tokio::spawn(async move {
            while let Some(incoming) = ep.accept().await {
                tokio::spawn(async move {
                    if let Ok(conn) = incoming.await {
                        conn.closed().await;
                    }
                });
            }
        });
        let deadline = tokio::time::Instant::now() + ADDR_SCAN_WAIT;
        while old.addr().addrs.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // This build is /5; /4 is the previous version, refused by name.
        assert_eq!(ALPN, b"constellation/5");
        assert_eq!(OLDER_ALPNS[0], b"constellation/4");
        let limit = Duration::from_secs(10);
        let err = tokio::time::timeout(limit, new.endpoint().connect(old.addr(), ALPN))
            .await
            .expect("the dial completes")
            .expect_err("the old node refuses constellation/5");
        assert!(refused_alpn(&err), "{err:#} / {err:?}");
        assert_eq!(
            peer_version(new.endpoint(), &old.addr(), limit).await,
            Some(OLDER_ALPNS[0])
        );
        assert!(version_log_due(&old.id()));
        assert!(!version_log_due(&old.id()), "rate-limited per peer");
        // A dial that fails for another reason is not a version refusal.
        let gone = Endpoint::builder(presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .secret_key(SecretKey::generate())
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await
            .unwrap();
        let addr = gone.addr();
        gone.close().await;
        if let Ok(Err(err)) =
            tokio::time::timeout(Duration::from_secs(3), new.endpoint().connect(addr, ALPN)).await
        {
            assert!(!refused_alpn(&err), "{err:#}");
        }
        serve.abort();
    }

    /// End-to-end over real QUIC on loopback: a direct request reaches the
    /// peer, the peer's handler runs, and the unsigned reply is accepted as
    /// coming from the connection's peer. This is the piece the unit tests for
    /// `message`/`handoff` deliberately stub out.
    #[tokio::test]
    async fn direct_request_round_trip_over_quic() {
        let topic = topic_for(Some(&[1u8; 32]), "fs");
        let server = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        let client = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        // Each side allows the other, as the registry would.
        server.set_allowed([client.pubkey_hex()]);
        client.set_allowed([server.pubkey_hex()]);

        let ep = server.endpoint().clone();
        let accept = tokio::spawn(async move {
            let incoming = ep.accept().await.expect("no inbound connection");
            let conn = incoming.await.unwrap();
            let (mut send, mut recv) = conn.accept_bi().await.unwrap();
            let payload = read_payload(&mut recv).await.unwrap();
            let reply = match payload {
                Payload::LeaseRequest { part, .. } => Payload::LeaseHandoff {
                    part,
                    epoch: 11,
                    released: true,
                    etag: None,
                    head_seq: None,
                },
                other => panic!("unexpected {other:?}"),
            };
            write_payload(&mut send, &reply).await.unwrap();
            send.finish().ok();
            // Keep the connection alive until the client has read.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });

        let server_addr = server.addr();
        let reply = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            client.request(
                server_addr,
                &Payload::LeaseRequest {
                    part: "p0".into(),
                    requester: 2,
                    epoch_applied: None,
                },
            ),
        )
        .await
        .expect("request timed out")
        .expect("request failed");
        assert_eq!(
            crate::interpret_reply("p0", &reply),
            crate::RequestOutcome::ClaimNow
        );
        accept.abort();
    }

    /// Spec A fail-before: one direct `request` is exactly one unsigned
    /// frame on the wire, the 4-byte length plus the postcard payload. On
    /// the signed framing the frame was larger by the envelope (author
    /// key, signature, body prefix). The server reads the raw stream.
    #[tokio::test]
    async fn a_direct_request_is_one_unsigned_frame_of_the_stream_wire_len() {
        let topic = topic_for(Some(&[3u8; 32]), "fs");
        let server = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        let client = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        server.set_allowed([client.pubkey_hex()]);
        client.set_allowed([server.pubkey_hex()]);

        let ep = server.endpoint().clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let accept = tokio::spawn(async move {
            let incoming = ep.accept().await.expect("no inbound connection");
            let conn = incoming.await.unwrap();
            let (mut send, mut recv) = conn.accept_bi().await.unwrap();
            let raw = recv.read_to_end(1 << 20).await.unwrap();
            tx.send(raw).ok();
            // Answer with a hand-built frame so the check on the request
            // does not depend on the reply framing under test.
            let body = postcard::to_allocvec(&Payload::Pong {
                node_id: 9,
                s3_ok: true,
            })
            .unwrap();
            let mut frame = (body.len() as u32).to_be_bytes().to_vec();
            frame.extend_from_slice(&body);
            send.write_all(&frame).await.unwrap();
            send.finish().ok();
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });

        let payload = Payload::Ping { node_id: 5 };
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            client.request(server.addr(), &payload),
        )
        .await
        .expect("request timed out");
        let raw = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .expect("the server read nothing")
            .unwrap();
        assert_eq!(
            raw.len(),
            crate::message::stream_wire_len(&payload),
            "the frame on the wire is the unsigned payload"
        );
        assert_eq!(&raw[4..], &postcard::to_allocvec(&payload).unwrap()[..]);
        assert!(
            matches!(result.unwrap(), Payload::Pong { node_id: 9, .. }),
            "the unsigned reply is accepted"
        );
        accept.abort();
    }

    /// An address that carries B's sockets but C's id does not reach B:
    /// the handshake proves the key, so the dial fails and nothing is
    /// returned. This is what makes `conn.remote_id() == expect` hold.
    #[tokio::test]
    async fn a_dial_whose_id_does_not_match_its_address_fails() {
        let topic = topic_for(Some(&[4u8; 32]), "fs");
        let server = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        let client = P2p::spawn(SecretKey::generate(), topic).await.unwrap();
        server.set_allowed([client.pubkey_hex()]);
        client.set_allowed([server.pubkey_hex()]);
        let ep = server.endpoint().clone();
        let accept = tokio::spawn(async move {
            // The server answers any handshake it gets; none completes.
            while let Some(incoming) = ep.accept().await {
                let _ = incoming.await;
            }
        });
        let mut addr = server.addr();
        addr.id = SecretKey::generate().public();
        let res = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            client.request(addr, &Payload::Ping { node_id: 1 }),
        )
        .await
        .expect("the dial neither failed nor timed out");
        assert!(res.is_err(), "a dial to the wrong key must fail: {res:?}");
        accept.abort();
    }
}
