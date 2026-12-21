//! Chunk lanes: connections of their own for chunk bodies.
//!
//! One QUIC connection tops out at about 1 GiB/s whatever the chunk size:
//! its driver task is one serial pipeline. Chunk bodies therefore go on
//! [`BULK_LANES`] more connections per peer, dialed with their own ALPN
//! ([`crate::message::BULK_ALPN`]), while every control message stays on
//! the one pooled connection the pool, `connection_alive`, the probe and
//! the evict hook mean by "the peer's connection". A lane carries chunk
//! requests and pings, nothing else, and never decides anything: chunk bytes
//! are verified against their hash by the requester.
//!
//! Rules (each has a test in `peers::tests`):
//!
//! * A lane is dialed only while the control slot holds an open connection,
//!   on a task of its own, with no stuck timer, no dial watch and no version
//!   probe, and installs only if the pool was not reset meanwhile
//!   ([`Pool::install_lane`]).
//! * A lane's failure touches nothing of the control plane: not the control
//!   slot, not the peer epoch, not the evict hook, not the peer directory. It
//!   is judged by its own probe ([`Pool::probe_lane`]), and a dead lane is
//!   dropped alone.
//! * A fetch dropped unfinished (a hedge won, a timeout) does not unpool its
//!   lane: it starts that lane's probe, and the control connection's as
//!   before.
//! * `evict`, `close_all` and `reset_using` close the lanes (they are
//!   tracked connections) and empty the lane map; no strong handle to a
//!   closed lane stays.
//! * An idle lane (no fetch in flight for the idle bound) is closed by
//!   the requester, under the lane lock, so a pick and the close cannot
//!   interleave.
//!
//! Lock order: control slot (tokio), then the lane map, then the leaf maps
//! (`dialing`, `probing`, `backoff`, `tasks`). The std guards are never held
//! across an await.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

/// Chunk lanes per peer: the measured knee (x1.9 with two connections, x2.7
/// with four on one endpoint pair, at about +0.9 core per lane per side).
pub(crate) const BULK_LANES: usize = 2;

type LaneKey = (iroh::EndpointId, usize);

/// What a lane's users and the reaper share.
#[derive(Debug, Default)]
pub(super) struct LaneCounters {
    /// Chunk fetches in flight on the lane.
    pub(super) in_flight: AtomicU32,
    /// When the last fetch ended or began, in milliseconds since
    /// [`Lanes::started`].
    last_used_ms: AtomicU64,
}

pub(super) struct Lane {
    pub(super) conn: iroh::endpoint::Connection,
    pub(super) counters: Arc<LaneCounters>,
}

#[derive(Default)]
pub(super) struct PeerLanes {
    pub(super) slots: [Option<Lane>; BULK_LANES],
    /// Chunk requests to the peer in flight, on any connection.
    requests: usize,
}

/// A failed lane dial's wait before the next: doubling from
/// `REDIAL_BACKOFF_START` to `REDIAL_BACKOFF_MAX` (the peers' own re-dial
/// bounds), per (peer, lane), however many chunk requests ask meanwhile.
#[derive(Debug, Clone, Copy)]
struct Backoff {
    next: Instant,
    step: Duration,
}

pub(super) struct Lanes {
    started: Instant,
    /// After this long (milliseconds) with no fetch in flight a lane is
    /// closed: the path idle timeout, the pool's existing idle bound.
    pub(super) idle_ms: AtomicU64,
    /// The lane map, and its lock: "the lane slot lock".
    pub(super) peers: Mutex<HashMap<iroh::EndpointId, PeerLanes>>,
    pub(super) dialing: Mutex<HashSet<LaneKey>>,
    pub(super) probing: Mutex<HashSet<LaneKey>>,
    backoff: Mutex<HashMap<LaneKey, Backoff>>,
    /// The reaper, and the dial and probe tasks: owned, aborted when the
    /// node says goodbye ([`Pool::close_all`]).
    tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    reaper: AtomicBool,
    /// One counter per cause: lane dials that failed, lanes dropped as dead
    /// (found closed after a failed fetch, or silent to their probe), lanes
    /// the requester closed idle, and fetches that fell back from a lane to
    /// the control connection.
    dials_failed: AtomicU64,
    dropped_dead: AtomicU64,
    idle_closed: AtomicU64,
    fallbacks: AtomicU64,
    #[cfg(test)]
    pub(super) dial_attempts: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub(super) probe_starts: std::sync::atomic::AtomicUsize,
}

impl Lanes {
    pub(super) fn new(idle: Duration) -> Self {
        Self {
            started: Instant::now(),
            idle_ms: AtomicU64::new(u64::try_from(idle.as_millis()).unwrap_or(u64::MAX)),
            peers: Mutex::new(HashMap::new()),
            dialing: Mutex::new(HashSet::new()),
            probing: Mutex::new(HashSet::new()),
            backoff: Mutex::new(HashMap::new()),
            tasks: Mutex::new(Vec::new()),
            reaper: AtomicBool::new(false),
            dials_failed: AtomicU64::new(0),
            dropped_dead: AtomicU64::new(0),
            idle_closed: AtomicU64::new(0),
            fallbacks: AtomicU64::new(0),
            #[cfg(test)]
            dial_attempts: Default::default(),
            #[cfg(test)]
            probe_starts: Default::default(),
        }
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn own(&self, handle: tokio::task::JoinHandle<()>) {
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|t| !t.is_finished());
        tasks.push(handle);
    }
}

/// A chunk request in flight to a peer: how many lanes are wanted follows
/// from how many requests there are.
pub(super) struct RequestCount {
    pool: Arc<Pool>,
    id: iroh::EndpointId,
}

impl Drop for RequestCount {
    fn drop(&mut self) {
        let mut peers = self.pool.lanes.peers.lock().unwrap();
        if let Some(p) = peers.get_mut(&self.id) {
            p.requests = p.requests.saturating_sub(1);
        }
    }
}

/// A chunk fetch in flight on a lane. Its counter is released on every
/// exit, a drop included; one dropped before [`LaneUse::finished`] or
/// [`LaneUse::failed`] was cancelled (a hedge won, a timeout) and starts the
/// lane's probe.
pub(super) struct LaneUse {
    pool: Arc<Pool>,
    id: iroh::EndpointId,
    idx: usize,
    pub(super) conn: iroh::endpoint::Connection,
    counters: Arc<LaneCounters>,
    judged: bool,
}

impl LaneUse {
    /// The fetch completed on the lane.
    pub(super) fn finished(mut self) {
        self.judged = true;
    }

    /// The fetch failed on the lane: a lane found closed is dropped, alone.
    /// An open one is left to its own probe and the next fetch.
    pub(super) fn failed(mut self) {
        self.judged = true;
        if self.conn.close_reason().is_some() {
            self.pool
                .unpool_lane(self.id, self.idx, self.conn.stable_id());
        }
    }
}

impl Drop for LaneUse {
    fn drop(&mut self) {
        self.counters
            .last_used_ms
            .store(self.pool.lanes.now_ms(), Ordering::Relaxed);
        self.counters.in_flight.fetch_sub(1, Ordering::AcqRel);
        if !self.judged {
            self.pool.spawn_lane_probe(self.id, self.idx);
        }
    }
}

/// A lane probe's entry in `Lanes::probing`; built before the task is
/// spawned and moved into it, so it is removed however the task ends: ran
/// out, panicked, or was aborted (a quiesce aborts the lane tasks, a task
/// aborted before its first poll never runs a line of its own).
struct LaneProbeEntry {
    pool: Arc<Pool>,
    key: LaneKey,
}

impl Drop for LaneProbeEntry {
    fn drop(&mut self) {
        self.pool.lanes.probing.lock().unwrap().remove(&self.key);
    }
}

/// A lane dial's entry in `Lanes::dialing`; built before the task is
/// spawned and moved into it (as [`LaneProbeEntry`]).
struct LaneDialEntry {
    pool: Arc<Pool>,
    key: LaneKey,
}

impl Drop for LaneDialEntry {
    fn drop(&mut self) {
        self.pool.lanes.dialing.lock().unwrap().remove(&self.key);
    }
}

/// What the lanes have done, one counter per cause (see `Lanes`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LaneStats {
    pub dials_failed: u64,
    pub dropped_dead: u64,
    pub idle_closed: u64,
    pub fallbacks_to_control: u64,
}

impl Pool {
    pub(super) fn lane_stats(&self) -> LaneStats {
        LaneStats {
            dials_failed: self.lanes.dials_failed.load(Ordering::Relaxed),
            dropped_dead: self.lanes.dropped_dead.load(Ordering::Relaxed),
            idle_closed: self.lanes.idle_closed.load(Ordering::Relaxed),
            fallbacks_to_control: self.lanes.fallbacks.load(Ordering::Relaxed),
        }
    }

    /// A fetch that failed on a lane is going to the control connection.
    pub(super) fn lane_fell_back(&self) {
        self.lanes.fallbacks.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a chunk request to `id` (see [`RequestCount`]).
    pub(super) fn lane_request(self: &Arc<Self>, id: iroh::EndpointId) -> RequestCount {
        self.lanes
            .peers
            .lock()
            .unwrap()
            .entry(id)
            .or_default()
            .requests += 1;
        RequestCount {
            pool: self.clone(),
            id,
        }
    }

    /// How many lanes the peer's chunk requests in flight call for: one
    /// for the first, a second once two are concurrent.
    pub(super) fn lanes_wanted(&self, id: iroh::EndpointId) -> usize {
        self.lanes
            .peers
            .lock()
            .unwrap()
            .get(&id)
            .map_or(0, |p| p.requests.min(BULK_LANES))
    }

    /// The open lane to `id` with the fewest fetches in flight, counted as
    /// one more. Lanes found closed are dropped here, so no strong handle
    /// to one stays.
    pub(super) fn pick_lane(self: &Arc<Self>, id: iroh::EndpointId) -> Option<LaneUse> {
        let mut peers = self.lanes.peers.lock().unwrap();
        let p = peers.get_mut(&id)?;
        for slot in &mut p.slots {
            if slot
                .as_ref()
                .is_some_and(|lane| lane.conn.close_reason().is_some())
            {
                *slot = None;
            }
        }
        let (idx, lane) = p
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().map(|l| (i, l)))
            .min_by_key(|(_, l)| l.counters.in_flight.load(Ordering::Acquire))?;
        lane.counters.in_flight.fetch_add(1, Ordering::AcqRel);
        lane.counters
            .last_used_ms
            .store(self.lanes.now_ms(), Ordering::Relaxed);
        Some(LaneUse {
            pool: self.clone(),
            id,
            idx,
            conn: lane.conn.clone(),
            counters: lane.counters.clone(),
            judged: false,
        })
    }

    /// Install a freshly dialed lane, or refuse it (the connection is
    /// closed by the caller): the pool said goodbye or was reset since the
    /// dial began (`epoch`), the connection is not on the lane ALPN, or the
    /// slot already holds an open lane.
    pub(super) fn install_lane(
        &self,
        id: iroh::EndpointId,
        idx: usize,
        conn: &iroh::endpoint::Connection,
        epoch: (u64, u64),
    ) -> std::result::Result<(), &'static str> {
        let mut peers = self.lanes.peers.lock().unwrap();
        if self.is_closed() || self.epoch_of(&id) != epoch {
            return Err("the lane dial was overtaken by a reset");
        }
        if conn.alpn() != crate::message::BULK_ALPN {
            return Err("not a chunk lane connection");
        }
        let Some(slot) = peers.entry(id).or_default().slots.get_mut(idx) else {
            return Err("no such lane");
        };
        if slot
            .as_ref()
            .is_some_and(|lane| lane.conn.close_reason().is_none())
        {
            return Err("duplicate lane");
        }
        *slot = Some(Lane {
            conn: conn.clone(),
            counters: Arc::new(LaneCounters {
                in_flight: AtomicU32::new(0),
                last_used_ms: AtomicU64::new(self.lanes.now_ms()),
            }),
        });
        Ok(())
    }

    /// Take `stable`'s connection out of lane `idx` if it is still the one
    /// there, and close it. Touches nothing else.
    pub(super) fn unpool_lane(&self, id: iroh::EndpointId, idx: usize, stable: usize) {
        let taken = {
            let mut peers = self.lanes.peers.lock().unwrap();
            peers.get_mut(&id).and_then(|p| {
                let slot = p.slots.get_mut(idx)?;
                match slot.as_ref() {
                    Some(lane) if lane.conn.stable_id() == stable => slot.take(),
                    _ => None,
                }
            })
        };
        if let Some(lane) = taken {
            close_unless_closed(&lane.conn, b"chunk lane is dead");
            self.lanes.dropped_dead.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Empty `id`'s lanes, closing them: the peer was evicted or reset.
    pub(super) fn drop_lanes(&self, id: iroh::EndpointId) {
        let taken: Vec<Lane> = {
            let mut peers = self.lanes.peers.lock().unwrap();
            peers
                .get_mut(&id)
                .map(|p| p.slots.iter_mut().filter_map(Option::take).collect())
                .unwrap_or_default()
        };
        for lane in taken {
            close_unless_closed(&lane.conn, b"peer incarnation is dead; resetting");
        }
    }

    /// Empty every peer's lanes and stop the lane tasks (the node says
    /// goodbye, or every connection is closed).
    pub(super) fn drop_all_lanes(&self, why: &'static str) {
        let taken: Vec<Lane> = {
            let mut peers = self.lanes.peers.lock().unwrap();
            peers
                .values_mut()
                .flat_map(|p| p.slots.iter_mut().filter_map(Option::take))
                .collect()
        };
        for lane in taken {
            close_unless_closed(&lane.conn, why.as_bytes());
        }
        let tasks = std::mem::take(&mut *self.lanes.tasks.lock().unwrap());
        for task in tasks {
            task.abort();
        }
        self.lanes.reaper.store(false, Ordering::SeqCst);
    }

    /// Forget lanes that closed (by a reset, the peer, or an idle close).
    pub(super) fn prune_lanes(&self) {
        let mut peers = self.lanes.peers.lock().unwrap();
        for p in peers.values_mut() {
            for slot in &mut p.slots {
                if slot
                    .as_ref()
                    .is_some_and(|lane| lane.conn.close_reason().is_some())
                {
                    *slot = None;
                }
            }
        }
    }

    /// The open lanes to `id`: their stable ids, by index.
    #[cfg(test)]
    pub(crate) fn lane_ids(&self, id: iroh::EndpointId) -> Vec<Option<usize>> {
        self.lanes
            .peers
            .lock()
            .unwrap()
            .get(&id)
            .map(|p| {
                p.slots
                    .iter()
                    .map(|s| s.as_ref().map(|l| l.conn.stable_id()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Whether slot `idx` of `id` holds an open lane.
    fn lane_held(&self, id: iroh::EndpointId, idx: usize) -> bool {
        self.lanes
            .peers
            .lock()
            .unwrap()
            .get(&id)
            .and_then(|p| p.slots.get(idx))
            .and_then(Option::as_ref)
            .is_some_and(|lane| lane.conn.close_reason().is_none())
    }

    /// Whether a lane dial for (`id`, `idx`) may start now: the pool is
    /// open, the slot holds no open lane, none is being dialed, and the
    /// last failure's wait is over.
    fn lane_dial_due(&self, id: iroh::EndpointId, idx: usize) -> bool {
        if self.is_closed() || self.lane_held(id, idx) {
            return false;
        }
        self.lanes
            .backoff
            .lock()
            .unwrap()
            .get(&(id, idx))
            .is_none_or(|b| Instant::now() >= b.next)
    }

    fn lane_dial_failed(&self, key: LaneKey) {
        self.lanes.dials_failed.fetch_add(1, Ordering::Relaxed);
        let mut backoff = self.lanes.backoff.lock().unwrap();
        let step = backoff
            .get(&key)
            .map_or(crate::peers::REDIAL_BACKOFF_START, |b| {
                (b.step * 2).min(crate::peers::REDIAL_BACKOFF_MAX)
            });
        backoff.insert(
            key,
            Backoff {
                next: Instant::now() + step,
                step,
            },
        );
    }

    /// Probe lane `idx` of `id` on a task of its own, single-flight: a lane
    /// that shows no sign of life inside [`PROBE_WINDOW`] is closed and
    /// dropped, alone. No evict hook, no other connection touched.
    pub(super) fn spawn_lane_probe(self: &Arc<Self>, id: iroh::EndpointId, idx: usize) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.is_closed() || !self.lanes.probing.lock().unwrap().insert((id, idx)) {
            return;
        }
        #[cfg(test)]
        self.lanes
            .probe_starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let pool = self.clone();
        let entry = LaneProbeEntry {
            pool: self.clone(),
            key: (id, idx),
        };
        let handle = rt.spawn(async move {
            let _entry = entry;
            pool.probe_lane(id, idx).await;
        });
        self.lanes.own(handle);
    }

    async fn probe_lane(&self, id: iroh::EndpointId, idx: usize) {
        let conn = {
            let peers = self.lanes.peers.lock().unwrap();
            peers
                .get(&id)
                .and_then(|p| p.slots.get(idx))
                .and_then(Option::as_ref)
                .map(|lane| lane.conn.clone())
        };
        let Some(conn) = conn else {
            return;
        };
        if conn.close_reason().is_some() || !self.alive(&conn, id, PROBE_WINDOW).await {
            tracing::debug!(peer = %id.fmt_short(), idx, "a chunk lane is dead; dropping it alone");
            self.unpool_lane(id, idx, conn.stable_id());
        }
    }

    /// Close the lanes with no fetch in flight that were last used more
    /// than the idle bound ago. Under the lane lock, as picks are, so a
    /// fetch is on a lane the reaper does not close.
    pub(super) fn reap_idle_lanes(&self) -> usize {
        self.reap_lanes_idle_for(self.lanes.idle_ms.load(Ordering::Relaxed))
    }

    /// [`Self::reap_idle_lanes`] with the idle bound given (milliseconds).
    pub(super) fn reap_lanes_idle_for(&self, idle: u64) -> usize {
        let now = self.lanes.now_ms();
        let mut taken = Vec::new();
        {
            let mut peers = self.lanes.peers.lock().unwrap();
            for p in peers.values_mut() {
                for slot in &mut p.slots {
                    let due = slot.as_ref().is_some_and(|lane| {
                        lane.counters.in_flight.load(Ordering::Acquire) == 0
                            && now
                                .saturating_sub(lane.counters.last_used_ms.load(Ordering::Relaxed))
                                >= idle
                    });
                    if due {
                        taken.extend(slot.take());
                    }
                }
            }
        }
        let n = taken.len();
        for lane in taken {
            close_unless_closed(&lane.conn, b"chunk lane idle");
        }
        self.lanes
            .idle_closed
            .fetch_add(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
        n
    }

    fn start_lane_reaper(self: &Arc<Self>) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        if self.lanes.reaper.swap(true, Ordering::SeqCst) {
            return;
        }
        let weak = Arc::downgrade(self);
        let tick = (Duration::from_millis(self.lanes.idle_ms.load(Ordering::Relaxed)) / 4)
            .max(Duration::from_millis(20));
        let handle = rt.spawn(async move {
            loop {
                tokio::time::sleep(tick).await;
                let Some(pool) = weak.upgrade() else {
                    return;
                };
                pool.reap_idle_lanes();
            }
        });
        self.lanes.own(handle);
    }
}

impl P2p {
    /// Start the background dials the peer's chunk requests in flight call
    /// for ([`Pool::lanes_wanted`]); a request meanwhile goes on the
    /// control connection, so no fetch waits for a lane's handshake.
    pub(super) fn ensure_lanes(&self, peer: &EndpointAddr) {
        // Suspended (`before_connect` refuses every ALPN but the control
        // one): no dials, so no backoff growth and no log noise either.
        if self
            .admission
            .refuse_gossip
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return;
        }
        for idx in 0..self.pool.lanes_wanted(peer.id) {
            if self.pool.lane_dial_due(peer.id, idx) {
                self.spawn_lane_dial(peer.clone(), idx);
            }
        }
    }

    pub(super) fn spawn_lane_dial(&self, peer: EndpointAddr, idx: usize) {
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let key = (peer.id, idx);
        if !self.pool.lanes.dialing.lock().unwrap().insert(key) {
            return;
        }
        // Looked at again, now that the key is held: a dial that finished
        // between [`Pool::lane_dial_due`] and the insert above has installed
        // this slot's lane (it installs before it gives the key up). A second
        // connection for the slot is not harmless: the holder counts it
        // against its lane cap and closes the oldest lane, a live one, under
        // whatever fetch is on it.
        if self.pool.lane_held(peer.id, idx) {
            self.pool.lanes.dialing.lock().unwrap().remove(&key);
            return;
        }
        let pool = self.pool.clone();
        let endpoint = self.endpoint.clone();
        let limit = self.dial_timeout;
        // Before anything is looked at, as the control dial does: a reset
        // since bumps one of the two and the install refuses.
        let epoch = pool.epoch_of(&peer.id);
        #[cfg(test)]
        let test_dial = self.test_dial.clone();
        let entry = LaneDialEntry {
            pool: pool.clone(),
            key,
        };
        let handle = rt.spawn(async move {
            let _entry = entry;
            // Only while the control slot holds an open connection: the
            // first connection to a peer, and a new incarnation's, is the
            // control one.
            let control_open = match pool.gate(&peer.id) {
                Some(gate) => gate
                    .lock()
                    .await
                    .as_ref()
                    .is_some_and(|conn| conn.close_reason().is_none()),
                None => false,
            };
            if !control_open {
                return;
            }
            #[cfg(test)]
            {
                pool.lanes
                    .dial_attempts
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                test_dial.lane_before().await;
            }
            match tokio::time::timeout(limit, endpoint.connect(peer.clone(), crate::message::BULK_ALPN))
                .await
            {
                Ok(Ok(conn)) => match pool.install_lane(peer.id, idx, &conn, epoch) {
                    Ok(()) => {
                        pool.lanes.backoff.lock().unwrap().remove(&key);
                        pool.start_lane_reaper();
                    }
                    Err(why) => close_unless_closed(&conn, why.as_bytes()),
                },
                // Not a version mismatch to probe and log: a holder
                // without the lane ALPN, or a slow handshake, only means
                // this fetch went on the control connection.
                Ok(Err(error)) => {
                    tracing::debug!(peer = %peer.id.fmt_short(), idx, %error, "chunk lane dial failed");
                    pool.lane_dial_failed(key);
                }
                Err(_) => {
                    tracing::debug!(peer = %peer.id.fmt_short(), idx, "chunk lane dial timed out");
                    pool.lane_dial_failed(key);
                }
            }
        });
        self.pool.lanes.own(handle);
    }
}
