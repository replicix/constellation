//! The P2P supervisor: what the daemon actually holds.
//!
//! Ties together the endpoint, the gossip topic, the registry-derived
//! allowlist and peer directory, and the accept loop. The daemon gets a
//! [`Peers`] handle it can call from the sync task and the FUSE lease
//! wait; every method is best-effort and cheap to call when P2P is off.
//!
//! Design rule for this whole module: **no method may block progress**.
//! Broadcasting a hint, asking for a lease, or looking up a peer all
//! either succeed quickly or give up, because the S3 path behind them is
//! what actually guarantees the operation completes.

use crate::allowlist::Decision;
use crate::endpoint::{P2p, PathKind, PeerService};
use crate::message::{read_request, write_payload, Payload, Signed, ALPN};
use anyhow::Result;
use iroh::EndpointAddr;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How long to wait for a peer's answer to a lease request before
/// falling back to the S3 path. Generous enough for a WAN round trip,
/// short enough that it never dominates the idle-release window.
const REQUEST_TIMEOUT: Duration = Duration::from_millis(500);

/// A lost path is re-dialed with this backoff (doubling up to
/// [`REDIAL_BACKOFF_MAX`]) until the peer answers, it leaves the
/// directory, or [`REDIAL_GIVE_UP`] passes; the periodic registry probe
/// takes over after that.
pub(crate) const REDIAL_BACKOFF_START: Duration = Duration::from_millis(100);
pub(crate) const REDIAL_BACKOFF_MAX: Duration = Duration::from_secs(2);
const REDIAL_GIVE_UP: Duration = Duration::from_secs(120);
/// How long after closing every connection to a dead peer incarnation
/// to send the gossip `Join` (see [`Peers::new`]).
const GOSSIP_REJOIN_DELAY: Duration = Duration::from_millis(300);

/// A holder agreed to hand `part` over — see [`Peers::request_lease`].
#[derive(Debug, Clone, Copy)]
pub struct HandoffAccepted {
    /// The highest log sequence the holder's flush shipped before
    /// releasing, if it reported one. Plan 30 §M2: the requester must
    /// tail at least this far before trusting a `completed` lookup.
    pub head_seq: Option<u64>,
}
/// A chunk includes its body, unlike the small control requests above.
/// Keep this named and single-layered so source hedging/cancellation has
/// one predictable upper bound.
const CHUNK_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// The stream reset code of a chunk serve that ran past
/// [`CHUNK_REQUEST_TIMEOUT`].
const CHUNK_SERVE_TIMED_OUT: u32 = 0x4354; // "CT"

/// Per-connection ceiling on concurrently handled streams. High enough
/// that a peer's chunk requests overlap (the cooperative cache caps its
/// own serving well below this), low enough that one peer cannot spawn
/// unbounded work.
const MAX_CONCURRENT_STREAMS: usize = 32;

/// How long an accepted inbound stream may stay silent before we drop
/// it. A peer that opens a bidi stream and never sends its request frame
/// would otherwise hold one of the [`MAX_CONCURRENT_STREAMS`] permits for
/// that connection indefinitely; generous enough for a WAN round trip
/// plus a cold QUIC dial, short enough that a stalled opener frees its
/// slot promptly.
const INBOUND_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// One known peer, as learned from the node registry.
#[derive(Debug, Clone)]
pub struct Peer {
    pub node_id: u64,
    pub pubkey_hex: String,
    pub addr: EndpointAddr,
    /// Last successful round trip, for status output.
    pub rtt_ms: Option<u64>,
    pub connected: bool,
    /// Since when the link has been up without a failed exchange: only an
    /// exchange begun since then, on a connection established before it,
    /// gives a round trip.
    up_since: Option<Instant>,
    /// How the last successful QUIC path reached this peer.
    pub path: PathKind,
    /// When we last observed this peer live (gossip neighbor or RPC).
    pub last_seen: Option<Instant>,
    pub hostname: String,
    /// Peer binary version from the registry, when published.
    pub version: String,
    pub created_unix: i64,
    pub p2p_updated_unix: Option<i64>,
    pub ro: bool,
}

/// Registry row used to (re)build the peer directory.
#[derive(Debug, Clone)]
pub struct PeerEnrollment {
    pub node_id: u64,
    pub pubkey_hex: String,
    pub addr_json: serde_json::Value,
    pub hostname: String,
    pub version: String,
    pub created_unix: i64,
    pub p2p_updated_unix: Option<i64>,
    pub ro: bool,
}

impl From<(u64, String, serde_json::Value)> for PeerEnrollment {
    fn from((node_id, pubkey_hex, addr_json): (u64, String, serde_json::Value)) -> Self {
        Self {
            node_id,
            pubkey_hex,
            addr_json,
            hostname: String::new(),
            version: String::new(),
            created_unix: 0,
            p2p_updated_unix: None,
            ro: false,
        }
    }
}

/// Handle the daemon holds. Cloneable and cheap.
#[derive(Clone)]
pub struct Peers {
    inner: Option<Arc<Inner>>,
}

/// Re-reads the node registry on demand. Supplied by the daemon, which
/// owns the object store handle.
pub type Refresher =
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

struct Inner {
    p2p: P2p,
    node_id: u64,
    peers: Mutex<HashMap<u64, Peer>>,
    /// Every enrolled key (lowercase hex) → its registry node id, including
    /// records `peers` leaves out: our own, and peers whose address did not
    /// parse. `peers` is the dial directory; this is the identity directory
    /// the binding checks in [`handle_stream`] consult, so a peer that is
    /// on the allowlist but not (yet) dialable is still recognized as
    /// itself when it dials us.
    ids: Mutex<HashMap<String, u64>>,
    refresher: Mutex<Option<Refresher>>,
    /// One-shot latch for the shared-node-key misconfiguration warning.
    warned_shared_key: std::sync::atomic::AtomicBool,
    /// Whether the registry scan that last filled the directory read every
    /// record ([`Peers::set_registry_complete`]).
    registry_complete: std::sync::atomic::AtomicBool,
    /// Bumped whenever a peer enters or leaves the directory or its
    /// `connected` flag flips (see [`Peers::links_changed`]).
    links: tokio::sync::watch::Sender<u64>,
    /// Nodes with a re-dial loop running ([`Peers::redial`]).
    redialing: Mutex<std::collections::HashSet<u64>>,
    /// Peers whose gossip link is up (a `NeighborUp` not yet followed by a
    /// `NeighborDown`), and those with a rejoin loop running
    /// ([`Peers::regossip`]).
    gossip_up: Mutex<std::collections::HashSet<iroh::EndpointId>>,
    regossiping: Mutex<std::collections::HashSet<iroh::EndpointId>>,
    /// The connections [`handle_conn`] serves, per key (lowercase hex),
    /// oldest first: at most [`MAX_INBOUND_CONNS_PER_KEY`] each.
    inbound: Mutex<HashMap<String, Vec<iroh::endpoint::Connection>>>,
    /// The same for the chunk lanes' ALPN, at most [`MAX_INBOUND_LANES_PER_KEY`]
    /// each.
    inbound_lanes: Mutex<HashMap<String, Vec<iroh::endpoint::Connection>>>,
}

/// How many inbound connections one enrolled key may hold open on the
/// direct ALPN: the requester's pooled connection and its liveness lane,
/// and two more for a replaced one that has not closed yet. Each carries
/// [`MAX_CONCURRENT_STREAMS`] stream permits, so without a bound one key
/// could hold any number of them (and of chunk bodies in flight). One
/// more closes the oldest: the newest connection is the live one, and a
/// requester whose close frame was lost is not locked out by its own
/// ghost. It counts the direct ALPN only: any other ALPN a requester dials
/// needs a cap of its own.
const MAX_INBOUND_CONNS_PER_KEY: usize = 4;

/// How many chunk lanes ([`crate::message::BULK_ALPN`]) one key may hold
/// open here: the lanes a requester dials, no more. One more closes the
/// oldest (newest wins), so a requester whose close frame was lost is not
/// locked out by its own ghost.
const MAX_INBOUND_LANES_PER_KEY: usize = crate::endpoint::BULK_LANES;

/// The close code of a connection closed for the cap above.
const TOO_MANY_CONNECTIONS: u32 = 0x544d; // "TM"

/// The close code of a chunk lane that carried a request it is not for.
const LANE_MISUSED: u32 = 0x4c4d; // "LM"

/// A key in one of [`Inner`]'s loop sets, removed when the loop ends,
/// however it ends (the node may be gone by then).
struct Registered<K: std::hash::Hash + Eq + Copy> {
    weak: std::sync::Weak<Inner>,
    set: fn(&Inner) -> &Mutex<std::collections::HashSet<K>>,
    key: K,
}

impl<K: std::hash::Hash + Eq + Copy> Drop for Registered<K> {
    fn drop(&mut self) {
        if let Some(inner) = self.weak.upgrade() {
            (self.set)(&inner).lock().unwrap().remove(&self.key);
        }
    }
}

impl Inner {
    fn links_changed(&self) {
        self.links.send_modify(|v| *v = v.wrapping_add(1));
    }
}

impl Peers {
    /// A disabled handle: every operation is a no-op that reports "no
    /// fast path", so callers need no `if p2p_enabled` branches.
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub fn new(p2p: P2p, node_id: u64) -> Self {
        let inner = Arc::new(Inner {
            p2p,
            node_id,
            peers: Mutex::new(HashMap::new()),
            ids: Mutex::new(HashMap::new()),
            refresher: Mutex::new(None),
            warned_shared_key: std::sync::atomic::AtomicBool::new(false),
            registry_complete: std::sync::atomic::AtomicBool::new(false),
            links: tokio::sync::watch::Sender::new(0),
            redialing: Mutex::new(std::collections::HashSet::new()),
            gossip_up: Mutex::new(std::collections::HashSet::new()),
            regossiping: Mutex::new(std::collections::HashSet::new()),
            inbound: Mutex::new(HashMap::new()),
            inbound_lanes: Mutex::new(HashMap::new()),
        });
        // A dead pooled connection was just evicted (the peer crashed,
        // or restarted under the same key) and every connection to it
        // closed: the peer is down *on those connections*, so say so,
        // then re-dial at once. A restarted peer is back to `connected`
        // within one round trip instead of waiting for the next
        // registry-tick probe (or a gossip neighbor-up, which a restart
        // under the same key does not produce); a dead one costs failed
        // dials with a bounded backoff (`REDIAL_BACKOFF_*`) until it
        // leaves the directory or `REDIAL_GIVE_UP` passes. Gossip is re-formed with a `Join` once its actor
        // has seen the closes (a `Join` queued before that would go out
        // on a closing connection and be lost).
        let weak = Arc::downgrade(&inner);
        inner.p2p.set_evict_hook(Arc::new(move |endpoint| {
            let Some(inner) = weak.upgrade() else {
                return;
            };
            // (Two records can carry one key: both are down.)
            let (mut nodes, mut flipped) = (Vec::new(), false);
            for p in inner.peers.lock().unwrap().values_mut() {
                if p.addr.id == endpoint {
                    nodes.push(p.node_id);
                    flipped |= std::mem::replace(&mut p.connected, false);
                }
            }
            if flipped {
                inner.links_changed();
            }
            // Every connection to it was closed, gossip's included.
            inner.gossip_up.lock().unwrap().remove(&endpoint);
            if let (false, Ok(rt)) = (nodes.is_empty(), tokio::runtime::Handle::try_current()) {
                // The loops hold the node only while an attempt runs.
                for node in nodes {
                    rt.spawn(Peers::redial(Arc::downgrade(&inner), node));
                }
                rt.spawn(Peers::regossip(Arc::downgrade(&inner), endpoint));
            }
        }));
        Self { inner: Some(inner) }
    }

    /// Ping `node` until it answers, backing off between attempts: the
    /// hook's single ping used to be the only re-dial, so one that failed
    /// (a dial that timed out or was refused while the host was loaded)
    /// left the path down until something else asked for the peer. One
    /// loop per node; every ping is bounded by the request timeout and
    /// every dial by the dial timeout. The loop holds the node only while
    /// an attempt runs, and ends when the node is gone or said goodbye.
    async fn redial(weak: std::sync::Weak<Inner>, node: u64) {
        let Some(inner) = weak.upgrade() else {
            return;
        };
        if !inner.redialing.lock().unwrap().insert(node) {
            return;
        }
        drop(inner);
        let _registered = Registered {
            weak: weak.clone(),
            set: |inner: &Inner| &inner.redialing,
            key: node,
        };
        let started = Instant::now();
        let mut backoff = REDIAL_BACKOFF_START;
        loop {
            let Some(inner) = weak.upgrade() else {
                break;
            };
            if inner.p2p.is_closed() {
                break;
            }
            let answered = Peers {
                inner: Some(inner.clone()),
            }
            .ping_node(node)
            .await;
            let known = inner.peers.lock().unwrap().contains_key(&node);
            drop(inner);
            if answered || !known || started.elapsed() >= REDIAL_GIVE_UP {
                break;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(REDIAL_BACKOFF_MAX);
        }
    }

    /// Re-form the gossip link to `endpoint` after its connections were
    /// closed: a `Join` once the gossip actor has seen the closes, then
    /// again with backoff until the neighbor is up. A single `Join` was
    /// all there was, so one that was lost (its dial failed or timed out,
    /// or it went out on a connection still closing) left gossip from the
    /// peer silent until the next address loss. Gives up like
    /// [`Self::redial`] (a topic not joined has nothing to re-form), and
    /// like it holds the node only while an attempt runs.
    async fn regossip(weak: std::sync::Weak<Inner>, endpoint: iroh::EndpointId) {
        let Some(inner) = weak.upgrade() else {
            return;
        };
        if !inner.regossiping.lock().unwrap().insert(endpoint) {
            return;
        }
        drop(inner);
        let _registered = Registered {
            weak: weak.clone(),
            set: |inner: &Inner| &inner.regossiping,
            key: endpoint,
        };
        let started = Instant::now();
        let mut delay = GOSSIP_REJOIN_DELAY;
        let mut first = true;
        loop {
            tokio::time::sleep(delay).await;
            let Some(inner) = weak.upgrade() else {
                break;
            };
            // The first `Join` goes out whatever the neighbor state says:
            // a stale `NeighborUp` may be all there is.
            if inner.p2p.is_closed()
                || !first && inner.gossip_up.lock().unwrap().contains(&endpoint)
                || started.elapsed() >= REDIAL_GIVE_UP
                || !inner.p2p.gossip_joined().await
            {
                break;
            }
            first = false;
            if let Err(error) = inner.p2p.rejoin(endpoint).await {
                tracing::debug!(%error, "gossip rejoin failed");
            }
            delay = (delay * 2).min(REDIAL_BACKOFF_MAX);
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub fn node_addr(&self) -> Option<EndpointAddr> {
        Some(self.inner.as_ref()?.p2p.addr())
    }

    /// What this node publishes in the registry (see
    /// [`crate::endpoint::P2p::advertised_addr`]).
    pub async fn advertised_addr(&self) -> Option<EndpointAddr> {
        Some(self.inner.as_ref()?.p2p.advertised_addr().await)
    }

    /// [`Self::advertised_addr`] without waiting for a first interface
    /// scan, for the periodic re-publish check.
    pub async fn advertised_addr_now(&self) -> Option<EndpointAddr> {
        Some(self.inner.as_ref()?.p2p.advertised_addr_now().await)
    }

    pub fn pubkey_hex(&self) -> Option<String> {
        Some(self.inner.as_ref()?.p2p.pubkey_hex())
    }

    /// Relay policy label, or `"off"` when P2P is disabled.
    pub fn relay_label(&self) -> String {
        self.inner
            .as_ref()
            .map(|i| i.p2p.relay_label().to_string())
            .unwrap_or_else(|| "off".into())
    }

    /// Join the gossip topic and return the receiver to drive.
    pub async fn join_topic(
        &self,
        bootstrap: Vec<iroh::EndpointId>,
    ) -> Result<iroh_gossip::api::GossipReceiver> {
        let inner = self
            .inner
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("P2P disabled"))?;
        inner.p2p.join(bootstrap).await
    }

    /// Whether the registry scan that is about to fill the directory (or
    /// has just filled it) read every record: it then lists every live
    /// node, read-only members included. The caller clears it BEFORE
    /// [`Peers::refresh_registry`] with a scan that did not, and sets it
    /// after one that did, so a reader that sees it set around a snapshot
    /// (see [`Peers::registry_complete`]) saw a complete scan's directory.
    pub fn set_registry_complete(&self, complete: bool) {
        if let Some(inner) = self.inner.as_ref() {
            inner
                .registry_complete
                .store(complete, std::sync::atomic::Ordering::Release);
        }
    }

    /// Whether the last registry scan was complete
    /// ([`Peers::set_registry_complete`]). Read it before and after
    /// [`Peers::snapshot`] and trust the snapshot only if both say so.
    pub fn registry_complete(&self) -> bool {
        self.inner.as_ref().is_some_and(|inner| {
            inner
                .registry_complete
                .load(std::sync::atomic::Ordering::Acquire)
        })
    }

    /// Refresh the peer directory and the accept-time allowlist from the
    /// registry. Each record is a [`PeerEnrollment`].
    pub fn refresh_registry(&self, records: impl IntoIterator<Item = impl Into<PeerEnrollment>>) {
        self.refresh_registry_scan(records, true);
    }

    /// [`Peers::refresh_registry`] for a scan that may not have read every
    /// record. A scan that `complete`ly read the registry replaces the
    /// allowlist and the key-to-node map. One that did not only adds or
    /// updates keys: a record that failed to read (a throttled GET) is not
    /// a revocation, and dropping its key would close the live connections
    /// of an enrolled peer at their next stream.
    pub fn refresh_registry_scan(
        &self,
        records: impl IntoIterator<Item = impl Into<PeerEnrollment>>,
        complete: bool,
    ) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let records: Vec<PeerEnrollment> = records.into_iter().map(Into::into).collect();
        let own_key = inner.p2p.pubkey_hex();
        let mut allowed = Vec::with_capacity(records.len());
        let mut peers = HashMap::new();
        let mut ids = HashMap::with_capacity(records.len());
        for rec in records {
            allowed.push(rec.pubkey_hex.clone());
            // (Of two records with one key, the newer is the node that runs.)
            let id = ids.entry(rec.pubkey_hex.to_ascii_lowercase()).or_insert(0);
            *id = rec.node_id.max(*id);
            if rec.node_id == inner.node_id {
                continue; // never dial ourselves
            }
            // A *different* node advertising *our* key is a fatal
            // misconfiguration for the fast path: iroh refuses to dial
            // its own endpoint id, so every forward/handoff/coop fetch
            // to that peer fails and the mount silently degrades to
            // S3-polling with full idle-release/TTL waits. Seen when
            // several mounts on one host share the default per-user
            // key path. Warn loudly, once.
            if rec.pubkey_hex == own_key
                && !inner
                    .warned_shared_key
                    .swap(true, std::sync::atomic::Ordering::Relaxed)
            {
                tracing::warn!(
                    peer_node = rec.node_id,
                    our_node = inner.node_id,
                    pubkey = %own_key,
                    "peer registered with OUR node key: P2P to it cannot work \
                     (dialing ourself). Give every node its own key, e.g. via \
                     CONSTELLATION_NODE_KEY; only the S3 slow path will be used."
                );
            }
            // An unparseable address just means we cannot dial that peer
            // yet; it stays on the allowlist so it may still dial us.
            if let Ok(addr) = serde_json::from_value::<EndpointAddr>(rec.addr_json) {
                // Feed the address to iroh so gossip, which bootstraps
                // from bare endpoint ids, can dial this peer at all.
                inner.p2p.learn_addr(addr.clone());
                let prev = inner.peers.lock().unwrap().get(&rec.node_id).cloned();
                // The peer re-published its record with other direct
                // addresses: a new mount (a restart, possibly under the
                // same key after a crash, always on a new port), or its
                // interfaces changed. A connection we pool to it may lead
                // to the dead previous incarnation, or to an address that
                // is gone; have it probed now unless its selected path
                // goes to an address the peer still publishes. A record
                // re-published with the same direct addresses (only its
                // relay URL or timestamp changed) moves nothing: probing
                // then would only risk evicting a live connection of a
                // busy peer. A same-key restart that kept the port is
                // still caught when the new incarnation dials us
                // (`InboundWatch`) or a request goes unanswered.
                if let Some(prev) = prev.as_ref() {
                    let published = crate::addrs::direct_addrs(&addr);
                    if prev.addr.id == addr.id
                        && crate::addrs::direct_addrs(&prev.addr) != published
                    {
                        inner.p2p.suspect_moved(addr.id, &published);
                    }
                }
                peers.insert(
                    rec.node_id,
                    Peer {
                        node_id: rec.node_id,
                        pubkey_hex: rec.pubkey_hex,
                        // What was measured is the old key's link.
                        rtt_ms: prev
                            .as_ref()
                            .filter(|p| p.addr.id == addr.id)
                            .and_then(|p| p.rtt_ms),
                        connected: prev.as_ref().map(|p| p.connected).unwrap_or(false),
                        up_since: prev
                            .as_ref()
                            .filter(|p| p.addr.id == addr.id)
                            .and_then(|p| p.up_since),
                        path: prev.as_ref().map(|p| p.path).unwrap_or(PathKind::Unknown),
                        last_seen: prev.and_then(|p| p.last_seen),
                        hostname: rec.hostname,
                        version: rec.version,
                        created_unix: rec.created_unix,
                        p2p_updated_unix: rec.p2p_updated_unix,
                        ro: rec.ro,
                        addr,
                    },
                );
            }
        }
        if complete {
            inner.p2p.set_allowed(allowed);
            *inner.ids.lock().unwrap() = ids;
        } else {
            inner.p2p.extend_allowed(allowed);
            // (Nor does a scan that missed the newer record give its key to the older.)
            let mut known = inner.ids.lock().unwrap();
            for (key, node) in ids {
                let id = known.entry(key).or_insert(0);
                *id = node.max(*id);
            }
        }
        let enrolled: Vec<u64> = {
            let mut map = inner.peers.lock().unwrap();
            let enrolled = peers
                .keys()
                .filter(|id| !map.contains_key(id))
                .copied()
                .collect();
            let left = map.keys().any(|id| !peers.contains_key(id));
            *map = peers;
            if left {
                inner.links_changed();
            }
            enrolled
        };
        if enrolled.is_empty() {
            return;
        }
        // A peer just enrolled. Its first connection may already be up
        // (it dialed us, which is what had the registry re-read), but
        // nothing would mark it connected before a gossip neighbor-up or
        // the next registry-tick probe, up to 5 s away: the authority
        // core would route around it meanwhile (`startup-link-lag`). Probe
        // it now; the answer flips `connected` and wakes the watchers.
        inner.links_changed();
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            for node in enrolled {
                let peers = self.clone();
                rt.spawn(async move {
                    let _ = peers.ping_node(node).await;
                });
            }
        }
    }

    /// A receiver that is marked changed whenever a peer enrols or leaves
    /// the directory or its `connected` flag flips, so a consumer of
    /// [`Self::snapshot`] (the authority driver's link view) need not
    /// wait for its next poll. `None` when P2P is off.
    pub fn links_changed(&self) -> Option<tokio::sync::watch::Receiver<u64>> {
        Some(self.inner.as_ref()?.links.subscribe())
    }

    /// Install the callback used to re-read the registry when an unknown
    /// key connects. Without it a node that mounted before its peers
    /// rejects them until the next periodic refresh, which in practice
    /// means the gossip topic never forms on a cold start.
    pub fn set_refresher(&self, refresher: Refresher) {
        if let Some(inner) = self.inner.as_ref() {
            *inner.refresher.lock().unwrap() = Some(refresher);
        }
    }

    /// Plan 30 §M4: the open paths of this node's pooled connection to
    /// `node_id` (see `crate::paths`), without waiting.
    pub fn path_summary(&self, node_id: u64) -> Option<crate::paths::PathSummary> {
        let inner = self.inner.as_ref()?;
        let id = inner.peers.lock().unwrap().get(&node_id)?.addr.id;
        inner.p2p.path_summary_now(id)
    }

    /// How often this node closed a peer's live connections because its dial to
    /// the peer was stuck behind them. For tests.
    #[doc(hidden)]
    pub fn live_cuts(&self) -> usize {
        self.inner.as_ref().map_or(0, |inner| inner.p2p.live_cuts())
    }

    /// [`crate::endpoint::P2p::watch_pooled_connection`] for `node_id`.
    /// For tests.
    #[doc(hidden)]
    pub async fn watch_pooled_connection(
        &self,
        node_id: u64,
    ) -> Option<impl std::future::Future<Output = String> + Send + 'static> {
        let inner = self.inner.as_ref()?;
        let id = inner.peers.lock().unwrap().get(&node_id)?.addr.id;
        inner.p2p.watch_pooled_connection(id).await
    }

    /// The id of the connection pooled to `node_id`, to tell whether it
    /// was replaced. For tests.
    #[doc(hidden)]
    pub async fn pooled_connection_id(&self, node_id: u64) -> Option<usize> {
        let inner = self.inner.as_ref()?;
        let id = inner.peers.lock().unwrap().get(&node_id)?.addr.id;
        inner.p2p.pooled_connection_id(id).await
    }

    pub fn snapshot(&self) -> Vec<Peer> {
        let Some(inner) = self.inner.as_ref() else {
            return Vec::new();
        };
        let mut v: Vec<Peer> = inner.peers.lock().unwrap().values().cloned().collect();
        v.sort_by_key(|p| p.node_id);
        v
    }

    /// Is `peer` really this node? Either its node id is ours, or it was
    /// enrolled under our own endpoint key (several mounts sharing one
    /// node key, see the warning in [`Peers::refresh_registry`]). A dial
    /// to it can only fail with "connecting to ourself", so nothing that
    /// initiates traffic from the roster should pick it.
    pub fn is_self(&self, peer: &Peer) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return false;
        };
        peer.node_id == inner.node_id
            || peer.addr.id.as_bytes() == inner.p2p.secret_key().public().as_bytes()
    }

    /// [`Peers::is_self`] by node id: our own id, or a roster entry that
    /// shares our endpoint key.
    pub fn is_self_node(&self, node_id: u64) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return false;
        };
        if node_id == inner.node_id {
            return true;
        }
        let peer = inner.peers.lock().unwrap().get(&node_id).cloned();
        peer.is_some_and(|p| self.is_self(&p))
    }

    /// Whether `node_id` is a peer this node can dial (in the roster, not
    /// this node itself), without copying the roster.
    pub fn knows(&self, node_id: u64) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return false;
        };
        if node_id == inner.node_id {
            return false;
        }
        let peer = inner.peers.lock().unwrap().get(&node_id).cloned();
        peer.is_some_and(|p| !self.is_self(&p))
    }

    /// [`Peers::snapshot`] without entries that are really this node:
    /// the roster to initiate traffic from.
    pub fn remote_snapshot(&self) -> Vec<Peer> {
        let mut v = self.snapshot();
        v.retain(|p| !self.is_self(p));
        v
    }

    /// Best-effort gossip of an already-signed-capable payload (digests,
    /// segment hints). Failure is fine: peers will learn on the next
    /// snapshot or S3 poll.
    pub async fn gossip(&self, payload: Payload) -> Result<()> {
        let Some(inner) = self.inner.as_ref() else {
            anyhow::bail!("P2P disabled");
        };
        inner.p2p.broadcast(&payload).await
    }

    /// Fetch one content-addressed chunk from `node_id`. `None` means
    /// the peer declined (busy, miss, dirty); an error means the
    /// transport failed.
    ///
    /// `max_len` is the longest body the caller accepts (the file
    /// system's chunk size plus its envelope): a longer one is refused
    /// before it is allocated.
    pub async fn request_chunk(
        &self,
        node_id: u64,
        hash: &[u8; 32],
        max_len: u64,
    ) -> Result<std::result::Result<crate::endpoint::ChunkFetch, crate::message::ChunkDecline>>
    {
        self.request_chunk_with_timeout(node_id, hash, max_len, CHUNK_REQUEST_TIMEOUT)
            .await
    }

    async fn request_chunk_with_timeout(
        &self,
        node_id: u64,
        hash: &[u8; 32],
        max_len: u64,
        timeout: Duration,
    ) -> Result<std::result::Result<crate::endpoint::ChunkFetch, crate::message::ChunkDecline>>
    {
        let Some(inner) = self.inner.as_ref() else {
            anyhow::bail!("P2P disabled");
        };
        let addr = inner
            .peers
            .lock()
            .unwrap()
            .get(&node_id)
            .map(|p| p.addr.clone())
            .ok_or_else(|| anyhow::anyhow!("peer {node_id} has no endpoint"))?;
        // A chunk fetch is not link evidence. `Peer::connected`,
        // `last_seen` and `rtt_ms` feed the authority core (redirect
        // targets, promises, stream retry, backup selection), and a
        // transfer's timeout or stream error, or the time a body takes,
        // says nothing about whether the peer can be reached: only the
        // control exchanges write them. What a fetch does learn is the
        // selected path.
        match tokio::time::timeout(
            timeout,
            inner.p2p.request_chunk(addr.clone(), hash, max_len),
        )
        .await
        {
            Ok(Ok(Ok(fetch))) => {
                self.note_path(node_id, fetch.path);
                Ok(Ok(fetch))
            }
            Ok(Ok(Err(why))) => {
                // Soft miss: path still observed if the connection is live.
                let path = inner.p2p.path_kind(addr.id).await;
                self.note_path(node_id, path);
                Ok(Err(why))
            }
            Ok(Err(e)) => Err(e),
            Err(_) => anyhow::bail!("chunk request to {node_id} timed out"),
        }
    }

    /// Tell peers a segment is durable so they tail now instead of at
    /// their next poll. Failure is fine: the poll still happens. Plan 30
    /// §M7: a hint only; the segment itself reaches the holder's
    /// subscribers on their log streams.
    pub async fn announce_segment(&self, part: &str, seq: u64, epoch: u64) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let payload = Payload::SegmentPublished {
            part: part.to_string(),
            seq,
            epoch,
        };
        match inner.p2p.broadcast(&payload).await {
            Ok(()) => tracing::debug!(part, seq, epoch, "announced segment to peers"),
            Err(e) => {
                tracing::debug!(error = %e, part, seq, "segment announce failed; peers will poll")
            }
        }
    }

    /// Plan 30 §M7: subscribe to `node_id`'s log stream from `from` (see
    /// [`crate::P2p::open_log_stream`]).
    pub async fn subscribe_log(
        &self,
        node_id: u64,
        req_id: u64,
        from: u64,
        stamp: Option<crate::message::WireStamp>,
    ) -> Result<tokio::sync::mpsc::Receiver<crate::endpoint::LogEvent>> {
        let inner = self
            .inner
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("P2P is off"))?;
        let addr = self
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == node_id)
            .ok_or_else(|| anyhow::anyhow!("no address for node {node_id}"))?
            .addr;
        let started = std::time::Instant::now();
        let payload = Payload::LogSubscribe {
            part: "p0".to_string(),
            requester: inner.node_id,
            req_id,
            from,
            stamp,
        };
        let id = addr.id;
        let result = inner
            .p2p
            .open_log_stream(addr, Some(node_id), &payload)
            .await;
        match &result {
            // (No answer yet: that the stream opened does not say that this node has it.)
            Ok(_) => self.note_path(node_id, inner.p2p.path_kind(id).await),
            Err(_) => self.note_rtt(node_id, started, None, false, PathKind::Unknown),
        }
        result
    }

    pub async fn announce_condemned(&self, epoch: u64) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        if let Err(error) = inner
            .p2p
            .broadcast(&Payload::CondemnedPublished { epoch })
            .await
        {
            tracing::debug!(%error, epoch, "condemned announce failed; writers read S3");
        }
    }

    /// Ask whoever holds `part` to hand the lease over.
    ///
    /// `Some(accepted)` only when a holder said it flushed and released,
    /// so the caller should attempt its CAS immediately —
    /// `accepted.head_seq` is the highest sequence that flush shipped
    /// (plan 30 §M2 coverage rule: the caller must tail at least this
    /// far, not just run its ordinary claim-time tail, before treating
    /// any `completed` lookup as authoritative — see
    /// `node_runtime.rs`'s `SyncRequest::Acquire` arm). Everything else —
    /// no peers, no answer, a decline, a forged reply — returns `None`
    /// and leaves the caller on the S3 path.
    ///
    /// When `holder_id` is known, that peer is asked first.
    pub async fn request_lease(
        &self,
        part: &str,
        holder_id: Option<u64>,
    ) -> Option<HandoffAccepted> {
        let inner = self.inner.as_ref()?;
        let mut peers = self.snapshot();
        if peers.is_empty() {
            return None;
        }
        if let Some(id) = holder_id {
            peers.sort_by_key(|p| if p.node_id == id { 0u8 } else { 1 });
        }
        let payload = Payload::LeaseRequest {
            part: part.to_string(),
            requester: inner.node_id,
            epoch_applied: None,
        };
        for peer in peers {
            let started = Instant::now();
            let reply = tokio::time::timeout(
                REQUEST_TIMEOUT,
                inner
                    .p2p
                    .request_carried(peer.addr.clone(), Some(peer.node_id), &payload),
            )
            .await;
            match reply {
                Ok(Ok((body, carried))) => {
                    let path = inner.p2p.path_kind(peer.addr.id).await;
                    self.note_rtt(peer.node_id, started, carried, true, path);
                    if crate::interpret_reply(part, &body) == crate::RequestOutcome::ClaimNow {
                        tracing::info!(
                            part,
                            holder = peer.node_id,
                            took_ms = started.elapsed().as_millis(),
                            "peer handed the lease over"
                        );
                        let head_seq = match &body {
                            Payload::LeaseHandoff { head_seq, .. } => *head_seq,
                            _ => None,
                        };
                        return Some(HandoffAccepted { head_seq });
                    }
                }
                Ok(Err(e)) => {
                    tracing::debug!(error = %e, peer = peer.node_id, part, "lease request failed");
                    self.note_rtt(peer.node_id, started, None, false, PathKind::Unknown);
                }
                Err(_) => {
                    tracing::debug!(peer = peer.node_id, part, "lease request timed out");
                    self.note_rtt(peer.node_id, started, None, false, PathKind::Unknown);
                }
            }
        }
        None
    }

    /// `carried`: when the connection that carried the exchange was
    /// established.
    fn note_rtt(
        &self,
        node_id: u64,
        started: Instant,
        carried: Option<Instant>,
        ok: bool,
        path: PathKind,
    ) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        if let Some(p) = inner.peers.lock().unwrap().get_mut(&node_id) {
            if std::mem::replace(&mut p.connected, ok) != ok {
                inner.links_changed();
            }
            if !ok {
                p.up_since = None;
            } else {
                // An exchange begun before its connection was established
                // waited out the dial, and one begun while the link was
                // down is not the link's round trip either. That is every
                // such exchange, not only the one that finishes first:
                // requests made side by side wait out the same dial.
                let up_since = *p.up_since.get_or_insert_with(Instant::now);
                let took = started.elapsed();
                let dialled = carried.is_none_or(|at| started < at);
                if !took.is_zero() && !dialled && started >= up_since {
                    p.rtt_ms = Some(took.as_millis() as u64);
                }
                if path != PathKind::Unknown {
                    p.path = path;
                }
                p.last_seen = Some(Instant::now());
            }
        }
    }

    fn note_path(&self, node_id: u64, path: PathKind) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        if let Some(p) = inner.peers.lock().unwrap().get_mut(&node_id) {
            if path != PathKind::Unknown {
                p.path = path;
            }
        }
    }

    /// Reflect gossip membership in the peer directory so status/UI do
    /// not wait for an opportunistic lease/chunk RPC to flip `connected`.
    fn mark_neighbor(&self, endpoint: iroh::EndpointId, up: bool) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        {
            let mut gossip_up = inner.gossip_up.lock().unwrap();
            if up {
                gossip_up.insert(endpoint);
            } else {
                gossip_up.remove(&endpoint);
            }
        }
        let mut map = inner.peers.lock().unwrap();
        // (Of two records with one key, the newer is the node that runs.)
        let with_key = map.values_mut().filter(|p| p.addr.id == endpoint);
        if let Some(p) = with_key.max_by_key(|p| p.node_id) {
            if std::mem::replace(&mut p.connected, up) != up {
                inner.links_changed();
            }
            if up {
                p.last_seen = Some(Instant::now());
            }
        }
    }

    /// Ping every known peer in parallel so the UI gets fresh RTT and
    /// connected flags even when nothing else is talking over P2P.
    pub async fn probe_all(&self) {
        let ids: Vec<u64> = self.snapshot().into_iter().map(|p| p.node_id).collect();
        if ids.is_empty() {
            return;
        }
        let mut set = tokio::task::JoinSet::new();
        for id in ids {
            let this = self.clone();
            set.spawn(async move {
                let _ = this.ping_node(id).await;
            });
        }
        while set.join_next().await.is_some() {}
    }

    /// Plan 31 C8, `P2pMode::DialOnly`: refuse every inbound connection
    /// (`dial_only`), or accept them again. Outbound dials — forwards,
    /// chunk fetches, the log-stream subscription, gossip's own links —
    /// are unaffected: a QUIC connection this node dialed carries the
    /// replies both ways. The registry record still carries this node's
    /// key and address, because a peer's allowlist is built from it (a
    /// peer's dial to us is refused right after its handshake, so it
    /// learns at once that we are not reachable that way).
    pub fn set_dial_only(&self, dial_only: bool) {
        if let Some(inner) = self.inner.as_ref() {
            inner.p2p.set_accept_inbound(!dial_only);
        }
    }

    /// Plan 31 C8: a host suspension. Refuse every inbound connection and
    /// gossip's outbound dials, and close every open connection with a
    /// close frame, so each peer's pooled requests to this node fail now
    /// instead of at their timeouts and its gossip drops the neighbor.
    /// This node's own requests may still dial out: an op that arrives
    /// while suspended forwards to the holder like any non-holder's (a
    /// peer's reply travels back on the connection this node opened).
    /// Returns the connections closed.
    pub async fn quiesce(&self) -> usize {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        inner.p2p.set_accept_inbound(false);
        inner.p2p.set_gossip(false);
        inner.p2p.close_all("suspended").await
    }

    /// A node that hands its identity to a successor process says
    /// goodbye: every connection closed with a close frame and the
    /// endpoint closed ([`crate::endpoint::P2p::close_for_successor`]),
    /// so peers re-dial the successor at once instead of probing the
    /// dead incarnation. Nothing is sent or accepted afterwards. The
    /// caller bounds it. Returns the connections closed (0 with P2P
    /// disabled).
    pub async fn close_for_successor(&self) -> usize {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        inner.p2p.close_for_successor().await
    }

    /// Plan 31 C8: undo [`Self::quiesce`] (inbound stays refused when
    /// `dial_only`), tell iroh the network may have changed while this
    /// node was away, then re-dial every peer and re-form the gossip
    /// neighborhood, as a restarted node would.
    pub async fn unquiesce(&self, dial_only: bool) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        inner.p2p.set_gossip(true);
        inner.p2p.set_accept_inbound(!dial_only);
        inner.p2p.network_change().await;
        self.probe_all().await;
        for peer in self.remote_snapshot() {
            if let Err(error) = inner.p2p.rejoin(peer.addr.id).await {
                tracing::debug!(%error, node = peer.node_id, "gossip rejoin after a resume failed");
            }
        }
    }

    /// Plan 36 settled decision 20: the host's network changed (Android
    /// reports it only to Java code); iroh re-probes its paths.
    pub async fn network_change(&self) {
        if let Some(inner) = self.inner.as_ref() {
            inner.p2p.network_change().await;
        }
    }

    /// Every dial has been timing out for over twice the dial timeout;
    /// `false` with P2P disabled.
    pub fn dial_stalled(&self) -> bool {
        self.inner.as_ref().is_some_and(|i| i.p2p.dial_stalled())
    }

    /// `(accepts inbound, gossips)`; `(false, false)` when disabled.
    pub fn admission(&self) -> (bool, bool) {
        self.inner
            .as_ref()
            .map(|i| (i.p2p.accepts_inbound(), i.p2p.gossips()))
            .unwrap_or((false, false))
    }

    /// Send an arbitrary payload directly to a known peer address and
    /// wait for its reply, with the same RTT bound as
    /// [`Peers::request_lease`]. For requests that are not one of the
    /// built-in convenience methods (e.g. `DelegationRequest`).
    #[cfg(test)]
    async fn request_raw(&self, addr: EndpointAddr, payload: &Payload) -> Result<Payload> {
        self.request_at(addr, None, payload, REQUEST_TIMEOUT).await
    }

    /// A request to the node `to` ([`crate::message::write_request`]) at `addr`, answered
    /// within `timeout`.
    pub async fn request_at(
        &self,
        addr: EndpointAddr,
        to: Option<u64>,
        payload: &Payload,
        timeout: Duration,
    ) -> Result<Payload> {
        let Some(inner) = self.inner.as_ref() else {
            anyhow::bail!("P2P disabled");
        };
        let started = Instant::now();
        let request = inner.p2p.request_carried(addr.clone(), to, payload);
        match tokio::time::timeout(timeout, request).await {
            Ok(Ok((reply, carried))) => {
                if let Some(id) = to {
                    let path = inner.p2p.path_kind(addr.id).await;
                    self.note_rtt(id, started, carried, true, path);
                }
                Ok(reply)
            }
            Ok(Err(e)) => {
                if let Some(id) = to {
                    self.note_rtt(id, started, None, false, PathKind::Unknown);
                }
                Err(e)
            }
            Err(_) => {
                if let Some(id) = to {
                    self.note_rtt(id, started, None, false, PathKind::Unknown);
                }
                anyhow::bail!("request timed out")
            }
        }
    }

    /// What the chunk lanes have done, one counter per cause.
    pub fn lane_stats(&self) -> crate::endpoint::LaneStats {
        self.inner
            .as_ref()
            .map(|inner| inner.p2p.lane_stats())
            .unwrap_or_default()
    }

    /// How many chunk lanes to `node_id` are open.
    pub fn open_lanes(&self, node_id: u64) -> usize {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        let id = inner.peers.lock().unwrap().get(&node_id).map(|p| p.addr.id);
        id.map_or(0, |id| inner.p2p.open_lanes(id))
    }

    /// Whether an open QUIC connection to `node_id` is pooled right now
    /// (see [`crate::endpoint::P2p::connection_alive`]); `false` with P2P
    /// disabled, the node unknown, or a newer node with its key, whose connection it is.
    pub async fn connection_alive(&self, node_id: u64) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return false;
        };
        let id = {
            let map = inner.peers.lock().unwrap();
            let id = map.get(&node_id).map(|p| p.addr.id);
            id.filter(|id| {
                !map.values()
                    .any(|p| p.addr.id == *id && p.node_id > node_id)
            })
        };
        match id {
            Some(id) => inner.p2p.connection_alive(id).await,
            None => false,
        }
    }

    /// Direct request to a registry-known node id.
    pub async fn request_to_node(&self, node_id: u64, payload: &Payload) -> Result<Payload> {
        let addr = self
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == node_id)
            .ok_or_else(|| anyhow::anyhow!("no address for node {node_id}"))?
            .addr;
        self.request_at(addr, Some(node_id), payload, REQUEST_TIMEOUT)
            .await
    }

    /// [`Peers::request_to_node`] with a caller-chosen bound.
    pub async fn request_to_node_timeout(
        &self,
        node_id: u64,
        payload: &Payload,
        timeout: Duration,
    ) -> Result<Payload> {
        let addr = self
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == node_id)
            .ok_or_else(|| anyhow::anyhow!("no address for node {node_id}"))?
            .addr;
        self.request_at(addr, Some(node_id), payload, timeout).await
    }

    /// [`Self::request_to_node_timeout`] on the liveness lane
    /// ([`crate::endpoint::P2p::request_liveness`]): for the holder's
    /// heartbeat, sent from a thread with a runtime of its own. No RTT
    /// sample is taken (the directory's RTT is the pooled connection's).
    pub async fn request_to_node_liveness(
        &self,
        node_id: u64,
        payload: &Payload,
        timeout: Duration,
    ) -> Result<Payload> {
        let Some(inner) = self.inner.as_ref() else {
            anyhow::bail!("P2P disabled");
        };
        let addr = self
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == node_id)
            .ok_or_else(|| anyhow::anyhow!("no address for node {node_id}"))?
            .addr;
        match tokio::time::timeout(
            timeout,
            inner.p2p.request_liveness(addr, Some(node_id), payload),
        )
        .await
        {
            Ok(reply) => reply,
            Err(_) => anyhow::bail!("request timed out"),
        }
    }

    /// Registry node id enrolled under `pubkey_hex`, if any. Used to
    /// refuse gossip that claims to speak for a different node.
    pub fn node_id_for_key(&self, pubkey_hex: &str) -> Option<u64> {
        sender_node_id(self.inner.as_ref()?, pubkey_hex)
    }

    /// Liveness probe used by continuation epochs. Failure is a missing
    /// member, not a safety input on its own — the persisted promise is.
    pub async fn ping_node(&self, node_id: u64) -> bool {
        let inner = match self.inner.as_ref() {
            Some(i) => i,
            None => return false,
        };
        matches!(
            self.request_to_node(
                node_id,
                &Payload::Ping {
                    node_id: inner.node_id
                }
            )
            .await,
            Ok(Payload::Pong { .. })
        )
    }

    /// [`Self::ping_node`] asking the node to probe S3 (`PingS3`): `None`
    /// when it did not answer, `Some(s3_ok)` when it did.
    pub async fn ping_node_s3(&self, node_id: u64) -> Option<bool> {
        let inner = self.inner.as_ref()?;
        match self
            .request_to_node(
                node_id,
                &Payload::PingS3 {
                    node_id: inner.node_id,
                },
            )
            .await
        {
            Ok(Payload::Pong { s3_ok, .. }) => Some(s3_ok),
            _ => None,
        }
    }

    pub async fn announce_epoch_activate(&self, activation: &crate::EpochActivation) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let payload = Payload::EpochActivate {
            epoch_id: activation.epoch_id.clone(),
            members: activation.members.clone(),
            base: activation.base.clone(),
            carrier: activation.carrier,
            stale_below: activation.stale_below,
        };
        let _ = inner.p2p.broadcast(&payload).await;
        for p in self.snapshot() {
            let _ = self
                .request_at(p.addr, Some(p.node_id), &payload, REQUEST_TIMEOUT)
                .await;
        }
    }

    /// Serve inbound direct requests until shutdown.
    ///
    /// Uses iroh's [`Router`] so connections are dispatched **by ALPN**: a
    /// bare `endpoint.accept()` loop here would also swallow
    /// `iroh-gossip`'s connections and reject them, which silently kills
    /// the gossip mesh while leaving direct requests working.
    pub async fn serve<S: PeerService>(&self, service: Arc<S>) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        let lanes = BulkHandler {
            inner: inner.clone(),
            service: service.clone(),
        };
        let handler = DirectHandler {
            inner: inner.clone(),
            service,
        };
        let mut router = iroh::protocol::Router::builder(inner.p2p.endpoint().clone())
            .accept(ALPN, handler)
            .accept(
                iroh_gossip::ALPN,
                GossipHandler {
                    inner: inner.clone(),
                },
            );
        if inner.p2p.speaks_lanes() {
            router = router.accept(crate::message::BULK_ALPN, lanes);
        }
        for &alpn in crate::message::OLDER_ALPNS {
            router = router.accept(alpn, OlderVersion { alpn });
        }
        let router = router.spawn();
        // Hold the router for the daemon's lifetime; dropping it would
        // abort the accept loop.
        std::mem::forget(router);
        std::future::pending::<()>().await
    }
}

/// How long a gossip connection from a key not enrolled here is watched
/// for the key's enrolment ([`GossipHandler`]): a few of the engine's
/// registry polls (5 s), or a miss on our ALPN, enrol a peer that just
/// mounted well within it.
const GOSSIP_ADMISSION_WAIT: Duration = Duration::from_secs(60);

/// iroh-gossip's connections, handed to gossip at once: gossip does its
/// own admission (a message from an unenrolled author is dropped in
/// [`run_gossip`]). An enrolled peer's connection is also tracked, like
/// one on our ALPN ([`handle_conn`]): a peer that mounted after this
/// node's last registry read dials gossip before anything else, and that
/// connection, untracked, outlived its incarnation's eviction. Such a
/// key is not on the allowlist yet; its connection is tracked once a
/// registry read enrols it ([`GOSSIP_ADMISSION_WAIT`]). Gossip neither
/// waits for that read nor asks for it: a miss here would arm the
/// allowlist's refresh cooldown, and the peer's own dial on our ALPN,
/// right behind, would then be rejected unread (`lock-grant-dead-
/// generation`: `b` could not reach the delegate `c`, its write went to
/// the root, which recalled the delegation).
struct GossipHandler {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for GossipHandler {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GossipHandler")
    }
}

impl iroh::protocol::ProtocolHandler for GossipHandler {
    async fn accept(
        &self,
        conn: iroh::endpoint::Connection,
    ) -> std::result::Result<(), iroh::protocol::AcceptError> {
        let hex = crate::identity::hex32(conn.remote_id().as_bytes());
        if self.inner.p2p.is_allowed(&hex) {
            self.inner.p2p.admitted(&conn);
        } else {
            let (inner, weak) = (self.inner.clone(), conn.weak_handle());
            tokio::spawn(async move {
                let deadline = Instant::now() + GOSSIP_ADMISSION_WAIT;
                while Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    let Some(conn) = weak.upgrade() else {
                        return;
                    };
                    if conn.close_reason().is_some() {
                        return;
                    }
                    if inner.p2p.is_allowed(&hex) {
                        inner.p2p.admitted(&conn);
                        return;
                    }
                }
            });
        }
        iroh::protocol::ProtocolHandler::accept(self.inner.p2p.gossip(), conn).await
    }

    async fn shutdown(&self) {
        iroh::protocol::ProtocolHandler::shutdown(self.inner.p2p.gossip()).await
    }
}

/// An earlier version of our ALPN (`message::OLDER_ALPNS`): refuse the
/// connection with a reason naming this node's version, and log the
/// mismatch by name (rate-limited per peer).
#[derive(Debug)]
struct OlderVersion {
    alpn: &'static [u8],
}

impl iroh::protocol::ProtocolHandler for OlderVersion {
    fn accept(
        &self,
        conn: iroh::endpoint::Connection,
    ) -> impl std::future::Future<Output = std::result::Result<(), iroh::protocol::AcceptError>> + Send
    {
        let peer = conn.remote_id();
        if crate::endpoint::version_log_due(&peer) {
            crate::endpoint::log_version_mismatch(&peer, Some(self.alpn), true);
        }
        conn.close(
            iroh::endpoint::VarInt::from_u32(crate::endpoint::VERSION_MISMATCH),
            &crate::endpoint::version_reason(),
        );
        std::future::ready(Ok(()))
    }
}

/// Handles our own ALPN: verify, dispatch, reply.
struct DirectHandler<S: PeerService> {
    inner: Arc<Inner>,
    service: Arc<S>,
}

// `ProtocolHandler` requires `Debug`; neither the endpoint nor the
// service is usefully printable, so keep it minimal.
impl<S: PeerService> std::fmt::Debug for DirectHandler<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DirectHandler")
    }
}

impl<S: PeerService> iroh::protocol::ProtocolHandler for DirectHandler<S> {
    fn accept(
        &self,
        conn: iroh::endpoint::Connection,
    ) -> impl std::future::Future<Output = std::result::Result<(), iroh::protocol::AcceptError>> + Send
    {
        let inner = self.inner.clone();
        let service = self.service.clone();
        async move {
            if let Err(e) = handle_conn(&inner, &service, conn).await {
                tracing::debug!(error = %e, "peer connection ended with an error");
            }
            Ok(())
        }
    }
}

/// Handles the chunk lanes' ALPN ([`crate::message::BULK_ALPN`]): it serves
/// chunk requests and pings and refuses everything else, so a lane is only
/// ever what it is for. Authorised as the control handler is, with
/// `is_allowed` (never `check`, so a lane cannot arm the allowlist's
/// refresh cooldown, nor ask the registry to be re-read), at accept, per
/// stream and again after the permit wait.
struct BulkHandler<S: PeerService> {
    inner: Arc<Inner>,
    service: Arc<S>,
}

impl<S: PeerService> std::fmt::Debug for BulkHandler<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BulkHandler")
    }
}

impl<S: PeerService> iroh::protocol::ProtocolHandler for BulkHandler<S> {
    fn accept(
        &self,
        conn: iroh::endpoint::Connection,
    ) -> impl std::future::Future<Output = std::result::Result<(), iroh::protocol::AcceptError>> + Send
    {
        let inner = self.inner.clone();
        let service = self.service.clone();
        async move {
            handle_lane(&inner, &service, conn).await;
            Ok(())
        }
    }
}

/// Serve one inbound chunk lane until the peer goes away.
async fn handle_lane<S: PeerService>(
    inner: &Arc<Inner>,
    service: &Arc<S>,
    conn: iroh::endpoint::Connection,
) {
    let hex = crate::identity::hex32(conn.remote_id().as_bytes());
    let refuse = |conn: &iroh::endpoint::Connection| {
        tracing::warn!(peer = %hex, "closing a chunk lane whose key is not on the registry allowlist");
        conn.close(1u32.into(), b"not allowed");
    };
    if !inner.p2p.is_allowed(&hex) {
        refuse(&conn);
        return;
    }
    // Tracked for eviction (the handshake hook passed it over if the key
    // was not enrolled then), with no restart suspicion: that is the control
    // connection's.
    inner.p2p.admitted_bulk(&conn);
    let _registered = register_inbound(inner, InboundKind::Lane, &hex, &conn);
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_STREAMS));
    loop {
        let (send, recv) = match conn.accept_bi().await {
            Ok(pair) => pair,
            Err(_) => return,
        };
        if !inner.p2p.is_allowed(&hex) {
            refuse(&conn);
            return;
        }
        let Ok(permit) = slots.clone().acquire_owned().await else {
            return;
        };
        if !inner.p2p.is_allowed(&hex) {
            refuse(&conn);
            return;
        }
        let (service, hex, conn) = (service.clone(), hex.clone(), conn.clone());
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = handle_lane_stream(service.as_ref(), &hex, &conn, send, recv).await {
                tracing::debug!(peer = %hex, error = %e, "chunk lane stream ended with an error");
            }
        });
    }
}

/// One stream of a chunk lane: a chunk request or a ping. Anything else is
/// a peer using the lane for what it is not for, and closes the connection
/// without reaching the service. An allow-list, not a deny-list: a payload
/// added tomorrow is refused here until someone decides otherwise.
async fn handle_lane_stream<S: PeerService>(
    service: &S,
    hex: &str,
    conn: &iroh::endpoint::Connection,
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
) -> Result<()> {
    let payload = tokio::time::timeout(
        INBOUND_READ_TIMEOUT,
        read_request(&mut recv, service.node_id()),
    )
    .await
    .map_err(|_| anyhow::anyhow!("inbound stream idle past the read deadline"))??;
    let Some(payload) = payload else {
        return write_payload(&mut send, &Payload::NotThisNode).await;
    };
    match payload {
        Payload::ChunkRequest { hash } => serve_chunk_stream(service, hex, hash, &mut send).await,
        Payload::Ping { .. } => {
            let pong = Payload::Pong {
                node_id: service.node_id(),
                s3_ok: false,
            };
            write_payload(&mut send, &pong).await?;
            let _ = send.finish();
            Ok(())
        }
        _ => {
            tracing::warn!(peer = %hex, "closing a chunk lane that carried another request");
            conn.close(
                LANE_MISUSED.into(),
                b"chunk lane: chunk requests and pings only",
            );
            Ok(())
        }
    }
}

/// Open one gossip message: the bare signed envelope, decoded and verified.
/// Gossip has no unsigned form and no fallback to the stream framing: a
/// bare `Payload`, a stream frame and a tampered envelope are all refused.
/// Gossip carries whole messages, so the length prefix used for stream
/// framing is not present here.
fn open_gossip(content: &[u8]) -> Result<(iroh::PublicKey, Payload)> {
    Signed::decode(content)?.verify()
}

/// Consume gossip events, dispatching verified `SegmentPublished` hints
/// to the service. Returns when the topic ends.
///
/// Unsigned, forged, or unauthorized messages are dropped: gossip is
/// forwarded by third parties, so the sender of a datagram is not
/// necessarily its author.
pub async fn run_gossip<S: PeerService>(
    peers: Peers,
    mut rx: iroh_gossip::api::GossipReceiver,
    service: Arc<S>,
) {
    use futures_lite::StreamExt;
    let Some(inner) = peers.inner.clone() else {
        return;
    };
    tracing::info!("gossip receive loop started");
    while let Some(event) = rx.next().await {
        let Ok(event) = event else {
            tracing::warn!("gossip event stream error; continuing");
            continue;
        };
        let msg = match event {
            iroh_gossip::api::Event::NeighborUp(endpoint) => {
                let (node_id, peer) = gossip_peer_label(&peers, endpoint);
                tracing::info!(%endpoint, ?node_id, %peer, "gossip neighbor joined");
                peers.mark_neighbor(endpoint, true);
                if let Some(id) = node_id {
                    let peers = peers.clone();
                    tokio::spawn(async move {
                        let _ = peers.ping_node(id).await;
                    });
                }
                continue;
            }
            iroh_gossip::api::Event::NeighborDown(endpoint) => {
                let (node_id, peer) = gossip_peer_label(&peers, endpoint);
                tracing::info!(%endpoint, ?node_id, %peer, "gossip neighbor left or lost");
                peers.mark_neighbor(endpoint, false);
                continue;
            }
            iroh_gossip::api::Event::Lagged => {
                tracing::warn!("gossip receiver lagged; some messages were missed");
                continue;
            }
            iroh_gossip::api::Event::Received(msg) => msg,
        };
        let Ok((author, payload)) = open_gossip(&msg.content) else {
            tracing::debug!(
                bytes = msg.content.len(),
                "dropping an undecodable or badly signed gossip message"
            );
            continue;
        };
        let hex = crate::identity::hex32(author.as_bytes());
        if inner.p2p.check(&hex) == Decision::Refresh {
            let refresher = inner.refresher.lock().unwrap().clone();
            if let Some(refresh) = refresher {
                refresh().await;
            }
        }
        if inner.p2p.check(&hex) != Decision::Accept {
            tracing::debug!(peer = %hex, "dropping gossip from an unenrolled key");
            continue;
        }
        match &payload {
            Payload::SegmentPublished { part, seq, epoch } => {
                service.segment_published(part, *seq, *epoch);
            }
            Payload::MutateRequest {
                part,
                requester,
                req_id,
                epoch_seen,
                op,
                rid,
                acked_through,
                deps,
                pending,
                proven_under,
                applied,
                lock_tag,
                settle,
                routed_gen,
                touched_gen,
                inbox_ever,
                echo,
                df,
            } => {
                // The request carries `rid`/`acked_through`, which mutate
                // per-requester exactly-once dedup state: an enrolled peer
                // must not speak for another node's `requester`.
                if !peers
                    .node_id_for_key(&hex)
                    .is_some_and(|id| id == *requester)
                {
                    tracing::warn!(peer = %hex, requester, "dropping a gossip mutate claiming another node");
                } else {
                    // Don't head-of-line-block gossip behind one mutate:
                    // the reply is discarded here, so run it off the
                    // receive loop.
                    let service = service.clone();
                    let (requester, req_id, epoch_seen, rid, acked_through, applied, settle) = (
                        *requester,
                        *req_id,
                        *epoch_seen,
                        *rid,
                        *acked_through,
                        *applied,
                        *settle,
                    );
                    let (routed_gen, touched_gen, inbox_ever, echo) =
                        (*routed_gen, *touched_gen, *inbox_ever, *echo);
                    let proven_under = *proven_under;
                    let df = df.clone();
                    let (part, op, deps, pending, lock_tag) = (
                        part.clone(),
                        op.clone(),
                        deps.clone(),
                        pending.clone(),
                        lock_tag.clone(),
                    );
                    tokio::spawn(async move {
                        let _ = service
                            .mutate_requested(
                                part,
                                requester,
                                req_id,
                                epoch_seen,
                                op,
                                rid,
                                acked_through,
                                deps,
                                pending,
                                proven_under,
                                applied,
                                lock_tag,
                                settle,
                                routed_gen,
                                touched_gen,
                                inbox_ever,
                                echo,
                                df,
                            )
                            .await;
                    });
                }
            }
            Payload::LeaseOffer { part, epoch } => {
                service.lease_offered(part.clone(), *epoch);
            }
            Payload::PeerRtts { node_id, rtts } => {
                // Placement input: an enrolled peer must not publish RTTs
                // as if they were another node's measurements.
                if peers.node_id_for_key(&hex).is_some_and(|id| id == *node_id) {
                    service.peer_rtts(*node_id, rtts.clone());
                } else {
                    tracing::debug!(peer = %hex, node_id, "dropping peer-rtts claiming another node");
                }
            }
            Payload::CondemnedPublished { epoch } => {
                tracing::debug!(epoch, "GC condemned pointer was published");
                service.condemned_published(*epoch);
            }
            Payload::CacheDigest {
                node_id,
                generation,
                bits,
                nbits,
                k,
                n,
                bucket,
                buckets,
            } => {
                // A digest is keyed by node id in the receiver's per-node
                // map (up to 4 MiB per entry in bloom mode): an enrolled
                // peer must not impersonate another node's digest, nor
                // fabricate distinct node ids to grow that map.
                if peers.node_id_for_key(&hex).is_some_and(|id| id == *node_id) {
                    service.cache_digest(crate::endpoint::DigestSnapshot {
                        node_id: *node_id,
                        generation: *generation,
                        bits: bits.clone(),
                        nbits: *nbits,
                        k: *k,
                        n: *n,
                        bucket: *bucket,
                        buckets: *buckets,
                    });
                } else {
                    tracing::debug!(peer = %hex, node_id, "dropping a cache digest claiming another node");
                }
            }
            Payload::CacheDigestDelta {
                node_id,
                generation,
                adds,
                buckets,
            } => {
                if peers.node_id_for_key(&hex).is_some_and(|id| id == *node_id) {
                    service.cache_digest_delta(crate::endpoint::DigestDelta {
                        node_id: *node_id,
                        generation: *generation,
                        adds: adds.clone(),
                        buckets: *buckets,
                    });
                } else {
                    tracing::debug!(peer = %hex, node_id, "dropping a cache digest delta claiming another node");
                }
            }
            Payload::CacheSummary { node_id, summary } => {
                // Exact mirrors are only worth anything if a summary
                // speaks for its real author: an enrolled peer must not
                // be able to rewrite another node's advertised set.
                if peers.node_id_for_key(&hex).is_some_and(|id| id == *node_id) {
                    service.cache_summary(*node_id, *summary);
                }
            }
            Payload::CacheSetDelta { node_id, delta } => {
                if peers.node_id_for_key(&hex).is_some_and(|id| id == *node_id) {
                    service.cache_set_delta(*node_id, delta.clone());
                }
            }
            Payload::EpochActivate {
                epoch_id,
                members,
                base,
                carrier,
                stale_below,
            } => {
                service.epoch_activated(crate::EpochActivation {
                    epoch_id: epoch_id.clone(),
                    members: members.clone(),
                    base: base.clone(),
                    carrier: *carrier,
                    stale_below: *stale_below,
                });
            }
            _ => {}
        }
    }
    tracing::info!("gossip receive loop ended");
}

/// Resolve a gossip endpoint to `(node_id, short pubkey hex)` when the
/// registry has already enrolled it; otherwise `node_id` is `None`.
fn gossip_peer_label(peers: &Peers, endpoint: iroh::EndpointId) -> (Option<u64>, String) {
    let hex = crate::identity::hex32(endpoint.as_bytes());
    let short = hex.get(..12).unwrap_or(hex.as_str()).to_string();
    let node_id = peers
        .snapshot()
        .into_iter()
        .find(|p| p.addr.id == endpoint)
        .map(|p| p.node_id);
    (node_id, short)
}

/// Serve one inbound connection: enforce the allowlist, then answer
/// frames until the peer goes away.
async fn handle_conn<S: PeerService>(
    inner: &Arc<Inner>,
    service: &Arc<S>,
    conn: iroh::endpoint::Connection,
) -> Result<()> {
    let remote = conn.remote_id();
    let hex = crate::identity::hex32(remote.as_bytes());
    // Accept-time authorization: the key must be enrolled in the
    // registry, which requires bucket write. A miss re-reads the registry
    // once (rate-limited) before rejecting, because a peer that mounted
    // after us is legitimately absent from our cached view — on a cold
    // start that is the common case, not the exception.
    if inner.p2p.check(&hex) == Decision::Refresh {
        let refresher = inner.refresher.lock().unwrap().clone();
        if let Some(refresh) = refresher {
            refresh().await;
        }
    }
    if inner.p2p.check(&hex) != Decision::Accept {
        tracing::warn!(peer = %hex, "rejecting peer: not in the registry allowlist");
        conn.close(1u32.into(), b"not allowed");
        return Ok(());
    }
    // Tracked for eviction: the handshake hook passed it over if the key
    // was not enrolled then (`P2p::admitted`).
    inner.p2p.admitted(&conn);
    let _registered = register_inbound(inner, InboundKind::Control, &hex, &conn);
    // Streams run concurrently rather than one-at-a-time. A chunk
    // request costs a disk read plus a multi-megabyte transfer, so
    // serializing behind `accept_bi` would both stall unrelated requests
    // and make the cooperative cache's serving budget (`cli::coop`)
    // unreachable — it could never see more than one serve in flight.
    // The semaphore keeps the resulting concurrency bounded per peer.
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_STREAMS));
    let mut full_warned: Option<std::time::Instant> = None;
    loop {
        let (send, recv) = match conn.accept_bi().await {
            Ok(pair) => pair,
            // Normal close.
            Err(_) => return Ok(()),
        };
        // The allowlist is re-checked on every stream, not only at accept:
        // the registry is the trust root and `set_allowed` replaces the
        // list, but an open connection outlives its key's removal. With no
        // signature on a frame, "enrolled" is what the connection's key
        // proves, so a revoked key must stop being served at its next
        // stream, whatever connection it arrives on (inbound or pooled,
        // tracked or not). One hash lookup; a miss closes the connection.
        // It is checked again once a stream permit is held, and before
        // every frame of a log subscription ([`serve_log_stream`]); a
        // handler already running finishes.
        if !inner.p2p.is_allowed(&hex) {
            tracing::warn!(peer = %hex, "closing a connection whose key left the registry allowlist");
            conn.close(1u32.into(), b"not allowed");
            return Ok(());
        }
        let waiting = std::time::Instant::now();
        let Ok(permit) = slots.clone().acquire_owned().await else {
            return Ok(());
        };
        // Again after the wait: the registry may have dropped the key
        // while this stream queued for a permit.
        if !inner.p2p.is_allowed(&hex) {
            tracing::warn!(peer = %hex, "closing a connection whose key left the registry allowlist");
            conn.close(1u32.into(), b"not allowed");
            return Ok(());
        }
        // Every permit held: nothing more from this peer is served until
        // one frees, its renewals and heartbeats included. Said once in a
        // while, not per stream.
        let waited = waiting.elapsed();
        if waited >= Duration::from_secs(1)
            && full_warned.is_none_or(|at| at.elapsed() >= Duration::from_secs(10))
        {
            full_warned = Some(std::time::Instant::now());
            tracing::warn!(
                peer = %hex,
                waited_ms = waited.as_millis() as u64,
                limit = MAX_CONCURRENT_STREAMS,
                "a peer's requests waited for a free stream slot: its earlier ones are all \
                 still being handled"
            );
        }
        let inner = inner.clone();
        let service = service.clone();
        let hex = hex.clone();
        let accepted = std::time::Instant::now();
        tokio::spawn(async move {
            let _permit = permit;
            tracing::trace!(
                target: "constellation_net::serve",
                spawn_us = accepted.elapsed().as_micros() as u64,
                "stream accepted"
            );
            let r = handle_stream(&inner, service.as_ref(), &hex, send, recv).await;
            if let Err(e) = r {
                tracing::debug!(peer = %hex, error = %e, "peer stream ended with an error");
            }
        });
    }
}

/// Which of a key's inbound connection sets a connection counts against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InboundKind {
    Control,
    Lane,
}

impl InboundKind {
    fn map(self, inner: &Inner) -> &Mutex<HashMap<String, Vec<iroh::endpoint::Connection>>> {
        match self {
            Self::Control => &inner.inbound,
            Self::Lane => &inner.inbound_lanes,
        }
    }

    fn cap(self) -> usize {
        match self {
            Self::Control => MAX_INBOUND_CONNS_PER_KEY,
            Self::Lane => MAX_INBOUND_LANES_PER_KEY,
        }
    }
}

/// Count `conn` against its key's cap (`kind`), closing the oldest ones
/// past it. The entry leaves the map when the guard drops (the connection
/// ended, however it did).
fn register_inbound(
    inner: &Arc<Inner>,
    kind: InboundKind,
    hex: &str,
    conn: &iroh::endpoint::Connection,
) -> InboundRegistration {
    let evicted = {
        let mut map = kind.map(inner).lock().unwrap();
        let list = map.entry(hex.to_string()).or_default();
        list.retain(|c| c.close_reason().is_none());
        list.push(conn.clone());
        let excess = list.len().saturating_sub(kind.cap());
        list.drain(..excess).collect::<Vec<_>>()
    };
    for old in evicted {
        tracing::warn!(peer = %hex, ?kind, "closing the oldest connection of a key past its connection cap");
        old.close(TOO_MANY_CONNECTIONS.into(), b"too many connections");
    }
    InboundRegistration {
        inner: Arc::downgrade(inner),
        kind,
        hex: hex.to_string(),
        id: conn.stable_id(),
    }
}

struct InboundRegistration {
    inner: std::sync::Weak<Inner>,
    kind: InboundKind,
    hex: String,
    id: usize,
}

impl Drop for InboundRegistration {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        let mut map = self.kind.map(&inner).lock().unwrap();
        if let Some(list) = map.get_mut(&self.hex) {
            list.retain(|c| c.stable_id() != self.id);
            if list.is_empty() {
                map.remove(&self.hex);
            }
        }
    }
}

/// Registry node id enrolled under the pubkey of the connection a stream
/// arrived on, if any. A direct-stream frame carries no signature: its
/// author is the connection's peer, whose key the TLS handshake proved
/// (see `handle_stream`), so this is that peer's node id: arms whose
/// payload names a node on whose behalf it claims to act compare against
/// it, so an enrolled peer cannot speak for another node.
fn sender_node_id(inner: &Inner, hex: &str) -> Option<u64> {
    if let Some(id) = inner.ids.lock().unwrap().get(&hex.to_ascii_lowercase()) {
        return Some(*id);
    }
    // Before the first registry read, or for a node whose own record
    // has not landed yet.
    inner
        .p2p
        .pubkey_hex()
        .eq_ignore_ascii_case(hex)
        .then_some(inner.node_id)
}

/// The node a request claims to come from, for every payload that names
/// one (`requester`, `from`, `holder`, `root`, `owner`, `proposer`,
/// `node_id`). Every constructor of these fills the field with the
/// sending node's own id — `Ping`'s is the exception (the pool's probe
/// sends 0) and so is not listed — so a mismatch with the authenticated
/// sender is a forgery, whatever the handler would do with it: a
/// `BackupAppend` from a "holder" that is not the holder, a `LockRecall`
/// from an "owner" that owns nothing, a `ReleaseRequest` from a "root".
/// Checked once in [`handle_stream`], where the sender's identity lives,
/// rather than handler by handler.
fn claimed_node_id(payload: &Payload) -> Option<u64> {
    use Payload::*;
    Some(match payload {
        LogSubscribe { requester, .. }
        | LeaseRequest { requester, .. }
        | MutateRequest { requester, .. }
        | ReadIndex { requester, .. }
        | PromiseRequest { requester, .. }
        | LeaseProbe { requester, .. }
        | LockRequest { requester, .. }
        | LockTest { requester, .. }
        | ChunkHandoff { requester, .. }
        | SnapshotBatchRequest { requester, .. } => *requester,
        ChunksDurable { from, .. }
        | DelegateStream { from, .. }
        | DelegateStreamAck { from, .. }
        | DelegateStreamResume { from, .. }
        | DelegRenew { from, .. }
        | DelegRenewOffCore { from, .. }
        | DelegRenewed { from, .. }
        | DelegBackupAppend { from, .. }
        | StreamAhead { from, .. }
        | StreamAheadAck { from, .. }
        | StreamAheadRefused { from, .. }
        | LockGranted { from, .. }
        | LockCancel { from, .. }
        | LockReleased { from, .. }
        | LockRenew { from, .. }
        | LockMirror { from, .. } => *from,
        ReleaseRequest { root, .. } | DelegSeal { root, .. } | ReadVoidGen { root, .. } => *root,
        SealTail { claimant, .. } => *claimant,
        // `BackupAppend::from` is a journal seq; `holder` is the sender.
        ReadRecall { holder, .. }
        | BackupAppend { holder, .. }
        | BackupHold { holder, .. }
        | HolderAlive { holder, .. } => *holder,
        LockRecall { owner, .. } => *owner,
        EpochPropose { proposer, .. } | EpochAbort { proposer, .. } => *proposer,
        PeerRtts { node_id, .. } => *node_id,
        _ => return None,
    })
}

/// One request/response exchange on its own bidirectional stream.
///
/// Errors here are scoped to the stream: a malformed or unauthorized
/// frame drops that exchange and leaves the connection serving.
async fn handle_stream<S: PeerService>(
    inner: &Arc<Inner>,
    service: &S,
    hex: &str,
    mut send: iroh::endpoint::SendStream,
    mut recv: iroh::endpoint::RecvStream,
) -> Result<()> {
    let t0 = std::time::Instant::now();
    // Bound the wait for the request frame so a peer that opens a stream
    // and then sends nothing cannot pin one of this connection's stream
    // permits (see [`INBOUND_READ_TIMEOUT`]).
    let payload =
        tokio::time::timeout(INBOUND_READ_TIMEOUT, read_request(&mut recv, inner.node_id))
            .await
            .map_err(|_| anyhow::anyhow!("inbound stream idle past the read deadline"))??;
    let Some(payload) = payload else {
        tracing::debug!(peer = %hex, "a request for another node, whose P2P key this one has");
        return write_payload(&mut send, &Payload::NotThisNode).await;
    };
    let read_us = t0.elapsed().as_micros() as u64;
    // The frame is unsigned: its origin is the connection's key (`hex`),
    // proved by the TLS 1.3 raw-public-key handshake, which also protects
    // the stream's integrity, and `handle_conn` re-checked it against the
    // allowlist for this stream. Early data is permitted by iroh's TLS
    // config but never sent by us (clippy forbids `into_0rtt`), so a peer
    // that sent it would only replay itself.
    // The node the payload claims to be must be the node enrolled under
    // that key: an enrolled peer cannot act on another node's behalf.
    if let Some(claimed) = claimed_node_id(&payload) {
        let sender = sender_node_id(inner, hex);
        if sender != Some(claimed) {
            tracing::warn!(
                peer = %hex,
                claimed,
                ?sender,
                "dropping a request that names a node other than its sender"
            );
            return Ok(());
        }
    }
    let kind = match &payload {
        Payload::MutateRequest { .. } => "mutate",
        Payload::BackupAppend { .. } => "append",
        Payload::StreamAhead { .. } => "ahead",
        _ => "other",
    };
    // A handler whose requester gave up (its request timed out, or it
    // went away: the peer stops the stream) ends here, and frees its
    // stream permit. Handlers that wait for this node's core (a backup
    // append parked on its deps, a forwarded op waiting to be durable) held
    // their permits past their requesters' timeouts, every retry took one
    // more, and once the connection's [`MAX_CONCURRENT_STREAMS`] were held
    // nothing more from that peer was accepted — its renewals, heartbeats
    // and stream batches included (`stress-ng-fs-nodes`: inbound streams
    // waited 44 s and 99 s for a permit between two delegates that back
    // each other, and both stalled).
    let stopped = send.stopped();
    let handled = async {
        Ok::<_, anyhow::Error>(Some(match payload {
            Payload::SegmentPublished { part, seq, epoch } => {
                service.segment_published(&part, seq, epoch);
                None
            }
            Payload::LogSubscribe {
                requester,
                req_id,
                from,
                stamp,
                ..
            } => {
                serve_log_stream(
                    inner,
                    service,
                    hex,
                    (requester, req_id, from),
                    stamp,
                    &mut send,
                )
                .await?;
                let _ = send.finish();
                return Ok(None);
            }
            Payload::CondemnedPublished { .. } => None,
            Payload::LeaseRequest {
                part,
                requester,
                epoch_applied,
            } => Some(
                service
                    .lease_requested(part, requester, epoch_applied)
                    .await,
            ),
            Payload::MutateRequest {
                part,
                requester,
                req_id,
                epoch_seen,
                op,
                rid,
                acked_through,
                deps,
                pending,
                proven_under,
                applied,
                lock_tag,
                settle,
                routed_gen,
                touched_gen,
                inbox_ever,
                echo,
                df,
            } => {
                // The request carries `rid`/`acked_through`, which mutate
                // per-requester exactly-once dedup state: only the node that
                // actually sent it may name itself as `requester`, never a
                // peer on another node's behalf.
                if sender_node_id(inner, hex) == Some(requester) {
                    Some(
                        service
                            .mutate_requested(
                                part,
                                requester,
                                req_id,
                                epoch_seen,
                                op,
                                rid,
                                acked_through,
                                deps,
                                pending,
                                proven_under,
                                applied,
                                lock_tag,
                                settle,
                                routed_gen,
                                touched_gen,
                                inbox_ever,
                                echo,
                                df,
                            )
                            .await,
                    )
                } else {
                    tracing::warn!(peer = %hex, requester, "dropping a mutate request not sent by its requester");
                    None
                }
            }
            Payload::SnapshotBatchRequest {
                requester,
                req_id,
                rid,
                items,
            } => Some(
                service
                    .snapshot_batch_requested(requester, req_id, rid, items)
                    .await,
            ),
            Payload::ChunksDurable {
                from,
                hashes,
                proven_under,
            } => {
                // Only the node that forwarded the chunks as pending speaks
                // for them, never a peer on its behalf.
                if sender_node_id(inner, hex) == Some(from) {
                    service.chunks_durable(from, hashes, proven_under).await;
                } else {
                    tracing::warn!(peer = %hex, from, "dropping a chunks-durable report not sent by its node");
                }
                Some(Payload::Ok { req_id: 0 })
            }
            // One way, like `LockGranted` below: queued for the core and
            // answered `Ok` at once; the core answers with its own
            // one-way message. Waiting here for the core held a stream
            // permit per batch and renewal for as long as the root's core
            // was behind, and an answer later than the requester's
            // timeout was lost (`stress-ng-fs-nodes`: a delegate re-sent
            // a batch the root already had for minutes).
            Payload::DelegateStream {
                from,
                req_id,
                gen,
                round,
                txs,
                leaving,
                leaving_barriers,
                released,
                stamp,
                proven_under,
            } => {
                service.delegate_stream(
                    from,
                    req_id,
                    gen,
                    round,
                    txs,
                    leaving,
                    leaving_barriers,
                    released,
                    stamp,
                    proven_under,
                );
                Some(Payload::Ok { req_id })
            }
            Payload::DelegateStreamAck {
                from,
                req_id,
                gen,
                round,
                through,
                committed,
                refused,
                archive_bound,
                committed_on_group,
            } => {
                service.delegate_stream_acked(
                    from,
                    req_id,
                    gen,
                    round,
                    through,
                    committed,
                    refused,
                    archive_bound,
                    committed_on_group,
                );
                Some(Payload::Ok { req_id })
            }
            Payload::DelegateStreamResume { from, gen } => {
                service.delegate_stream_resume(from, gen);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::DelegRenew {
                from,
                req_id,
                gen,
                round,
                backup,
                stream_head,
                stream_head_at,
                first,
                stamp,
            } => Some(
                service
                    .deleg_renew(
                        from,
                        req_id,
                        gen,
                        round,
                        backup,
                        stream_head,
                        stream_head_at,
                        first,
                        stamp,
                    )
                    .await
                    .unwrap_or(Payload::Ok { req_id }),
            ),
            Payload::DelegRenewOffCore {
                from,
                req_id,
                gen,
                round,
            } => Some(
                service
                    .deleg_renew_off_core(from, req_id, gen, round)
                    .await
                    .unwrap_or(Payload::Ok { req_id }),
            ),
            Payload::DelegRenewed {
                from,
                req_id,
                gen,
                round,
                ttl_ms,
                locks,
                lock_grace_ms,
                lock_floor,
                lock_cut_at,
                lock_cut,
                lock_barrier,
                lock_carry,
                sent_at,
                ends,
            } => {
                service.deleg_renewed(
                    from,
                    req_id,
                    gen,
                    round,
                    ttl_ms,
                    locks,
                    lock_grace_ms,
                    lock_floor,
                    lock_cut_at,
                    lock_cut,
                    lock_barrier,
                    lock_carry,
                    sent_at,
                    ends,
                );
                Some(Payload::Ok { req_id })
            }
            Payload::ReleaseRequest {
                root,
                req_id,
                gen,
                dirs,
                why,
            } => {
                service.release_requested(root, req_id, gen, dirs, why);
                Some(Payload::Ok { req_id })
            }
            Payload::LeaseOffer { part, epoch } => {
                service.lease_offered(part, epoch);
                None
            }
            Payload::ReadIndex {
                requester,
                req_id,
                ino,
                dir,
                name,
                ahead,
                ahead_dir,
                ahead_name,
            } => Some(
                service
                    .read_index_requested(
                        requester, req_id, ino, dir, name, ahead, ahead_dir, ahead_name,
                    )
                    .await,
            ),
            Payload::ReadRecall {
                holder,
                req_id,
                ino,
                grant,
            } => Some(
                service
                    .read_recall_requested(holder, req_id, ino, grant)
                    .await,
            ),
            Payload::ReadVoidGen {
                root,
                req_id,
                gen,
                restart,
            } => Some(
                service
                    .read_void_requested(root, req_id, gen, restart)
                    .await,
            ),
            Payload::PeerRtts { node_id, rtts } => {
                service.peer_rtts(node_id, rtts);
                None
            }
            Payload::BackupAppend {
                holder,
                req_id,
                epoch,
                config_version,
                candidacy,
                from,
                txs,
                through,
                sent_ms,
                expires_ms,
                clock,
            } => Some(
                service
                    .backup_append_requested(
                        holder,
                        req_id,
                        epoch,
                        (config_version, candidacy),
                        from,
                        txs,
                        through,
                        (sent_ms, expires_ms, clock),
                    )
                    .await,
            ),
            Payload::StreamAhead {
                from,
                epoch,
                base,
                txs,
                committed,
                lone,
            } => {
                service.stream_ahead(from, epoch, base, txs, (committed, lone));
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::StreamAheadAck {
                from,
                epoch,
                through,
            } => {
                service.stream_ahead_ack(from, epoch, through);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::StreamAheadRefused {
                from,
                epoch,
                sealed,
            } => {
                service.stream_ahead_refused(from, epoch, sealed);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::BackupHold {
                holder,
                epoch,
                for_ms,
            } => {
                service.backup_hold(holder, epoch, for_ms);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::HolderAlive {
                holder,
                epoch,
                candidacy,
                listed,
                beat,
            } => {
                let core_responsive = service.holder_alive(holder, epoch, candidacy, listed, beat);
                Some(Payload::HolderAliveAck { core_responsive })
            }
            Payload::DelegBackupAppend {
                from,
                req_id,
                gen,
                txs,
            } => Some(
                service
                    .deleg_backup_append_requested(from, req_id, gen, txs)
                    .await,
            ),
            Payload::DelegSeal { root, req_id, gen } => {
                service.deleg_seal_requested(root, req_id, gen).await
            }
            Payload::SealTail {
                claimant,
                req_id,
                epoch,
                config_version,
                from_seq,
                key,
                kept,
                tenure,
                closed_hold,
            } => Some(
                service
                    .seal_tail_requested(
                        claimant,
                        req_id,
                        (epoch, config_version, from_seq),
                        key,
                        (kept, tenure, closed_hold),
                    )
                    .await,
            ),
            Payload::LockRequest {
                requester,
                req_id,
                ino,
                exclusive,
                blocking,
                sent,
                clock,
                incarnation,
                waited_ms,
            } => Some(
                service
                    .lock_requested(
                        requester,
                        req_id,
                        ino,
                        exclusive,
                        blocking,
                        sent,
                        clock,
                        incarnation,
                        waited_ms,
                    )
                    .await,
            ),
            Payload::LockRecall {
                owner,
                req_id,
                ino,
                grant,
            } => Some(
                service
                    .lock_recall_requested(owner, req_id, ino, grant)
                    .await,
            ),
            Payload::LockRenew {
                from,
                req_id,
                entries,
                sent_ms,
                clock,
            } => Some(
                service
                    .lock_renew_requested(from, req_id, entries, (clock, sent_ms))
                    .await,
            ),
            Payload::LockTest {
                requester,
                req_id,
                ino,
                exclusive,
            } => Some(
                service
                    .lock_test_requested(requester, req_id, ino, exclusive)
                    .await,
            ),
            // One way: acknowledged with `Ok` so the sender's request
            // completes; nothing waits on what the service does with it.
            Payload::LockGranted {
                from,
                ino,
                sent,
                outcome,
                clock,
            } => {
                service.lock_granted(from, ino, sent, outcome, clock);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::LockCancel {
                from,
                ino,
                exclusive,
                shared,
                upto,
            } => {
                service.lock_cancel(from, ino, exclusive, shared, upto);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::LockReleased {
                from,
                ino,
                grant,
                position,
            } => {
                service.lock_released(from, ino, grant, &position);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::LockMirror {
                from,
                ver,
                grants,
                floor,
                final_for,
            } => {
                service.lock_mirror(from, ver, grants, floor, final_for);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::EpochHoldNudge {
                from,
                key_node,
                key_epoch,
                key_expires_unix_ms,
                n,
            } => {
                service.epoch_hold_nudged(from, (key_node, key_epoch, key_expires_unix_ms), n);
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::PingS3 { .. } => Some(Payload::Pong {
                node_id: service.node_id(),
                s3_ok: service.s3_probe().await,
            }),
            Payload::Ping { .. } => Some(Payload::Pong {
                node_id: service.node_id(),
                s3_ok: false,
            }),
            Payload::EpochPropose {
                epoch_id,
                members,
                base,
                proposer,
                epoch_slack,
                closed,
            } => Some(
                service
                    .epoch_proposed(epoch_id, members, base, proposer, epoch_slack, closed)
                    .await,
            ),
            Payload::EpochQuery { epoch_id, retired } => Some(Payload::EpochVerdict {
                verdict: service.epoch_queried(&epoch_id, retired),
                epoch_id,
            }),
            Payload::EpochAbort { epoch_id, proposer } => {
                // Only the proposer itself may abort its proposal: a forged
                // abort would drop a member's promise while the proposer
                // still counts the member's ack.
                if sender_node_id(inner, hex) == Some(proposer) {
                    service.epoch_aborted(epoch_id, proposer);
                } else {
                    tracing::warn!(peer = %hex, proposer, "dropping an epoch abort not sent by its proposer");
                }
                Some(Payload::Ok { req_id: 0 })
            }
            Payload::EpochActivate {
                epoch_id,
                members,
                base,
                carrier,
                stale_below,
            } => {
                service.epoch_activated(crate::EpochActivation {
                    epoch_id: epoch_id.clone(),
                    members,
                    base,
                    carrier,
                    stale_below,
                });
                Some(Payload::EpochAck {
                    epoch_id,
                    member: service.node_id(),
                    accepted: true,
                    claim: None,
                    known: 0,
                    sealed: Vec::new(),
                    open: None,
                })
            }
            Payload::PromiseRequest {
                requester,
                req_id,
                key,
            } => Some(service.promise_requested(requester, req_id, key).await),
            Payload::LeaseProbe { requester, req_id } => {
                Some(service.lease_probed(requester, req_id).await)
            }
            Payload::ReconcileRequest { queries } => {
                Some(service.reconcile_requested(queries).await)
            }
            Payload::ReplayRequest {
                incarnation,
                after_seq,
            } => Some(service.replay_requested(incarnation, after_seq).await),
            Payload::ChunkHandoff {
                requester,
                req_id,
                hashes,
            } => {
                // Fetch from the peer that actually asked, never from a node
                // it names on someone else's behalf.
                if sender_node_id(inner, hex) == Some(requester) {
                    Some(
                        service
                            .chunk_handoff_requested(requester, req_id, hashes)
                            .await,
                    )
                } else {
                    tracing::warn!(peer = %hex, requester, "dropping a chunk handoff not sent by its requester");
                    Some(Payload::ChunkHandoffReply {
                        req_id,
                        uploaded: false,
                    })
                }
            }
            Payload::ChunkRequest { hash } => {
                serve_chunk_stream(service, hex, hash, &mut send).await?;
                return Ok(None);
            }
            Payload::Pong { .. }
            | Payload::LeaseHandoff { .. }
            | Payload::EpochHoldOffer { .. }
            | Payload::EpochAck { .. }
            | Payload::EpochVerdict { .. }
            | Payload::CacheDigest { .. }
            | Payload::CacheDigestDelta { .. }
            | Payload::CacheSummary { .. }
            | Payload::CacheSetDelta { .. }
            | Payload::ReconcileReply { .. }
            | Payload::ReplayReply { .. }
            | Payload::ChunkResponse { .. }
            | Payload::LogFrame { .. }
            | Payload::LogEnd { .. }
            | Payload::NotThisNode
            | Payload::MutateReply { .. }
            | Payload::ReadIndexReply { .. }
            | Payload::ReadRecalled { .. }
            | Payload::DelegBackupAck { .. }
            | Payload::DelegSealed { .. }
            | Payload::SealedTail { .. }
            | Payload::BackupAck { .. }
            | Payload::PromiseReply { .. }
            | Payload::LeaseProbeReply { .. }
            | Payload::LockReply { .. }
            | Payload::LockRecalled { .. }
            | Payload::LockRenewed { .. }
            | Payload::LockTestReply { .. }
            | Payload::ChunkHandoffReply { .. }
            | Payload::SnapshotBatchReply { .. }
            | Payload::Ok { .. }
            | Payload::HolderAliveAck { .. }
            | Payload::DelegRenewedOffCore { .. } => None,
        }))
    };
    let reply = tokio::select! {
        biased;
        handled = handled => match handled? {
            Some(reply) => reply,
            None => return Ok(()),
        },
        _ = stopped => {
            tracing::debug!(peer = %hex, kind, "the requester gave up; stream handler ended");
            return Ok(());
        }
    };
    let served_us = t0.elapsed().as_micros() as u64;
    if let Some(reply) = reply {
        write_payload(&mut send, &reply).await?;
    }
    let _ = send.finish();
    tracing::trace!(
        target: "constellation_net::serve",
        kind,
        read_us,
        served_us,
        total_us = t0.elapsed().as_micros() as u64,
        "stream served"
    );
    Ok(())
}

/// Serve one chunk request on `send`: the reply, then the body.
///
/// The whole serve (the cache read, the reply and the body write) is
/// bounded, and the serving budget rides with the chunk until the write has
/// finished or failed: a requester that reads slowly, or never, cannot keep
/// a body in memory past it, nor take its budget for ever.
async fn serve_chunk_stream<S: PeerService>(
    service: &S,
    hex: &str,
    hash: [u8; 32],
    send: &mut iroh::endpoint::SendStream,
) -> Result<()> {
    let serve = async {
        let served = service.serve_chunk(hash, hex.to_string()).await;
        let status = match &served {
            Ok(_) => crate::message::ChunkStatus::Found,
            Err(why) => crate::message::ChunkStatus::Declined(*why),
        };
        let reply = Payload::ChunkResponse { hash, status };
        write_payload(send, &reply).await?;
        if let Ok(chunk) = &served {
            use tokio::io::AsyncWriteExt;
            send.write_u64(chunk.bytes().len() as u64).await?;
            send.write_all(chunk.bytes()).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    match tokio::time::timeout(CHUNK_REQUEST_TIMEOUT, serve).await {
        Ok(done) => done?,
        Err(_) => {
            let _ = send.reset(CHUNK_SERVE_TIMED_OUT.into());
            anyhow::bail!("chunk serve to {hex} ran past its bound");
        }
    }
    let _ = send.finish();
    Ok(())
}

/// Plan 30 §M7: write `requester`'s log stream until the service closes
/// it, the subscriber goes away, or a frame is not taken within
/// [`crate::endpoint::LOG_FRAME_WRITE_TIMEOUT`]. Every frame is an
/// (unsigned) [`Payload::LogFrame`] followed by the raw segment bytes, like a chunk
/// body; the subscriber checks the bytes against the hash in the frame.
async fn serve_log_stream<S: PeerService>(
    inner: &Inner,
    service: &S,
    hex: &str,
    (requester, req_id, from): (u64, u64, u64),
    stamp: Option<crate::message::WireStamp>,
    send: &mut iroh::endpoint::SendStream,
) -> Result<()> {
    use crate::endpoint::{LogEvent, LOG_FRAME_WRITE_TIMEOUT};
    use tokio::io::AsyncWriteExt;
    let Some(mut rx) = service.log_subscribe(requester, req_id, from, stamp) else {
        write_payload(
            send,
            &Payload::LogEnd {
                req_id,
                refused: true,
            },
        )
        .await?;
        return Ok(());
    };
    while let Some(event) = rx.recv().await {
        let (payload, body) = match event {
            LogEvent::Frame {
                n,
                epoch,
                head,
                segment,
                stamp,
                relayed,
            } => {
                let (meta, body) = match segment {
                    Some((seq, bytes)) => {
                        let hash = *blake3::hash(&bytes).as_bytes();
                        (Some((seq, bytes.len() as u64, hash)), Some(bytes))
                    }
                    None => (None, None),
                };
                (
                    Payload::LogFrame {
                        req_id,
                        n,
                        epoch,
                        head,
                        segment: meta,
                        stamp,
                        relayed,
                    },
                    body,
                )
            }
            LogEvent::End { refused } => (Payload::LogEnd { req_id, refused }, None),
        };
        let end = matches!(payload, Payload::LogEnd { .. });
        // The subscription outlives the key's enrolment unless each frame
        // asks again: a revoked subscriber gets no more of the log.
        if !inner.p2p.is_allowed(hex) {
            tracing::warn!(peer = %hex, "ending a log stream whose key left the registry allowlist");
            let _ = send.reset(1u32.into());
            return Ok(());
        }
        let write = async {
            write_payload(send, &payload).await?;
            if let Some(body) = &body {
                send.write_all(body).await?;
                send.flush().await?;
            }
            anyhow::Ok(())
        };
        match tokio::time::timeout(LOG_FRAME_WRITE_TIMEOUT, write).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                tracing::debug!(peer = %hex, error = %e, "log stream subscriber went away");
                return Ok(());
            }
            Err(_) => {
                tracing::debug!(peer = %hex, "log stream subscriber too slow; dropping it");
                let _ = send.reset(0u32.into());
                return Ok(());
            }
        }
        if end {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering as AtomicOrder};

    /// A recording [`PeerService`] so tests can assert what the endpoint
    /// dispatched.
    #[derive(Default)]
    struct Recorder {
        segments: Mutex<Vec<(String, u64, u64)>>,
        lease_asks: Mutex<Vec<(String, u64)>>,
        digests: Mutex<Vec<crate::endpoint::DigestSnapshot>>,
        /// What to answer a lease request with.
        release: bool,
        /// Plan 30 §M7: subscriptions seen, as `(requester, req_id, from)`.
        log_subs: Mutex<Vec<(u64, u64, u64)>>,
        /// Plan 37 §8: backup holds seen, as `(holder, epoch, for_ms)`.
        holds: Mutex<Vec<(u64, u64, u64)>>,
        /// When set, `log_subscribe` serves a channel the test feeds
        /// through this sender instead of the canned frames.
        log_feed: Mutex<Option<tokio::sync::mpsc::Sender<crate::endpoint::LogEvent>>>,
        live_log: std::sync::atomic::AtomicBool,
    }

    impl PeerService for Recorder {
        fn segment_published(&self, part: &str, seq: u64, epoch: u64) {
            self.segments
                .lock()
                .unwrap()
                .push((part.to_string(), seq, epoch));
        }
        fn lease_requested(
            &self,
            part: String,
            requester: u64,
            _epoch_applied: Option<u64>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            self.lease_asks
                .lock()
                .unwrap()
                .push((part.clone(), requester));
            let released = self.release;
            Box::pin(async move {
                Payload::LeaseHandoff {
                    part,
                    epoch: 5,
                    released,
                    etag: None,
                    head_seq: None,
                }
            })
        }
        fn cache_digest(&self, digest: crate::endpoint::DigestSnapshot) {
            self.digests.lock().unwrap().push(digest);
        }
        fn backup_hold(&self, holder: u64, epoch: u64, for_ms: u64) {
            self.holds.lock().unwrap().push((holder, epoch, for_ms));
        }
        fn node_id(&self) -> u64 {
            7
        }
        /// Serves (when `release`) a heartbeat, one segment larger than
        /// a control frame may be, and an end; refuses otherwise.
        fn log_subscribe(
            &self,
            requester: u64,
            req_id: u64,
            from: u64,
            _stamp: Option<crate::message::WireStamp>,
        ) -> Option<tokio::sync::mpsc::Receiver<crate::endpoint::LogEvent>> {
            use crate::endpoint::LogEvent;
            self.log_subs
                .lock()
                .unwrap()
                .push((requester, req_id, from));
            if !self.release {
                return None;
            }
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            if self.live_log.load(AtomicOrder::SeqCst) {
                *self.log_feed.lock().unwrap() = Some(tx);
                return Some(rx);
            }
            tokio::spawn(async move {
                let big = vec![0x5a; 3 * crate::message::MAX_FRAME];
                for event in [
                    LogEvent::Frame {
                        n: 0,
                        epoch: 4,
                        head: 9,
                        segment: None,
                        stamp: None,
                        relayed: Vec::new(),
                    },
                    LogEvent::Frame {
                        n: 1,
                        epoch: 4,
                        head: 10,
                        segment: Some((10, big)),
                        stamp: None,
                        relayed: Vec::new(),
                    },
                    LogEvent::End { refused: false },
                ] {
                    let _ = tx.send(event).await;
                }
            });
            Some(rx)
        }
    }

    async fn pair(release: bool) -> (Peers, Peers, Arc<Recorder>) {
        let topic = crate::topic_for(Some(&[3u8; 32]), "fs");
        let a = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let b = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let (a_key, b_key) = (a.pubkey_hex(), b.pubkey_hex());
        let (a_addr, b_addr) = (a.addr(), b.addr());
        let holder = Peers::new(a, 1);
        let asker = Peers::new(b, 2);
        // Each side enrolls the other, as the registry would.
        holder.refresh_registry(vec![
            (1, a_key.clone(), serde_json::to_value(&a_addr).unwrap()),
            (2, b_key.clone(), serde_json::to_value(&b_addr).unwrap()),
        ]);
        asker.refresh_registry(vec![
            (1, a_key, serde_json::to_value(&a_addr).unwrap()),
            (2, b_key, serde_json::to_value(&b_addr).unwrap()),
        ]);
        let service = Arc::new(Recorder {
            release,
            ..Default::default()
        });
        let serving = holder.clone();
        let svc = service.clone();
        tokio::spawn(async move { serving.serve(svc).await });
        (holder, asker, service)
    }

    /// Records 2 and 3 carry one key, and node 3 runs. What is sent to node 2 reaches no
    /// service and gets no answer, so nothing counts as done by node 2, and only node 3
    /// counts as linked.
    #[tokio::test]
    async fn a_request_for_another_number_with_this_key_is_not_answered() {
        let topic = crate::topic_for(Some(&[3u8; 32]), "fs");
        let spawn = || P2p::spawn(iroh::SecretKey::generate(), topic);
        let (a, b) = (spawn().await.unwrap(), spawn().await.unwrap());
        let record = |node: u64, p: &P2p| {
            let addr = serde_json::to_value(p.addr()).unwrap();
            (node, p.pubkey_hex(), addr)
        };
        let without_3 = vec![record(1, &a), record(2, &b)];
        // (In either order: a registry read has none.)
        let records = [
            vec![record(1, &a), record(3, &b), record(2, &b)],
            vec![record(1, &a), record(2, &b), record(3, &b)],
        ];
        let (holder, runs) = (Peers::new(a, 1), Peers::new(b, 3));
        let service = Arc::new(Recorder::default());
        let (serving, svc) = (runs.clone(), service.clone());
        tokio::spawn(async move { serving.serve(svc).await });
        let wait = Duration::from_secs(10);
        for records in records {
            holder.refresh_registry(records.clone());
            runs.refresh_registry(records);
            let append = Payload::BackupAppend {
                holder: 1,
                req_id: 1,
                epoch: 1,
                config_version: 1,
                candidacy: 1,
                from: 1,
                txs: Vec::new(),
                through: 0,
                sent_ms: 0,
                expires_ms: 0,
                clock: 0,
            };
            let hold = Payload::BackupHold {
                holder: 1,
                epoch: 3,
                for_ms: 15_000,
            };
            let ask = Payload::LeaseRequest {
                part: "p0".into(),
                requester: 1,
                epoch_applied: None,
            };
            for request in [&append, &hold, &ask] {
                let got = holder.request_to_node_timeout(2, request, wait).await;
                assert!(got.is_err(), "answered for node 2: {got:?}");
            }
            let got = holder.request_to_node_liveness(2, &hold, wait).await;
            assert!(got.is_err(), "answered for node 2: {got:?}");
            assert!(!holder.ping_node(2).await);
            if let Ok(mut log) = holder.subscribe_log(2, 1, 1, None).await {
                assert!(log.recv().await.is_none(), "a log stream for node 2");
            }
            assert!(service.holds.lock().unwrap().is_empty());
            assert!(service.lease_asks.lock().unwrap().is_empty());
            assert!(service.log_subs.lock().unwrap().is_empty());

            // One connection served all of that: what is for node 2 costs node 3 nothing.
            assert!(holder.ping_node(3).await);
            let links = holder
                .snapshot()
                .into_iter()
                .map(|p| (p.node_id, p.connected));
            assert_eq!(links.collect::<Vec<_>>(), [(2, false), (3, true)]);
            // What the driver asks after a failure: node 2 is not there, node 3 is.
            assert!(!holder.connection_alive(2).await && holder.connection_alive(3).await);
            let of = |p: &Peers| p.inner.as_ref().unwrap().inbound.lock().unwrap().clone();
            let inbound = of(&runs).into_values().flatten().count();
            assert_eq!(inbound, 2, "the pooled one and the liveness lane's");
            holder
                .request_to_node_timeout(3, &hold, wait)
                .await
                .unwrap();
            holder.request_to_node_timeout(3, &ask, wait).await.unwrap();
            assert_eq!(std::mem::take(&mut *service.holds.lock().unwrap()).len(), 1);
            assert_eq!(
                std::mem::take(&mut *service.lease_asks.lock().unwrap()).len(),
                1
            );
            // Node 3 speaks for itself.
            let key = runs.pubkey_hex().unwrap();
            assert_eq!(holder.node_id_for_key(&key), Some(3));
            // Also after a scan that could not read its record.
            holder.refresh_registry_scan(without_3.clone(), false);
            assert_eq!(holder.node_id_for_key(&key), Some(3));
        }
    }

    /// Plan 37 §8: a holder's `BackupHold` reaches its backup's service
    /// and is answered; one that names a node other than its sender is
    /// dropped before any service sees it.
    #[tokio::test]
    async fn a_backup_hold_reaches_the_backups_service() {
        let (_holder, asker, service) = pair(false).await;
        let hold = |holder| Payload::BackupHold {
            holder,
            epoch: 3,
            for_ms: 15_000,
        };
        let reply = asker
            .request_to_node_timeout(1, &hold(2), Duration::from_secs(10))
            .await
            .unwrap();
        assert!(matches!(reply, Payload::Ok { .. }), "{reply:?}");
        assert_eq!(*service.holds.lock().unwrap(), vec![(2, 3, 15_000)]);
        let _ = asker
            .request_to_node_timeout(1, &hold(5), Duration::from_secs(2))
            .await;
        assert_eq!(
            service.holds.lock().unwrap().len(),
            1,
            "a hold in another node's name was dispatched"
        );
    }

    /// A peer's re-published record probes the connection pooled to it
    /// only when its direct addresses moved away from the one that
    /// connection uses. A new relay URL or timestamp (what a relay
    /// reconnect, or any re-publish with the same addresses, changes)
    /// probes nothing and evicts nothing; neither does a new address set
    /// that still has the connection's address.
    #[tokio::test]
    async fn a_republished_record_probes_only_when_the_used_address_moved() {
        let (holder, asker, _service) = pair(false).await;
        assert!(asker.ping_node(1).await);
        let p2p = &asker.inner.as_ref().unwrap().p2p;
        let a_key = holder.pubkey_hex().unwrap();
        let b_rec = |addr: &EndpointAddr| PeerEnrollment {
            node_id: 2,
            pubkey_hex: asker.pubkey_hex().unwrap(),
            addr_json: serde_json::to_value(addr).unwrap(),
            ..(0u64, String::new(), serde_json::Value::Null).into()
        };
        let b_addr = asker.node_addr().unwrap();
        let publish = |addr: &EndpointAddr, at: i64| {
            asker.refresh_registry(vec![
                PeerEnrollment {
                    node_id: 1,
                    pubkey_hex: a_key.clone(),
                    addr_json: serde_json::to_value(addr).unwrap(),
                    p2p_updated_unix: Some(at),
                    ..(0u64, String::new(), serde_json::Value::Null).into()
                },
                b_rec(&b_addr),
            ])
        };
        let pooled = p2p
            .pooled_connection_id(holder.node_addr().unwrap().id)
            .await;
        let selected = asker
            .path_summary(1)
            .and_then(|s| s.selected_addr)
            .expect("a direct path is selected");
        let mut addr = holder.node_addr().unwrap();
        publish(&addr, 1);
        let probes = p2p.probes_started();

        // Only the relay URL and the timestamp change.
        addr.addrs.insert(iroh::TransportAddr::Relay(
            "https://relay.example.com".parse().unwrap(),
        ));
        publish(&addr, 2);
        // The selected address stays, another one goes.
        let mut fewer = addr.clone();
        fewer.addrs.retain(|a| match a {
            iroh::TransportAddr::Ip(sa) => {
                let sa = *sa;
                crate::addrs::canonical(sa) == crate::addrs::canonical(selected)
            }
            _ => true,
        });
        fewer
            .addrs
            .insert(iroh::TransportAddr::Ip("192.0.2.7:7".parse().unwrap()));
        publish(&fewer, 3);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(p2p.probes_started(), probes, "nothing moved that we use");
        assert_eq!(
            p2p.pooled_connection_id(holder.node_addr().unwrap().id)
                .await,
            pooled
        );

        // The address the connection uses is gone from the record: probed,
        // and kept, since it answers.
        let mut moved = addr.clone();
        moved
            .addrs
            .retain(|a| !matches!(a, iroh::TransportAddr::Ip(_)));
        moved
            .addrs
            .insert(iroh::TransportAddr::Ip("192.0.2.7:7".parse().unwrap()));
        publish(&moved, 4);
        assert_eq!(p2p.probes_started(), probes + 1, "the used address moved");
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            p2p.pooled_connection_id(holder.node_addr().unwrap().id)
                .await,
            pooled,
            "a live connection survives its probe"
        );
    }

    /// Plan 31 C8: a quiesced endpoint closes what it has and admits
    /// nothing either way; dial-only refuses only inbound connections;
    /// unquiesced, it serves again.
    /// Review should-fix 2 (chunk close-stall-metered): a node of the
    /// previous P2P version dialing this one is accepted at the handshake
    /// only to be closed with a reason naming this node's version (and the
    /// mismatch logged by name), not refused by rustls' anonymous "peer
    /// doesn't support any known protocol".
    #[tokio::test]
    async fn an_older_version_is_closed_with_our_version_named() {
        let (holder, _asker, _service) = pair(false).await;
        let addr = holder.inner.as_ref().unwrap().p2p.addr();
        let old = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .secret_key(iroh::SecretKey::generate())
            .bind()
            .await
            .unwrap();
        let conn = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            old.connect(addr, crate::message::OLDER_ALPNS[0]),
        )
        .await
        .expect("the dial completes")
        .expect("the handshake accepts the older ALPN");
        let closed = tokio::time::timeout(std::time::Duration::from_secs(20), conn.closed())
            .await
            .expect("closed by the new node");
        let text = format!("{closed:?}");
        assert!(
            text.contains(&String::from_utf8_lossy(crate::message::ALPN).into_owned()),
            "{text}"
        );
    }

    #[tokio::test]
    async fn quiesce_and_dial_only_gate_connections() {
        let (holder, asker, _service) = pair(false).await;
        assert!(asker.ping_node(1).await, "served before");
        assert!(holder.quiesce().await >= 1, "the asker's connection closed");
        assert_eq!(holder.admission(), (false, false));
        assert!(!asker.ping_node(1).await, "inbound refused while quiesced");
        holder.unquiesce(true).await;
        assert_eq!(holder.admission(), (false, true), "dial-only, gossiping");
        assert!(
            !asker.ping_node(1).await,
            "inbound still refused (dial-only)"
        );
        holder.set_dial_only(false);
        assert_eq!(holder.admission(), (true, true));
        assert!(asker.ping_node(1).await, "served again");
    }

    /// Plan 30 §M7: a log stream over real QUIC: frames arrive in order,
    /// a segment bigger than any control frame comes through whole (and
    /// hash-checked), and the holder's end closes it.
    #[tokio::test]
    async fn a_log_stream_crosses_quic_in_order() {
        use crate::endpoint::LogEvent;
        let (_holder, asker, service) = pair(true).await;
        let mut rx = asker.subscribe_log(1, 42, 9, None).await.unwrap();
        let mut got = Vec::new();
        while let Some(event) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("log stream stalled")
        {
            got.push(event);
        }
        assert_eq!(got.len(), 3, "{got:?}");
        assert!(matches!(
            got[0],
            LogEvent::Frame {
                n: 0,
                head: 9,
                segment: None,
                ..
            }
        ));
        match &got[1] {
            LogEvent::Frame {
                n: 1,
                segment: Some((10, bytes)),
                ..
            } => assert_eq!(bytes.len(), 3 * crate::message::MAX_FRAME),
            other => panic!("{other:?}"),
        }
        assert_eq!(got[2], LogEvent::End { refused: false });
        assert_eq!(service.log_subs.lock().unwrap().as_slice(), [(2, 42, 9)]);
    }

    /// A node with no log to serve refuses at once.
    #[tokio::test]
    async fn a_refused_log_stream_says_so() {
        use crate::endpoint::LogEvent;
        let (_holder, asker, _service) = pair(false).await;
        let mut rx = asker.subscribe_log(1, 1, 1, None).await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("no answer");
        assert_eq!(first, Some(LogEvent::End { refused: true }));
    }

    /// The disabled handle must be safe to call everywhere, so the
    /// daemon needs no `if p2p` branches and `CONSTELLATION_P2P=off`
    /// cannot change behaviour beyond losing the speedup.
    #[tokio::test]
    async fn disabled_handle_is_inert() {
        let p = Peers::disabled();
        assert!(!p.is_enabled());
        assert!(p.node_addr().is_none());
        assert!(p.pubkey_hex().is_none());
        assert!(p.snapshot().is_empty());
        p.refresh_registry(vec![(1, "aa".into(), serde_json::json!({}))]);
        p.announce_segment("p0", 1, 1).await;
        assert!(
            p.request_lease("p0", None).await.is_none(),
            "no fast path means the caller must use S3"
        );
    }

    /// The end-to-end fast path: the asker's request reaches the holder's
    /// service and a release turns into "claim now".
    #[tokio::test]
    async fn lease_request_reaches_the_holder_and_releases() {
        let (_holder, asker, service) = pair(true).await;
        assert!(
            asker.request_lease("p0", None).await.is_some(),
            "a released lease must tell the caller to CAS now"
        );
        assert_eq!(
            service.lease_asks.lock().unwrap().as_slice(),
            [("p0".to_string(), 2)]
        );
        // RTT is recorded for status output, from the second exchange: the
        // first one dialled the connection.
        let _ = asker.request_lease("p0", None).await;
        let peer = asker
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == 1)
            .unwrap();
        assert!(peer.connected && peer.rtt_ms.is_some());
    }

    /// A holder that declines must leave the caller on the S3 path.
    #[tokio::test]
    async fn declined_lease_request_keeps_the_caller_waiting() {
        let (_holder, asker, service) = pair(false).await;
        assert!(asker.request_lease("p0", None).await.is_none());
        assert_eq!(service.lease_asks.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_full_bloom_bucket_crosses_real_gossip() {
        let (holder, asker, service) = pair(false).await;
        let holder_id = holder.node_addr().unwrap().id;
        let asker_id = asker.node_addr().unwrap().id;
        let mut holder_rx = holder.join_topic(vec![asker_id]).await.unwrap();
        let mut asker_rx = asker.join_topic(vec![holder_id]).await.unwrap();
        let asker_service = Arc::new(Recorder::default());
        let serving = asker.clone();
        let svc = asker_service.clone();
        tokio::spawn(async move { serving.serve(svc).await });
        let (holder_joined, asker_joined) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(holder_rx.joined(), asker_rx.joined())
        })
        .await
        .expect("gossip peers did not join");
        holder_joined.unwrap();
        asker_joined.unwrap();
        tokio::spawn(run_gossip(holder.clone(), holder_rx, service.clone()));
        tokio::spawn(run_gossip(asker.clone(), asker_rx, asker_service));

        let bits = vec![0x5a; crate::bloom::MAX_BITS_BYTES];
        asker
            .gossip(Payload::CacheDigest {
                node_id: 2,
                generation: 1,
                nbits: (bits.len() * 8) as u64,
                k: crate::bloom::K,
                n: crate::bloom::ENTRIES_PER_BUCKET as u64,
                bits,
                bucket: 0,
                buckets: 1,
            })
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if service.digests.lock().unwrap().len() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("full digest never crossed the gossip transport");

        // The large digest must not poison the gossip connection.
        asker
            .gossip(Payload::SegmentPublished {
                part: "after-digest".into(),
                seq: 1,
                epoch: 1,
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if service.segments.lock().unwrap().len() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("digest killed unrelated gossip");
    }

    /// A cache digest must be bound to its signer: an enrolled peer that
    /// claims a *different* node's id is dropped (it could otherwise
    /// impersonate that node's digest, or fabricate distinct ids to grow
    /// the receiver's per-node digest map), while a digest carrying the
    /// signer's own id is delivered.
    #[tokio::test]
    async fn a_cache_digest_is_bound_to_its_signer() {
        let (holder, asker, service) = pair(false).await;
        let holder_id = holder.node_addr().unwrap().id;
        let asker_id = asker.node_addr().unwrap().id;
        let mut holder_rx = holder.join_topic(vec![asker_id]).await.unwrap();
        let mut asker_rx = asker.join_topic(vec![holder_id]).await.unwrap();
        let asker_service = Arc::new(Recorder::default());
        let serving = asker.clone();
        let svc = asker_service.clone();
        tokio::spawn(async move { serving.serve(svc).await });
        let (holder_joined, asker_joined) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(holder_rx.joined(), asker_rx.joined())
        })
        .await
        .expect("gossip peers did not join");
        holder_joined.unwrap();
        asker_joined.unwrap();
        tokio::spawn(run_gossip(holder.clone(), holder_rx, service.clone()));
        tokio::spawn(run_gossip(asker.clone(), asker_rx, asker_service));

        let digest = |node_id: u64| Payload::CacheDigest {
            node_id,
            generation: 1,
            nbits: 64,
            k: crate::bloom::K,
            n: crate::bloom::ENTRIES_PER_BUCKET as u64,
            bits: vec![0u8; 8],
            bucket: 0,
            buckets: 1,
        };
        // The asker is enrolled as node 2 in the holder's registry. A
        // digest claiming node 3 must be dropped; the one claiming its
        // own node 2 must land. Sent in that order on one connection, so
        // the arrival of the second proves the first was refused.
        asker.gossip(digest(3)).await.unwrap();
        asker.gossip(digest(2)).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !service.digests.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the matching digest never crossed gossip");
        let got = service.digests.lock().unwrap();
        let ids: Vec<u64> = got.iter().map(|d| d.node_id).collect();
        assert_eq!(
            ids,
            vec![2],
            "only the signer's own digest should be delivered"
        );
    }

    /// Gossip stays signed and has no unsigned fallback: a bare `Payload`,
    /// a direct-stream frame and a tampered envelope are all dropped by the
    /// receive path, and the signed message after them is delivered.
    #[test]
    fn gossip_opens_only_a_valid_signed_envelope() {
        let key = iroh::SecretKey::generate();
        let other = iroh::SecretKey::generate();
        let payload = Payload::SegmentPublished {
            part: "p0".into(),
            seq: 1,
            epoch: 1,
        };
        let bare = postcard::to_allocvec(&payload).unwrap();
        assert!(open_gossip(&bare).is_err(), "a bare payload");
        let frame = crate::message::encode_payload(&payload).unwrap();
        assert!(open_gossip(&frame).is_err(), "a stream frame");
        let wire = Signed::new(&key, &payload).unwrap().encode_bare().unwrap();
        let (author, got) = open_gossip(&wire).unwrap();
        assert_eq!((author, got), (key.public(), payload.clone()));
        let mut tampered = wire.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        assert!(open_gossip(&tampered).is_err(), "a tampered envelope");
        // A signature made under another key does not pass for this author.
        let mut forged = Signed::new(&other, &payload)
            .unwrap()
            .encode_bare()
            .unwrap();
        forged[..32].copy_from_slice(key.public().as_bytes());
        assert!(
            open_gossip(&forged).is_err(),
            "a signature from another key"
        );
    }

    /// The same over a real gossip topic: bytes that are not a signed
    /// envelope reach the receive loop and never the service.
    #[tokio::test]
    async fn the_gossip_receive_loop_drops_unsigned_and_tampered_content() {
        let (holder, asker, service) = pair(false).await;
        let holder_id = holder.node_addr().unwrap().id;
        let asker_id = asker.node_addr().unwrap().id;
        let mut holder_rx = holder.join_topic(vec![asker_id]).await.unwrap();
        let mut asker_rx = asker.join_topic(vec![holder_id]).await.unwrap();
        let asker_service = Arc::new(Recorder::default());
        let serving = asker.clone();
        let svc = asker_service.clone();
        tokio::spawn(async move { serving.serve(svc).await });
        let (holder_joined, asker_joined) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(holder_rx.joined(), asker_rx.joined())
        })
        .await
        .expect("gossip peers did not join");
        holder_joined.unwrap();
        asker_joined.unwrap();
        tokio::spawn(run_gossip(holder.clone(), holder_rx, service.clone()));
        tokio::spawn(run_gossip(asker.clone(), asker_rx, asker_service));

        let msg = |part: &str| Payload::SegmentPublished {
            part: part.into(),
            seq: 1,
            epoch: 1,
        };
        let sender = &asker.inner.as_ref().unwrap().p2p;
        let bare = postcard::to_allocvec(&msg("bare")).unwrap();
        let frame = crate::message::encode_payload(&msg("frame")).unwrap();
        let mut tampered = Signed::new(sender.secret_key(), &msg("tampered"))
            .unwrap()
            .encode_bare()
            .unwrap();
        let last = tampered.len() - 1;
        tampered[last] ^= 1;
        for raw in [bare, frame, tampered] {
            sender.broadcast_raw(raw).await.unwrap();
        }
        asker.gossip(msg("signed")).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if !service.segments.lock().unwrap().is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the signed message never crossed gossip");
        let parts: Vec<String> = service
            .segments
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _, _)| p.clone())
            .collect();
        assert_eq!(parts, vec!["signed".to_string()]);
    }

    /// A peer that is not enrolled in the registry must be refused even
    /// though it can reach us: enrolment requires bucket write, so IAM
    /// stays the trust root.
    #[tokio::test]
    async fn unenrolled_peer_is_refused() {
        let topic = crate::topic_for(Some(&[4u8; 32]), "fs");
        let holder_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_addr = holder_p2p.addr();
        let holder_key = holder_p2p.pubkey_hex();
        let holder = Peers::new(holder_p2p, 1);
        // Registry contains only the holder: the stranger is unknown.
        holder.refresh_registry(vec![(
            1,
            holder_key.clone(),
            serde_json::to_value(&holder_addr).unwrap(),
        )]);
        let service = Arc::new(Recorder {
            release: true,
            ..Default::default()
        });
        let serving = holder.clone();
        let svc = service.clone();
        tokio::spawn(async move { serving.serve(svc).await });

        let stranger_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let stranger_addr = stranger_p2p.addr();
        let stranger = Peers::new(stranger_p2p, 9);
        stranger.refresh_registry(vec![
            (1, holder_key, serde_json::to_value(&holder_addr).unwrap()),
            (
                9,
                "ff".repeat(32),
                serde_json::to_value(&stranger_addr).unwrap(),
            ),
        ]);
        assert!(
            stranger.request_lease("p0", None).await.is_none(),
            "an unenrolled peer must not get a handoff"
        );
        assert!(
            service.lease_asks.lock().unwrap().is_empty(),
            "the request must never reach the service"
        );
        // Nor may the handshake alone leave state behind: an unenrolled
        // key's connection is not tracked, or anyone who can reach the
        // endpoint could grow the tracking map one random key at a time.
        assert_eq!(
            holder.inner.as_ref().unwrap().p2p.tracked_peers(),
            0,
            "an unenrolled key's connection must not be tracked"
        );
    }

    /// A peer that enrolled after the holder's last registry read: its
    /// connection completes its handshake unknown (not tracked), and the
    /// handler's re-read admits it. It must be tracked then — on our ALPN
    /// and on gossip's — or evicting its dead incarnation later leaves
    /// that connection open, holding iroh's path to the peer on its dead
    /// port (`git-under-flock-causal`: 35 minutes the lock owner could
    /// not reach the restarted reader).
    #[tokio::test]
    async fn a_peer_admitted_after_its_handshake_is_tracked() {
        let topic = crate::topic_for(Some(&[5u8; 32]), "fs");
        let holder_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_addr = holder_p2p.addr();
        let holder_key = holder_p2p.pubkey_hex();
        let holder = Peers::new(holder_p2p, 1);
        let asker_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let asker_addr = asker_p2p.addr();
        let asker_key = asker_p2p.pubkey_hex();
        let asker = Peers::new(asker_p2p, 2);
        let registry = vec![
            (
                1,
                holder_key.clone(),
                serde_json::to_value(&holder_addr).unwrap(),
            ),
            (2, asker_key, serde_json::to_value(&asker_addr).unwrap()),
        ];
        // The holder read the registry before the asker enrolled; a miss
        // re-reads it and finds the asker.
        holder.refresh_registry(vec![registry[0].clone()]);
        {
            let (peers, registry) = (holder.clone(), registry.clone());
            holder.set_refresher(Arc::new(move || {
                peers.refresh_registry(registry.clone());
                Box::pin(async {})
            }));
        }
        asker.refresh_registry(registry);
        let service = Arc::new(Recorder {
            release: true,
            ..Default::default()
        });
        let serving = holder.clone();
        let svc = service.clone();
        tokio::spawn(async move { serving.serve(svc).await });

        let tracked = |peers: &Peers| peers.inner.as_ref().unwrap().p2p.tracked_open();
        assert!(asker.request_lease("p0", None).await.is_some());
        assert_eq!(tracked(&holder), 1, "the admitted direct connection");
        // Gossip dials its own connection.
        let _rx = asker.join_topic(vec![holder_addr.id]).await.unwrap();
        let _holder_rx = holder.join_topic(Vec::new()).await.unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while tracked(&holder) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(tracked(&holder), 2, "and the admitted gossip connection");
    }

    /// `startup-link-lag`: a peer that enrols (here: its dial had the
    /// holder re-read the registry) is probed at once, so it shows
    /// connected within a round trip, and the links watch fires for its
    /// enrolment and for its link coming up. Before, nothing marked it
    /// connected until a gossip neighbor-up or the next registry-tick
    /// probe, and the authority driver saw it on its next 1 s tick.
    #[tokio::test]
    async fn a_newly_enrolled_peer_is_probed_and_announced_at_once() {
        let topic = crate::topic_for(Some(&[6u8; 32]), "fs");
        let holder_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_addr = holder_p2p.addr();
        let holder_key = holder_p2p.pubkey_hex();
        let holder = Peers::new(holder_p2p, 1);
        let asker_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let asker_addr = asker_p2p.addr();
        let asker_key = asker_p2p.pubkey_hex();
        let asker = Peers::new(asker_p2p, 2);
        let registry = vec![
            (1, holder_key, serde_json::to_value(&holder_addr).unwrap()),
            (2, asker_key, serde_json::to_value(&asker_addr).unwrap()),
        ];
        holder.refresh_registry(vec![registry[0].clone()]);
        {
            let (peers, registry) = (holder.clone(), registry.clone());
            holder.set_refresher(Arc::new(move || {
                peers.refresh_registry(registry.clone());
                Box::pin(async {})
            }));
        }
        asker.refresh_registry(registry);
        for peers in [&holder, &asker] {
            let (serving, svc) = (peers.clone(), Arc::new(Recorder::default()));
            tokio::spawn(async move { serving.serve(svc).await });
        }
        let mut links = holder.links_changed().unwrap();
        let before = *links.borrow_and_update();
        let _ = asker.request_lease("p0", None).await;
        let started = std::time::Instant::now();
        let connected = |p: &Peers| p.snapshot().iter().any(|p| p.node_id == 2 && p.connected);
        while !connected(&holder) {
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "the enrolled peer was not probed: {:?}",
                holder.snapshot()
            );
            tokio::time::timeout(Duration::from_millis(100), links.changed())
                .await
                .ok();
        }
        // Once for the enrolment, once for the link coming up.
        let bumps = links.borrow().wrapping_sub(before);
        assert!(bumps >= 2, "the links watch fired {bumps} times");
    }

    /// A request that names a node other than the one enrolled under its
    /// signing key is dropped before any handler sees it, whatever the
    /// message; the same peer naming itself gets through.
    #[tokio::test]
    async fn a_request_naming_another_node_is_dropped() {
        let (holder, asker, service) = pair(true).await;
        let to = holder.node_addr().unwrap();
        // The asker is node 2. Claiming to be node 3 gets no reply at all.
        let forged = Payload::LeaseRequest {
            part: "p0".into(),
            requester: 3,
            epoch_applied: None,
        };
        assert!(
            asker.request_raw(to.clone(), &forged).await.is_err(),
            "a forged request must not be answered"
        );
        let own = Payload::LeaseRequest {
            part: "p0".into(),
            requester: 2,
            epoch_applied: None,
        };
        assert!(matches!(
            asker.request_raw(to, &own).await.unwrap(),
            Payload::LeaseHandoff { released: true, .. }
        ));
        assert_eq!(
            *service.lease_asks.lock().unwrap(),
            vec![("p0".to_string(), 2)],
            "only the request naming its real sender reaches the service"
        );
    }

    /// The same binding for the other claim fields (`from`, `holder`,
    /// `owner`): with no signature on a stream frame, the connection's key
    /// is the only identity, and a payload naming another node is dropped
    /// before any handler or the service sees it. The same peer naming
    /// itself gets through.
    #[tokio::test]
    async fn a_from_or_holder_naming_another_node_is_dropped() {
        let (holder, asker, service) = pair(true).await;
        let to = holder.node_addr().unwrap();
        let cancel = |from| Payload::LockCancel {
            from,
            ino: 7,
            exclusive: false,
            shared: false,
            upto: 0,
        };
        let hold = |holder| Payload::BackupHold {
            holder,
            epoch: 3,
            for_ms: 15_000,
        };
        let recall = |owner| Payload::LockRecall {
            owner,
            req_id: 1,
            ino: 7,
            grant: (1, 1),
        };
        // The asker is node 2: 3 is another node's id.
        for forged in [cancel(3), hold(3), recall(3)] {
            assert!(
                asker.request_raw(to.clone(), &forged).await.is_err(),
                "a forged {forged:?} must not be answered"
            );
        }
        assert!(
            service.holds.lock().unwrap().is_empty(),
            "the forged hold must never reach the service"
        );
        for own in [cancel(2), hold(2)] {
            assert!(matches!(
                asker.request_raw(to.clone(), &own).await.unwrap(),
                Payload::Ok { .. }
            ));
        }
        assert_eq!(service.holds.lock().unwrap().len(), 1);
    }

    /// A key removed from the registry allowlist stops being served on its
    /// open connection: the next stream is refused (the connection is
    /// closed), where before only a claim-bearing payload was dropped and
    /// `Ping`, `ChunkRequest` and the like were still answered.
    #[tokio::test]
    async fn a_revoked_keys_next_stream_is_refused() {
        let (holder, asker, service) = pair(true).await;
        let to = holder.node_addr().unwrap();
        let ping = Payload::Ping { node_id: 2 };
        let lease = Payload::LeaseRequest {
            part: "p0".into(),
            requester: 2,
            epoch_applied: None,
        };
        // A log subscription opened while enrolled.
        service
            .live_log
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let mut log = asker.subscribe_log(1, 77, 0, None).await.unwrap();
        let frame = |n| crate::endpoint::LogEvent::Frame {
            n,
            epoch: 4,
            head: n,
            segment: None,
            stamp: None,
            relayed: Vec::new(),
        };
        let feed = loop {
            if let Some(tx) = service.log_feed.lock().unwrap().clone() {
                break tx;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        feed.send(frame(0)).await.unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), log.recv())
                .await
                .expect("no frame while enrolled"),
            Some(frame(0))
        );
        // Served while enrolled, on a connection that then stays open.
        assert!(matches!(
            asker.request_raw(to.clone(), &ping).await.unwrap(),
            Payload::Pong { .. }
        ));
        assert!(asker.request_raw(to.clone(), &lease).await.is_ok());
        assert_eq!(service.lease_asks.lock().unwrap().len(), 1);
        // The registry no longer lists the asker.
        let inner = holder.inner.as_ref().unwrap();
        let holder_key = inner.p2p.pubkey_hex();
        let holder_addr = inner.p2p.addr();
        holder.refresh_registry(vec![(
            1,
            holder_key,
            serde_json::to_value(&holder_addr).unwrap(),
        )]);
        assert!(!inner
            .p2p
            .is_allowed(&asker.inner.as_ref().unwrap().p2p.pubkey_hex()));
        // The subscription it opened earlier gets no further frame. This is asserted
        // before any new stream from the revoked key: that closes the whole
        // connection, the log stream with it, and would hide a missing check.
        let _ = feed.send(frame(1)).await;
        let got = tokio::time::timeout(Duration::from_secs(5), log.recv())
            .await
            .expect("the revoked subscription was left open");
        assert!(
            !matches!(got, Some(crate::endpoint::LogEvent::Frame { .. })),
            "a revoked node received a log frame: {got:?}"
        );
        for payload in [&ping, &lease] {
            assert!(
                asker.request_raw(to.clone(), payload).await.is_err(),
                "a revoked key's stream must be refused: {payload:?}"
            );
        }
        assert_eq!(
            service.lease_asks.lock().unwrap().len(),
            1,
            "the revoked key's request must never reach the service"
        );
    }

    /// A registry scan that did not read every record (one GET failed or
    /// was throttled) is no revocation: it leaves an enrolled peer on the
    /// allowlist and its open connection served. A complete scan without
    /// the peer does remove it.
    #[tokio::test]
    async fn an_incomplete_scan_never_revokes_a_peer() {
        let (holder, asker, service) = pair(true).await;
        let to = holder.node_addr().unwrap();
        let ping = Payload::Ping { node_id: 2 };
        assert!(asker.request_raw(to.clone(), &ping).await.is_ok());
        let inner = holder.inner.as_ref().unwrap();
        let asker_key = asker.inner.as_ref().unwrap().p2p.pubkey_hex();
        let own = vec![(
            1,
            inner.p2p.pubkey_hex(),
            serde_json::to_value(inner.p2p.addr()).unwrap(),
        )];
        holder.refresh_registry_scan(own.clone(), false);
        assert!(inner.p2p.is_allowed(&asker_key), "kept by a partial scan");
        assert_eq!(holder.node_id_for_key(&asker_key), Some(2));
        let lease = Payload::LeaseRequest {
            part: "p0".into(),
            requester: 2,
            epoch_applied: None,
        };
        assert!(
            asker.request_raw(to.clone(), &lease).await.is_ok(),
            "the live connection must still be served"
        );
        assert_eq!(service.lease_asks.lock().unwrap().len(), 1);
        holder.refresh_registry_scan(own, true);
        assert!(!inner.p2p.is_allowed(&asker_key));
        assert!(asker.request_raw(to, &lease).await.is_err());
    }

    /// A lease probe names the requester it claims to be: one that names
    /// another node than the connection's is dropped before the service
    /// sees it, and the same peer naming itself is answered (the default
    /// service says its read failed).
    #[tokio::test]
    async fn a_lease_probe_naming_another_node_is_dropped() {
        let (holder, asker, _service) = pair(true).await;
        let to = holder.node_addr().unwrap();
        let forged = Payload::LeaseProbe {
            requester: 3,
            req_id: 9,
        };
        assert!(
            asker.request_raw(to.clone(), &forged).await.is_err(),
            "a forged probe must not be answered"
        );
        let own = Payload::LeaseProbe {
            requester: 2,
            req_id: 10,
        };
        assert!(matches!(
            asker.request_raw(to, &own).await.unwrap(),
            Payload::LeaseProbeReply {
                req_id: 10,
                read: crate::LeaseReadWire::Failed
            }
        ));
    }

    /// A registry record whose address does not parse still enrolls the
    /// key's node id: the peer is on the allowlist and may dial us, and
    /// its requests must be recognized as its own, not dropped as forged.
    #[tokio::test]
    async fn a_peer_with_an_unparseable_address_still_resolves_to_its_node() {
        let topic = crate::topic_for(Some(&[5u8; 32]), "fs");
        let p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let peers = Peers::new(p2p, 1);
        peers.refresh_registry(vec![(
            2,
            "ab".repeat(32),
            serde_json::json!("not an address"),
        )]);
        assert_eq!(peers.node_id_for_key(&"AB".repeat(32)), Some(2));
        assert_eq!(peers.node_id_for_key(&"cd".repeat(32)), None);
        assert!(
            peers.snapshot().is_empty(),
            "not dialable, so not a peer to dial"
        );
    }

    /// Serves one fixed chunk, recording how many serves overlapped and
    /// stalling long enough for the overlap to be observable.
    struct ChunkServer {
        data: Option<Vec<u8>>,
        delay: Duration,
        in_flight: AtomicU32,
        peak: AtomicU32,
        /// Served chunks not yet dropped: the budget `coop` holds until
        /// the body is written.
        held: Arc<AtomicU32>,
        /// Lease requests that reached the service.
        leases: AtomicU32,
        /// While set, a serve waits for a permit of `release` (after it
        /// counts itself in flight).
        hold_serves: std::sync::atomic::AtomicBool,
        release: tokio::sync::Semaphore,
    }

    /// One entry of [`ChunkServer::held`].
    struct Held(Arc<AtomicU32>);
    impl Drop for Held {
        fn drop(&mut self) {
            self.0.fetch_sub(1, AtomicOrder::SeqCst);
        }
    }

    impl ChunkServer {
        fn new(data: Option<Vec<u8>>, delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                data,
                delay,
                in_flight: AtomicU32::new(0),
                peak: AtomicU32::new(0),
                held: Arc::new(AtomicU32::new(0)),
                leases: AtomicU32::new(0),
                hold_serves: std::sync::atomic::AtomicBool::new(false),
                release: tokio::sync::Semaphore::new(0),
            })
        }
    }

    impl PeerService for ChunkServer {
        fn segment_published(&self, _part: &str, _seq: u64, _epoch: u64) {}
        fn lease_requested(
            &self,
            part: String,
            _requester: u64,
            _epoch_applied: Option<u64>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            Box::pin(async move {
                self.leases.fetch_add(1, AtomicOrder::SeqCst);
                Payload::LeaseHandoff {
                    part,
                    epoch: 0,
                    released: false,
                    etag: None,
                    head_seq: None,
                }
            })
        }
        fn serve_chunk(
            &self,
            _hash: [u8; 32],
            _from_hex: String,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<
                        Output = Result<crate::endpoint::ServedChunk, crate::message::ChunkDecline>,
                    > + Send
                    + '_,
            >,
        > {
            Box::pin(async move {
                // Released on drop, as `coop`'s serve slot is: a serve
                // whose requester gave up is dropped mid-sleep.
                struct Slot<'a>(&'a AtomicU32);
                impl Drop for Slot<'_> {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, AtomicOrder::SeqCst);
                    }
                }
                let n = self.in_flight.fetch_add(1, AtomicOrder::SeqCst) + 1;
                let slot = Slot(&self.in_flight);
                self.peak.fetch_max(n, AtomicOrder::SeqCst);
                if self.hold_serves.load(AtomicOrder::SeqCst) {
                    self.release.acquire().await.unwrap().forget();
                }
                tokio::time::sleep(self.delay).await;
                drop(slot);
                self.data
                    .clone()
                    .map(|data| {
                        self.held.fetch_add(1, AtomicOrder::SeqCst);
                        crate::endpoint::ServedChunk::new(data, Held(self.held.clone()))
                    })
                    .ok_or(crate::message::ChunkDecline::Absent)
            })
        }
        fn node_id(&self) -> u64 {
            1
        }
    }

    /// Stand up a chunk-serving holder and return the asker's handle.
    async fn chunk_pair(service: Arc<ChunkServer>) -> Peers {
        chunk_pair_with(service, true).await.0
    }

    /// The asker's and the holder's handles; the holder speaks the chunk
    /// lane ALPN only if `holder_lanes` (else it is as one built before
    /// lanes).
    async fn chunk_pair_with(service: Arc<ChunkServer>, holder_lanes: bool) -> (Peers, Peers) {
        lane_pair(service, holder_lanes, false).await
    }

    /// [`chunk_pair_with`], with the asker's control dials held from the
    /// start (`hold_dials`; `release_dials` lets them go): nothing is
    /// connected until the test says so.
    async fn lane_pair(
        service: Arc<ChunkServer>,
        holder_lanes: bool,
        hold_asker_dials: bool,
    ) -> (Peers, Peers) {
        let topic = crate::topic_for(Some(&[8u8; 32]), "fs");
        let a = if holder_lanes {
            P2p::spawn(iroh::SecretKey::generate(), topic)
                .await
                .unwrap()
        } else {
            P2p::spawn_without_lanes(iroh::SecretKey::generate(), topic)
                .await
                .unwrap()
        };
        let b = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let (a_key, b_key) = (a.pubkey_hex(), b.pubkey_hex());
        let (a_addr, b_addr) = (a.addr(), b.addr());
        if hold_asker_dials {
            b.hold_dials();
        }
        let holder = Peers::new(a, 1);
        let asker = Peers::new(b, 2);
        let registry = vec![
            (1, a_key, serde_json::to_value(&a_addr).unwrap()),
            (2, b_key, serde_json::to_value(&b_addr).unwrap()),
        ];
        holder.refresh_registry(registry.clone());
        asker.refresh_registry(registry);
        let serving = holder.clone();
        tokio::spawn(async move { serving.serve(service).await });
        (asker, holder)
    }

    fn a_hash() -> [u8; 32] {
        [9u8; 32]
    }

    /// The longest body the test fetches accept.
    const TEST_MAX_LEN: u64 = 64 * 1024 * 1024;

    /// The directory's link fields as the authority core reads them.
    fn link_of(asker: &Peers) -> (bool, Option<Instant>, Option<u64>, u64) {
        let inner = asker.inner.as_ref().unwrap();
        let p = inner.peers.lock().unwrap();
        let p = &p[&1];
        (p.connected, p.last_seen, p.rtt_ms, *inner.links.borrow())
    }

    /// Wait for the ping that enrolment starts to bring the link up, so
    /// that nothing else writes the directory while a test looks at it.
    async fn settled_link(asker: &Peers) -> (bool, Option<Instant>, Option<u64>, u64) {
        let started = Instant::now();
        while !link_of(asker).0 && started.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            link_of(asker).0,
            "setup: the enrolment ping brings the link up"
        );
        // Past the ping's own bookkeeping.
        tokio::time::sleep(Duration::from_millis(200)).await;
        link_of(asker)
    }

    /// A chunk fetch is not link evidence (`Peer::connected`, `last_seen`
    /// and `rtt_ms` feed the authority core's redirect targets, promises
    /// and backup selection): not when it succeeds, errors or times out.
    #[tokio::test]
    async fn a_chunk_fetch_never_writes_the_link_evidence() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service.clone()).await;
        let before = settled_link(&asker).await;
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(link_of(&asker), before, "a success wrote the link");
        // A timeout: the holder answers after the asker's bound.
        let slow = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_secs(2));
        let asker2 = chunk_pair(slow).await;
        let before2 = settled_link(&asker2).await;
        let r = asker2
            .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(300))
            .await;
        assert!(r.is_err(), "setup: the fetch must time out");
        assert_eq!(link_of(&asker2), before2, "a timeout wrote the link");
        // An error: a body of length 0 fails the fetch.
        let bad = ChunkServer::new(Some(Vec::new()), Duration::ZERO);
        let asker3 = chunk_pair(bad).await;
        let before3 = settled_link(&asker3).await;
        assert!(asker3
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .is_err());
        assert_eq!(link_of(&asker3), before3, "a failed fetch wrote the link");
    }

    /// A chunk stream that fails on an open connection (here a body of
    /// length 0) leaves the pooled control connection alone: emptying its
    /// slot made `connection_alive` false, which a settle in its late
    /// window reads as an outage.
    #[tokio::test]
    async fn a_stream_scoped_chunk_error_leaves_the_control_slot() {
        let bad = ChunkServer::new(Some(Vec::new()), Duration::ZERO);
        let asker = chunk_pair(bad).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        let first = inner.p2p.pooled_connection_id(peer).await.unwrap();
        assert!(asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .is_err());
        assert_eq!(
            inner.p2p.pooled_connection_id(peer).await,
            Some(first),
            "a stream-scoped error replaced the control connection"
        );
        assert!(inner.p2p.connection_alive(peer).await);
        // A closed connection is redialed (this half checks the redial
        // only: `connection()` discards a closed connection itself).
        inner.p2p.close_pooled_connection(peer).await;
        let r = asker.request_chunk(1, &a_hash(), TEST_MAX_LEN).await;
        assert!(r.is_err(), "the body is still bad");
        assert_ne!(inner.p2p.pooled_connection_id(peer).await, Some(first));
    }

    /// The serving budget is held across the body write, and a write that
    /// does not finish is reset at the serve bound. The requester here
    /// asks for a body larger than the flow-control windows and never
    /// reads it.
    #[tokio::test]
    async fn the_serving_budget_spans_the_body_write_and_is_bounded() {
        let service = ChunkServer::new(Some(vec![7u8; 16 * 1024 * 1024]), Duration::ZERO);
        let (asker, holder) = chunk_pair_with(service.clone(), true).await;
        let inner = asker.inner.as_ref().unwrap();
        let addr = inner.peers.lock().unwrap().get(&1).unwrap().addr.clone();
        // The unread body leaves this connection silent, which a dial still
        // running to the peer (slow on a loaded host, from either side)
        // reads as stuck and closes it, failing the serve for a reason this
        // test is not about.
        for side in [&asker, &holder] {
            side.inner
                .as_ref()
                .unwrap()
                .p2p
                .stick_dials_after(Duration::from_secs(3600), None);
        }
        let conn = inner.p2p.test_connection(&addr).await.unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        // Measured from before the request: the serve's own 5 s start there.
        let started = Instant::now();
        crate::message::write_request(&mut send, None, &Payload::ChunkRequest { hash: a_hash() })
            .await
            .unwrap();
        send.finish().unwrap();
        // The serve takes its budget when the request reaches it, which a
        // loaded host can delay: wait for that event, not for a fixed time.
        let mut taken = None;
        while started.elapsed() < Duration::from_secs(20) {
            if service.held.load(AtomicOrder::SeqCst) == 1 {
                taken = Some(Instant::now());
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let taken = taken.expect("setup: the serve never took its budget");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        // The bound runs from the serve's start, just before
        // `taken`: only a look well inside it says anything.
        if taken.elapsed() < CHUNK_REQUEST_TIMEOUT - Duration::from_secs(1) {
            assert_eq!(
                service.held.load(AtomicOrder::SeqCst),
                1,
                "the budget was released while the body was still unread"
            );
        }
        while service.held.load(AtomicOrder::SeqCst) != 0
            && started.elapsed() < Duration::from_secs(20)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            service.held.load(AtomicOrder::SeqCst),
            0,
            "a body nobody reads kept its budget past the serve bound"
        );
        assert!(
            started.elapsed() < CHUNK_REQUEST_TIMEOUT + Duration::from_secs(3),
            "released later than the serve bound"
        );
        // The stream was reset, not left open.
        let mut sink = vec![0u8; 64 * 1024];
        let mut failed = false;
        for _ in 0..1024 {
            match recv.read(&mut sink).await {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        assert!(
            failed,
            "the unfinished body ended cleanly instead of being reset"
        );
    }

    /// One key holds at most `MAX_INBOUND_CONNS_PER_KEY` connections:
    /// one more closes the oldest, so a requester whose close frame was
    /// lost is not locked out, and no key multiplies its stream permits.
    #[tokio::test]
    async fn a_key_past_its_connection_cap_loses_its_oldest() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let addr = inner.peers.lock().unwrap().get(&1).unwrap().addr.clone();
        let mut conns = Vec::new();
        for _ in 0..MAX_INBOUND_CONNS_PER_KEY + 2 {
            let conn = inner
                .p2p
                .endpoint()
                .connect(addr.clone(), crate::message::ALPN)
                .await
                .unwrap();
            // A stream makes the holder's handler run for it.
            let (mut send, mut recv) = conn.open_bi().await.unwrap();
            crate::message::write_request(&mut send, None, &Payload::Ping { node_id: 2 })
                .await
                .unwrap();
            send.finish().unwrap();
            crate::message::read_payload(&mut recv).await.unwrap();
            conns.push(conn);
        }
        let started = Instant::now();
        while conns.iter().filter(|c| c.close_reason().is_none()).count()
            > MAX_INBOUND_CONNS_PER_KEY
            && started.elapsed() < Duration::from_secs(10)
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let open: Vec<bool> = conns.iter().map(|c| c.close_reason().is_none()).collect();
        assert_eq!(
            open.iter().filter(|o| **o).count(),
            MAX_INBOUND_CONNS_PER_KEY,
            "open: {open:?}"
        );
        assert!(
            !open[0] && !open[1] && open[open.len() - 1],
            "the oldest must go, the newest stay: {open:?}"
        );
    }

    /// Chunk streams on the control connection are capped, so bodies
    /// cannot take the holder's stream permits that renewals and
    /// heartbeats share: 16 fetches at once run four at a time.
    #[tokio::test]
    async fn chunk_streams_on_the_control_connection_are_capped() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(200));
        let asker = chunk_pair(service.clone()).await;
        // Lanes down: the streams all run on the control connection.
        asker.inner.as_ref().unwrap().p2p.hold_lane_dials();
        // Warm the connection, so the waves are not skewed by the dial.
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        service.peak.store(0, AtomicOrder::SeqCst);
        let hash = a_hash();
        let tasks: Vec<_> = (0..16)
            .map(|_| {
                let asker = asker.clone();
                tokio::spawn(async move { asker.request_chunk(1, &hash, TEST_MAX_LEN).await })
            })
            .collect();
        let mut results = Vec::new();
        for task in tasks {
            results.push(task.await.unwrap());
        }
        assert!(
            results.iter().all(|r| matches!(r, Ok(Ok(_)))),
            "queued fetches must all be served: {results:?}"
        );
        assert_eq!(
            service.peak.load(AtomicOrder::SeqCst),
            crate::endpoint::MAX_CONTROL_CHUNK_STREAMS as u32,
            "chunk streams on the control connection must be capped, and used up to the cap"
        );
    }

    /// A body longer than the caller's bound is refused before it is
    /// allocated: the holder announces 8 MiB on a file system whose chunks
    /// are 1 MiB.
    #[tokio::test]
    async fn a_body_above_the_bound_is_refused() {
        let service = ChunkServer::new(Some(vec![1u8; 8 * 1024 * 1024]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let err = asker
            .request_chunk(1, &a_hash(), 1024 * 1024)
            .await
            .expect_err("an 8 MiB body must not pass a 1 MiB bound");
        assert!(
            format!("{err:#}").contains("implausible chunk length"),
            "{err:#}"
        );
        // At the bound it passes.
        let ok = asker
            .request_chunk(1, &a_hash(), 8 * 1024 * 1024)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ok.data.len(), 8 * 1024 * 1024);
    }

    // ---- chunk lanes ------------------------------------------------

    fn holder_id(asker: &Peers) -> iroh::EndpointId {
        asker.inner.as_ref().unwrap().peers.lock().unwrap()[&1]
            .addr
            .id
    }

    fn holder_addr(asker: &Peers) -> iroh::EndpointAddr {
        asker.inner.as_ref().unwrap().peers.lock().unwrap()[&1]
            .addr
            .clone()
    }

    fn open_lanes(asker: &Peers) -> usize {
        let inner = asker.inner.as_ref().unwrap();
        inner
            .p2p
            .lane_ids(holder_id(asker))
            .iter()
            .flatten()
            .count()
    }

    /// Fetch two chunks at a time until `n` lanes are open.
    async fn lanes_up(asker: &Peers, n: usize) {
        let started = Instant::now();
        let hash = a_hash();
        while open_lanes(asker) < n && started.elapsed() < Duration::from_secs(20) {
            let (a, b) = tokio::join!(
                asker.request_chunk(1, &hash, TEST_MAX_LEN),
                asker.request_chunk(1, &hash, TEST_MAX_LEN)
            );
            a.unwrap().unwrap();
            b.unwrap().unwrap();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(open_lanes(asker), n, "the lanes did not come up");
    }

    async fn lane_wait_for(what: &str, mut done: impl FnMut() -> bool) {
        let started = Instant::now();
        while !done() && started.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(done(), "timed out waiting for {what}");
    }

    /// A chunk fetch is carried by a lane once one is open, and the first
    /// fetch to a peer does not wait for the lane's handshake.
    #[tokio::test]
    async fn chunks_go_on_lanes_once_they_are_open() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service.clone()).await;
        let inner = asker.inner.as_ref().unwrap();
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        let control = inner
            .p2p
            .pooled_connection_id(holder_id(&asker))
            .await
            .unwrap();
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let sent = |asker: &Peers| -> Vec<u64> {
            let inner = asker.inner.as_ref().unwrap();
            inner
                .p2p
                .lane_connections(holder_id(asker))
                .iter()
                .map(|c| c.stats().udp_rx.datagrams)
                .collect()
        };
        let before = sent(&asker);
        for _ in 0..8 {
            asker
                .request_chunk(1, &a_hash(), TEST_MAX_LEN)
                .await
                .unwrap()
                .unwrap();
        }
        let after = sent(&asker);
        assert!(
            before.iter().zip(&after).any(|(b, a)| a > b),
            "no chunk was carried by a lane"
        );
        assert_eq!(
            inner.p2p.pooled_connection_id(holder_id(&asker)).await,
            Some(control),
            "the control connection must be the one it was"
        );
        // The probe of a silent control connection looks at the lanes too:
        // one receiving proves the peer alive.
        assert!(
            inner.p2p.probe_others(holder_id(&asker)).await >= crate::endpoint::BULK_LANES,
            "lanes are among the connections a probe looks at"
        );
    }

    /// (test 1) A caller of the control connection is never handed a bulk
    /// connection, and a lane never a control one: a lane dial held open
    /// while requests run leaves the control slot on its ALPN, and a
    /// connection of the wrong ALPN is refused as a lane.
    #[tokio::test]
    async fn a_control_caller_never_gets_a_bulk_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        inner.p2p.hold_lane_dials();
        let hash = a_hash();
        let (a, b, ping) = tokio::join!(
            asker.request_chunk(1, &hash, TEST_MAX_LEN),
            asker.request_chunk(1, &hash, TEST_MAX_LEN),
            ping_within(&asker, Duration::from_secs(20)),
        );
        assert!(a.unwrap().is_ok() && b.unwrap().is_ok() && ping);
        lane_wait_for("a lane dial to start", || {
            inner.p2p.lane_dial_attempts() >= 1
        })
        .await;
        assert_eq!(open_lanes(&asker), 0, "setup: the lane dials are held");
        assert_eq!(
            inner.p2p.pooled_alpn(peer).await.as_deref(),
            Some(crate::message::ALPN),
            "the control slot must hold a control connection"
        );
        // A control-ALPN connection offered as a lane is refused.
        let wrong = inner
            .p2p
            .endpoint()
            .connect(holder_addr(&asker), crate::message::ALPN)
            .await
            .unwrap();
        let verdict = inner.p2p.install_lane_for_test(peer, 0, &wrong);
        assert_eq!(verdict, Err("not a chunk lane connection"));
        assert_eq!(open_lanes(&asker), 0, "the wrong connection was installed");
        // Released, the lanes come up and the control slot is unchanged.
        inner.p2p.release_lane_dials(16);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        assert_eq!(
            inner.p2p.pooled_alpn(peer).await.as_deref(),
            Some(crate::message::ALPN)
        );
    }

    /// (test 2) The chunk lane ALPN serves chunk requests and pings, and
    /// closes the connection on any other request without reaching the
    /// service.
    #[tokio::test]
    async fn the_lane_alpn_refuses_every_request_but_chunks_and_pings() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service.clone()).await;
        let inner = asker.inner.as_ref().unwrap();
        let addr = holder_addr(&asker);
        let others = [
            Payload::LeaseRequest {
                part: "p".into(),
                requester: 2,
                epoch_applied: None,
            },
            Payload::MutateRequest {
                part: "p".into(),
                requester: 2,
                req_id: 3,
                epoch_seen: 0,
                op: vec![1, 2, 3],
                rid: (2, 1, 9),
                acked_through: 8,
                deps: Vec::new(),
                pending: Vec::new(),
                proven_under: None,
                applied: 4,
                lock_tag: Vec::new(),
                settle: false,
                routed_gen: 7,
                touched_gen: u64::MAX,
                inbox_ever: true,
                echo: None,
                df: Default::default(),
            },
            Payload::ChunksDurable {
                from: 2,
                hashes: vec![[1u8; 32]],
                proven_under: Some((3, 1, Some("e".into()))),
            },
            Payload::LogSubscribe {
                part: "p".into(),
                requester: 2,
                req_id: 1,
                from: 0,
                stamp: Some(crate::message::WireStamp {
                    node: 2,
                    clock: 3,
                    honour: 4,
                }),
            },
            Payload::BackupAppend {
                holder: 2,
                req_id: 1,
                epoch: 1,
                config_version: 1,
                candidacy: 1,
                from: 0,
                txs: Vec::new(),
                through: 0,
                sent_ms: 0,
                expires_ms: 0,
                clock: 0,
            },
        ];
        for payload in others {
            let conn = inner
                .p2p
                .endpoint()
                .connect(addr.clone(), crate::message::BULK_ALPN)
                .await
                .unwrap();
            let (mut send, _recv) = conn.open_bi().await.unwrap();
            crate::message::write_request(&mut send, None, &payload)
                .await
                .unwrap();
            send.finish().unwrap();
            let closed = tokio::time::timeout(Duration::from_secs(10), conn.closed())
                .await
                .expect("the lane must close on a request it is not for");
            assert!(
                format!("{closed:?}").contains("chunk lane"),
                "closed for another reason: {closed:?}"
            );
        }
        assert_eq!(
            service.leases.load(AtomicOrder::SeqCst),
            0,
            "a lane request reached the service"
        );
        // The same lease request on the control ALPN does reach it.
        assert!(inner
            .p2p
            .request(
                addr.clone(),
                &Payload::LeaseRequest {
                    part: "p".into(),
                    requester: 2,
                    epoch_applied: None,
                },
            )
            .await
            .is_ok());
        assert_eq!(
            service.leases.load(AtomicOrder::SeqCst),
            1,
            "setup: control serves it"
        );
        // And a lane serves a ping and a chunk.
        let conn = inner
            .p2p
            .endpoint()
            .connect(addr, crate::message::BULK_ALPN)
            .await
            .unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        crate::message::write_request(&mut send, None, &Payload::Ping { node_id: 2 })
            .await
            .unwrap();
        send.finish().unwrap();
        assert!(matches!(
            crate::message::read_payload(&mut recv).await.unwrap(),
            Payload::Pong { .. }
        ));
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        crate::message::write_request(&mut send, None, &Payload::ChunkRequest { hash: a_hash() })
            .await
            .unwrap();
        send.finish().unwrap();
        assert!(matches!(
            crate::message::read_payload(&mut recv).await.unwrap(),
            Payload::ChunkResponse { .. }
        ));
    }

    /// (test 3) A key that is not enrolled is closed at accept with no
    /// registry read asked for and the refresh cooldown not armed, and a
    /// key removed between two streams is closed at the next.
    #[tokio::test]
    async fn the_lane_allowlist_is_checked_without_the_refresher() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let (asker, holder) = chunk_pair_with(service, true).await;
        let inner = asker.inner.as_ref().unwrap();
        let hinner = holder.inner.as_ref().unwrap();
        let asker_key = inner.p2p.pubkey_hex();
        // The enrolment pings (control connections) are over.
        let _ = settled_link(&asker).await;
        let refreshes = Arc::new(AtomicU32::new(0));
        {
            let refreshes = refreshes.clone();
            holder.set_refresher(Arc::new(move || {
                let refreshes = refreshes.clone();
                Box::pin(async move {
                    refreshes.fetch_add(1, AtomicOrder::SeqCst);
                })
            }));
        }
        // Not enrolled: the holder's allowlist loses the asker's key.
        hinner.p2p.set_allowed(std::iter::empty::<String>());
        let conn = inner
            .p2p
            .endpoint()
            .connect(holder_addr(&asker), crate::message::BULK_ALPN)
            .await
            .unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(10), conn.closed())
            .await
            .expect("an unenrolled key's lane must be closed at accept");
        assert!(format!("{closed:?}").contains("not allowed"), "{closed:?}");
        assert_eq!(
            refreshes.load(AtomicOrder::SeqCst),
            0,
            "a lane asked for a registry read"
        );
        assert_eq!(
            hinner.p2p.check(&asker_key),
            Decision::Refresh,
            "a lane armed the allowlist's refresh cooldown"
        );
        // Enrolled again: a lane works; removed between streams, the
        // next stream closes it.
        hinner.p2p.set_allowed([asker_key.clone()]);
        let conn = inner
            .p2p
            .endpoint()
            .connect(holder_addr(&asker), crate::message::BULK_ALPN)
            .await
            .unwrap();
        let (mut send, mut recv) = conn.open_bi().await.unwrap();
        crate::message::write_request(&mut send, None, &Payload::Ping { node_id: 2 })
            .await
            .unwrap();
        send.finish().unwrap();
        assert!(matches!(
            crate::message::read_payload(&mut recv).await.unwrap(),
            Payload::Pong { .. }
        ));
        hinner.p2p.set_allowed(std::iter::empty::<String>());
        let (mut send, _recv) = conn.open_bi().await.unwrap();
        let _ = crate::message::write_request(&mut send, None, &Payload::Ping { node_id: 2 }).await;
        let _ = send.finish();
        let closed = tokio::time::timeout(Duration::from_secs(10), conn.closed())
            .await
            .expect("a key removed between streams must be closed at the next");
        assert!(format!("{closed:?}").contains("not allowed"), "{closed:?}");
        assert_eq!(refreshes.load(AtomicOrder::SeqCst), 0);
    }

    /// (test 4) evict, close_all and reset_using each close the lanes and
    /// empty the lane map; a lane dial held across a reset does not
    /// install.
    #[tokio::test]
    async fn evict_close_all_and_reset_close_the_lanes() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        for how in ["evict", "close_all", "reset_using"] {
            lanes_up(&asker, crate::endpoint::BULK_LANES).await;
            let lanes = inner.p2p.lane_connections(peer);
            assert_eq!(lanes.len(), crate::endpoint::BULK_LANES, "{how}: setup");
            match how {
                "evict" => inner.p2p.evict_for_test(peer).await,
                "close_all" => {
                    inner.p2p.close_all_for_test().await;
                }
                _ => {
                    // The lost address that only the lanes used.
                    inner.p2p.reset_lanes_only_for_test().await;
                }
            }
            assert!(
                lanes.iter().all(|c| c.close_reason().is_some()),
                "{how} left a lane open"
            );
            assert_eq!(open_lanes(&asker), 0, "{how} left a lane in the map");
            // Let the control connection and the dial machinery settle.
            assert!(
                ping_within(&asker, Duration::from_secs(20)).await,
                "{how}: redial"
            );
        }
        // A lane dial held across a reset does not install.
        let started = inner.p2p.lane_dial_attempts();
        inner.p2p.hold_lane_dials();
        let counts = inner.p2p.want_lanes_for_test(&holder_addr(&asker), 1);
        lane_wait_for("the held lane dial", || {
            inner.p2p.lane_dial_attempts() > started
        })
        .await;
        inner.p2p.reset_lanes_only_for_test().await;
        inner.p2p.release_lane_dials(8);
        drop(counts);
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            open_lanes(&asker),
            0,
            "a dial overtaken by a reset installed its lane"
        );
    }

    /// (test 6) A lane is dialed only while the control slot holds an open
    /// connection; an inbound lane handshake is tracked and starts no
    /// probe.
    #[tokio::test]
    async fn a_lane_waits_for_the_control_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let (asker, holder) = lane_pair(service, true, true).await;
        let inner = asker.inner.as_ref().unwrap();
        let hinner = holder.inner.as_ref().unwrap();
        // No control connection yet (its dial is held): a wanted lane is
        // not dialed.
        let _counts = inner.p2p.want_lanes_for_test(&holder_addr(&asker), 2);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            inner.p2p.lane_dial_attempts(),
            0,
            "a lane was dialed with no control connection"
        );
        assert_eq!(open_lanes(&asker), 0);
        // With it open, the same wish is granted at the next ask. The
        // holder's own bookkeeping of the control handshake is over first.
        inner.p2p.release_dials(8);
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
        let probes = hinner.p2p.probes_started();
        let tracked = hinner.p2p.tracked_open();
        let _more = inner.p2p.want_lanes_for_test(&holder_addr(&asker), 0);
        lane_wait_for("the lanes", || open_lanes(&asker) == 2).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        // The holder tracked the two inbound lanes and probed nothing for
        // them.
        assert_eq!(
            hinner.p2p.tracked_open(),
            tracked + 2,
            "inbound lanes must be tracked"
        );
        assert_eq!(
            hinner.p2p.probes_started(),
            probes,
            "an inbound lane handshake raised a restart probe"
        );
    }

    /// A fetch that only queued behind the control connection's cap of
    /// chunk streams, and timed out there, says nothing about the
    /// connection: it starts no probe of it.
    #[tokio::test]
    async fn a_fetch_that_timed_out_queued_behind_the_stream_cap_starts_no_probe() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service.clone()).await;
        let inner = asker.inner.as_ref().unwrap();
        inner.p2p.hold_lane_dials();
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        service.hold_serves.store(true, AtomicOrder::SeqCst);
        let cap = crate::endpoint::MAX_CONTROL_CHUNK_STREAMS;
        let mut held = Vec::new();
        for _ in 0..cap {
            let asker = asker.clone();
            held.push(tokio::spawn(async move {
                asker.request_chunk(1, &a_hash(), TEST_MAX_LEN).await
            }));
        }
        lane_wait_for("the cap's worth of streams", || {
            service.in_flight.load(AtomicOrder::SeqCst) as usize == cap
        })
        .await;
        let probes = inner.p2p.probes_started();
        let got = asker
            .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(100))
            .await;
        assert!(
            got.is_err(),
            "setup: the fetch queues behind the cap and times out"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            inner.p2p.probes_started(),
            probes,
            "a fetch that never reached the connection started a probe of it"
        );
        service.hold_serves.store(false, AtomicOrder::SeqCst);
        service.release.add_permits(cap);
        for t in held {
            assert!(t.await.unwrap().unwrap().is_ok());
        }
    }

    /// (S4) A suspended node (`before_connect` refuses every ALPN but the
    /// control one) dials no lanes, so no failed dial grows a backoff or
    /// writes a log line; its fetches go on the control connection, and
    /// the lanes come when it resumes.
    #[tokio::test]
    async fn a_suspended_node_dials_no_lanes() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(20));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        inner.p2p.set_gossip(false);
        let hash = a_hash();
        for _ in 0..5 {
            let (a, b) = tokio::join!(
                asker.request_chunk(1, &hash, TEST_MAX_LEN),
                asker.request_chunk(1, &hash, TEST_MAX_LEN)
            );
            assert!(a.unwrap().is_ok() && b.unwrap().is_ok());
        }
        assert_eq!(
            inner.p2p.lane_dial_attempts(),
            0,
            "a suspended node dialed a lane"
        );
        inner.p2p.set_gossip(true);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
    }

    /// (tests 7 and 9) A dead lane with a live control connection: the lane
    /// is closed and dropped alone; the control connection, its liveness,
    /// the evict hook and the link evidence are untouched.
    #[tokio::test]
    async fn a_dead_lane_leaves_the_control_plane_alone() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        let evicts = Arc::new(AtomicU32::new(0));
        {
            let evicts = evicts.clone();
            inner.p2p.set_evict_hook(Arc::new(move |_| {
                evicts.fetch_add(1, AtomicOrder::SeqCst);
            }));
        }
        let _ = settled_link(&asker).await;
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let control = inner.p2p.pooled_connection_id(peer).await.unwrap();
        let link = link_of(&asker);
        assert!(
            inner.p2p.close_lane_for_test(peer, 0),
            "setup: a lane to kill"
        );
        // Fetches go on, over the live lane and the control connection.
        let hash = a_hash();
        for _ in 0..4 {
            asker
                .request_chunk(1, &hash, TEST_MAX_LEN)
                .await
                .unwrap()
                .unwrap();
        }
        assert_eq!(inner.p2p.pooled_connection_id(peer).await, Some(control));
        assert!(inner.p2p.connection_alive(peer).await);
        assert_eq!(
            evicts.load(AtomicOrder::SeqCst),
            0,
            "a lane death ran the evict hook"
        );
        assert_eq!(
            link_of(&asker),
            link,
            "a lane death wrote the link evidence"
        );
        assert!(
            inner
                .p2p
                .lane_connections(peer)
                .iter()
                .all(|c| c.close_reason().is_none()),
            "a dead lane stayed pooled"
        );
    }

    /// A host suspension aborts the lane tasks; the single-flight keys of
    /// a dial or a probe aborted before it ran (or mid-run) leave with
    /// them, so after the resume the lane is dialed and probed again.
    #[tokio::test]
    async fn a_quiesce_does_not_leak_the_lane_single_flight_keys() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        let addr = holder_addr(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        // A probe and a dial in flight (none polled yet: this is a
        // current-thread runtime), then the quiesce aborts them.
        inner.p2p.spawn_lane_probe_for_test(peer, 0);
        inner.p2p.quiesce_lanes_for_test();
        // An aborted task's future is dropped when the runtime next gets to
        // it.
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            inner.p2p.lane_flight_keys(),
            (0, 0),
            "an aborted dial or probe kept its single-flight key"
        );
        inner.p2p.spawn_lane_dial_for_test(&addr, 0);
        assert_eq!(
            inner.p2p.lane_flight_keys().0,
            1,
            "setup: a dial is in flight"
        );
        inner.p2p.quiesce_lanes_for_test();
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
        assert_eq!(inner.p2p.lane_flight_keys(), (0, 0));
        // Resumed: the lanes are dialed again, and a cancelled fetch
        // probes one.
        assert_eq!(open_lanes(&asker), 0, "setup: the quiesce closed the lanes");
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let probes = inner.p2p.lane_probes_started();
        let got = asker
            .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(10))
            .await;
        assert!(got.is_err(), "setup: the serve outlasts the timeout");
        assert!(
            inner.p2p.lane_probes_started() > probes,
            "the lane was not probed again after the quiesce"
        );
    }

    /// (test 8) A fetch cancelled on a healthy lane (a hedge won, a
    /// timeout) leaves the lane pooled, and 100 cancels dial nothing.
    #[tokio::test]
    async fn cancelled_fetches_do_not_unpool_a_healthy_lane() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(100));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let lanes = inner.p2p.lane_ids(peer);
        let dials = inner.p2p.lane_dial_attempts();
        let probes = inner.p2p.lane_probes_started();
        for _ in 0..100 {
            let got = asker
                .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(10))
                .await;
            assert!(got.is_err(), "setup: the serve outlasts the timeout");
        }
        assert!(
            inner.p2p.lane_probes_started() > probes,
            "a cancel starts a lane probe"
        );
        // The probes find the lanes alive: wait until none is running.
        lane_wait_for("the lane probes to finish", || {
            inner.p2p.lane_flight_keys().1 == 0
        })
        .await;
        assert_eq!(
            inner.p2p.lane_ids(peer),
            lanes,
            "a cancelled fetch unpooled a lane"
        );
        assert_eq!(
            inner.p2p.lane_dial_attempts(),
            dials,
            "cancels redialed lanes"
        );
        assert_eq!(
            inner.p2p.lane_in_flight(peer),
            0,
            "an in-flight counter leaked"
        );
    }

    /// (test 13) A holder without the lane ALPN: every fetch succeeds on
    /// the control connection, lane dials follow the backoff (not one per
    /// request), and nothing is read as a version mismatch or a stall.
    #[tokio::test]
    async fn a_holder_without_lanes_is_served_on_control_with_backed_off_dials() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(20));
        let (asker, _holder) = chunk_pair_with(service, false).await;
        let inner = asker.inner.as_ref().unwrap();
        let hash = a_hash();
        let started = Instant::now();
        let mut fetched = 0;
        while started.elapsed() < Duration::from_millis(1500) {
            let (a, b) = tokio::join!(
                asker.request_chunk(1, &hash, TEST_MAX_LEN),
                asker.request_chunk(1, &hash, TEST_MAX_LEN)
            );
            assert!(a.unwrap().is_ok() && b.unwrap().is_ok());
            fetched += 2;
        }
        assert!(fetched > 20, "setup: many fetches ({fetched})");
        assert_eq!(open_lanes(&asker), 0);
        // Two lanes, backing off from 100 ms toward 2 s: a handful of
        // attempts in 1.5 s, nowhere near one per fetch.
        let attempts = inner.p2p.lane_dial_attempts();
        assert!(
            (1..=2 * 6).contains(&attempts),
            "{attempts} lane dials for {fetched} fetches"
        );
        assert!(
            !inner.p2p.dial_stalled(),
            "a refused lane dial read as a stall"
        );
    }

    /// (test 15) An idle lane is closed by the requester, not while a
    /// fetch is in flight on it. No clock: the idle bound is given to each
    /// reap (the pool's own reaper keeps its 5 s one, far off), and the
    /// fetch in flight is held by the server until the test lets it go.
    #[tokio::test]
    async fn an_idle_lane_is_closed_and_a_busy_one_is_not() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(20));
        let asker = chunk_pair(service.clone()).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        // Not idle for an hour yet.
        assert_eq!(inner.p2p.reap_idle_lanes_now(Duration::from_secs(3600)), 0);
        // A fetch in flight on one lane, held by the server.
        service.hold_serves.store(true, AtomicOrder::SeqCst);
        let slow = {
            let asker = asker.clone();
            tokio::spawn(async move { asker.request_chunk(1, &a_hash(), TEST_MAX_LEN).await })
        };
        lane_wait_for("a fetch in flight on a lane", || {
            inner.p2p.lane_in_flight(peer) == 1
        })
        .await;
        // Everything not in flight counts as idle (a zero bound): only the
        // other lane may go.
        let reaped = inner.p2p.reap_idle_lanes_now(Duration::ZERO);
        assert_eq!(reaped, 1, "only the idle lane may be closed");
        assert_eq!(open_lanes(&asker), 1);
        service.release.add_permits(1);
        assert!(
            slow.await.unwrap().unwrap().is_ok(),
            "a fetch racing the close failed"
        );
        service.hold_serves.store(false, AtomicOrder::SeqCst);
        // Idle too, the other goes.
        assert_eq!(inner.p2p.reap_idle_lanes_now(Duration::ZERO), 1);
        assert_eq!(open_lanes(&asker), 0);
        assert_eq!(inner.p2p.lane_stats().idle_closed, 2);
        // A fetch after the close succeeds, and wants the lanes back.
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
    }

    /// (test 16) One key's lane connections past K: the oldest is closed.
    #[tokio::test]
    async fn a_key_past_its_lane_cap_loses_its_oldest_lane() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let addr = holder_addr(&asker);
        let mut conns = Vec::new();
        for _ in 0..crate::endpoint::BULK_LANES + 1 {
            let conn = inner
                .p2p
                .endpoint()
                .connect(addr.clone(), crate::message::BULK_ALPN)
                .await
                .unwrap();
            let (mut send, mut recv) = conn.open_bi().await.unwrap();
            crate::message::write_request(&mut send, None, &Payload::Ping { node_id: 2 })
                .await
                .unwrap();
            send.finish().unwrap();
            crate::message::read_payload(&mut recv).await.unwrap();
            conns.push(conn);
        }
        lane_wait_for("the oldest lane to be closed", || {
            conns[0].close_reason().is_some()
        })
        .await;
        assert!(
            conns[1..].iter().all(|c| c.close_reason().is_none()),
            "newer lanes must stay"
        );
    }

    /// A dial whose "is one due" check went stale (another dial installed
    /// the slot's lane in between) opens no connection: the holder would
    /// count it against its lane cap and close a live lane for it.
    #[tokio::test]
    async fn a_lane_dial_that_lost_the_race_leaves_the_lanes_alone() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let lanes = inner.p2p.lane_connections(peer);
        assert_eq!(lanes.len(), crate::endpoint::BULK_LANES, "setup");
        let dials = inner.p2p.lane_dial_attempts();
        for idx in 0..crate::endpoint::BULK_LANES {
            inner
                .p2p
                .spawn_lane_dial_for_test(&holder_addr(&asker), idx);
        }
        lane_wait_for("the lane dials to end", || {
            inner.p2p.lane_flight_keys().0 == 0
        })
        .await;
        assert_eq!(
            inner.p2p.lane_dial_attempts(),
            dials,
            "a slot that holds a lane was dialed again"
        );
        assert!(
            lanes.iter().all(|c| c.close_reason().is_none()),
            "the holder closed a live lane"
        );
    }

    /// Two requests that wait out one dial: neither is a round trip of the
    /// link, the one that finishes second included.
    #[tokio::test]
    async fn a_request_that_waited_out_the_dial_is_no_rtt_sample() {
        let service = ChunkServer::new(None, Duration::ZERO);
        let (asker, _holder) = lane_pair(service, true, true).await;
        const HELD: Duration = Duration::from_millis(400);
        let ((a, b), ()) = tokio::join!(
            async { tokio::join!(asker.ping_node(1), asker.ping_node(1)) },
            async {
                tokio::time::sleep(HELD).await;
                asker.inner.as_ref().unwrap().p2p.release_dials(16);
            }
        );
        assert!(a && b, "setup: both pings are answered");
        let rtt = asker
            .snapshot()
            .into_iter()
            .find(|p| p.node_id == 1)
            .expect("setup: the holder is enrolled")
            .rtt_ms;
        assert!(
            rtt.is_none_or(|ms| u128::from(ms) < HELD.as_millis()),
            "the dial was taken for the round trip: {rtt:?} ms"
        );
    }

    /// A failed exchange takes the link down: one begun before it came up
    /// again is no sample either.
    #[tokio::test]
    async fn a_request_begun_while_the_link_was_down_is_no_rtt_sample() {
        let service = ChunkServer::new(None, Duration::ZERO);
        // The asker's dials are held: only this test writes the link state.
        let (asker, _holder) = lane_pair(service, true, true).await;
        // A connection older than every exchange here.
        let conn = Instant::now();
        let note = |started: Instant, ok: bool| {
            asker.note_rtt(1, started, Some(conn), ok, PathKind::Unknown)
        };
        let rtt = || {
            asker
                .snapshot()
                .into_iter()
                .find(|p| p.node_id == 1)
                .expect("setup: the holder is enrolled")
                .rtt_ms
        };
        note(Instant::now(), true);
        assert_eq!(rtt(), None, "the exchange that brought the link up");
        let started = Instant::now();
        tokio::time::sleep(Duration::from_millis(20)).await;
        note(started, true);
        let sample = rtt().expect("setup: an exchange on a link already up");
        note(Instant::now(), false);
        let while_down = Instant::now();
        tokio::time::sleep(Duration::from_millis(sample + 40)).await;
        note(Instant::now(), true);
        note(while_down, true);
        assert_eq!(rtt(), Some(sample), "begun while the link was down");
    }

    /// A peer that restarted, or an idle connection that closed: the next
    /// request dials again, with no failed exchange before it.
    #[tokio::test]
    async fn a_request_that_dialled_again_is_no_rtt_sample() {
        let service = ChunkServer::new(None, Duration::ZERO);
        let (asker, _holder) = lane_pair(service, true, true).await;
        let p2p = &asker.inner.as_ref().unwrap().p2p;
        let rtt = || {
            asker
                .snapshot()
                .into_iter()
                .find(|p| p.node_id == 1)
                .expect("setup: the holder is enrolled")
                .rtt_ms
        };
        p2p.release_dials(1);
        assert!(asker.ping_node(1).await, "setup: the dial");
        assert!(asker.ping_node(1).await, "setup: a sample");
        assert!(rtt().is_some(), "setup: a sample");
        for conn in p2p.dialed_connections() {
            conn.close(0u32.into(), b"test");
        }
        const HELD: Duration = Duration::from_millis(400);
        let (answered, ()) = tokio::join!(asker.ping_node(1), async {
            tokio::time::sleep(HELD).await;
            p2p.release_dials(1);
        });
        assert!(answered, "setup: the ping is answered");
        assert!(
            rtt().is_some_and(|ms| u128::from(ms) < HELD.as_millis()),
            "the redial was taken for the round trip: {:?} ms",
            rtt()
        );
    }

    /// A node that enrolled again with a new key: the old link's round
    /// trip says nothing of the new one.
    #[tokio::test]
    async fn a_new_endpoint_key_drops_the_measured_round_trip() {
        let service = ChunkServer::new(None, Duration::ZERO);
        let (asker, _holder) = lane_pair(service, true, true).await;
        let old = asker.snapshot().into_iter().find(|p| p.node_id == 1);
        let old = old.expect("setup: the holder is enrolled");
        asker.note_rtt(1, Instant::now(), None, true, PathKind::Unknown);
        let started = Instant::now();
        tokio::time::sleep(Duration::from_millis(5)).await;
        asker.note_rtt(1, started, Some(started), true, PathKind::Unknown);
        let rtt = || {
            asker
                .snapshot()
                .into_iter()
                .find(|p| p.node_id == 1)
                .expect("setup: enrolled")
                .rtt_ms
        };
        assert!(rtt().is_some(), "setup: a sample");
        let enrol = |key: String, addr: &EndpointAddr| {
            asker.refresh_registry(vec![(1, key, serde_json::to_value(addr).unwrap())])
        };
        enrol(old.pubkey_hex.clone(), &old.addr);
        assert!(rtt().is_some(), "the same key keeps it");
        let key = iroh::SecretKey::generate().public();
        enrol(key.to_string(), &EndpointAddr::new(key));
        assert_eq!(rtt(), None);
    }

    /// (test 17) A lane closed under a fetch (mid-transfer): the fetch
    /// succeeds on the control connection, bytes intact.
    #[tokio::test]
    async fn a_lane_closed_mid_fetch_falls_back_to_control() {
        let data: Vec<u8> = (0..2 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
        let service = ChunkServer::new(Some(data.clone()), Duration::from_millis(300));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let control = inner.p2p.pooled_connection_id(peer).await.unwrap();
        let fetch = {
            let asker = asker.clone();
            tokio::spawn(async move { asker.request_chunk(1, &a_hash(), TEST_MAX_LEN).await })
        };
        lane_wait_for("the fetch on a lane", || {
            inner.p2p.lane_in_flight(peer) == 1
        })
        .await;
        for idx in 0..crate::endpoint::BULK_LANES {
            inner.p2p.close_lane_for_test(peer, idx);
        }
        let got = fetch.await.unwrap().unwrap().unwrap();
        assert_eq!(got.data, data, "the bytes must be the chunk's");
        // The failure was the lane's: the control plane is untouched.
        assert_eq!(
            inner.p2p.pooled_connection_id(peer).await,
            Some(control),
            "a lane failure replaced the control connection"
        );
        assert!(inner.p2p.connection_alive(peer).await);
        assert!(
            inner.p2p.lane_stats().fallbacks_to_control >= 1,
            "the fall back to control was not counted"
        );
        lane_wait_for("the lane counter", || inner.p2p.lane_in_flight(peer) == 0).await;
    }

    /// (test 18) Dropping a fetch at any point leaves the lane's in-flight
    /// counter and the server's charge at zero.
    #[tokio::test]
    async fn a_fetch_dropped_anywhere_releases_its_counter_and_the_charge() {
        let service = ChunkServer::new(Some(vec![3u8; 1024 * 1024]), Duration::from_millis(20));
        let asker = chunk_pair(service.clone()).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        for ms in [0u64, 1, 3, 6, 10, 15, 20, 25, 30, 40] {
            let _ = tokio::time::timeout(
                Duration::from_millis(ms),
                asker.request_chunk(1, &a_hash(), TEST_MAX_LEN),
            )
            .await;
            assert_eq!(
                inner.p2p.lane_in_flight(peer),
                0,
                "counter leaked at {ms} ms"
            );
        }
        lane_wait_for("the server's charge", || {
            service.held.load(AtomicOrder::SeqCst) == 0
        })
        .await;
    }

    /// (test 12) A lost local address that only a lane used: the lane is
    /// closed, the evict hook (the control plane's re-dial) does not run.
    #[tokio::test]
    async fn a_lane_that_lost_its_address_does_not_run_the_evict_hook() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(50));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = holder_id(&asker);
        let evicts = Arc::new(AtomicU32::new(0));
        {
            let evicts = evicts.clone();
            inner.p2p.set_evict_hook(Arc::new(move |_| {
                evicts.fetch_add(1, AtomicOrder::SeqCst);
            }));
        }
        lanes_up(&asker, crate::endpoint::BULK_LANES).await;
        let control = inner.p2p.pooled_connection_id(peer).await.unwrap();
        let (closed, _kept) = inner.p2p.reset_lanes_only_for_test().await;
        assert!(
            closed >= crate::endpoint::BULK_LANES,
            "setup: the lanes were closed ({closed})"
        );
        assert_eq!(open_lanes(&asker), 0);
        assert_eq!(
            evicts.load(AtomicOrder::SeqCst),
            0,
            "a lane's address loss ran the evict hook"
        );
        assert_eq!(inner.p2p.pooled_connection_id(peer).await, Some(control));
    }

    /// Two chunk fetches issued at once must overlap end to end.
    #[tokio::test]
    async fn concurrent_chunk_requests_are_served_in_parallel() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(300));
        let asker = chunk_pair(service.clone()).await;
        let hash = a_hash();
        let (x, y) = tokio::join!(
            asker.request_chunk(1, &hash, TEST_MAX_LEN),
            asker.request_chunk(1, &hash, TEST_MAX_LEN)
        );
        assert!(x.unwrap().is_ok() && y.unwrap().is_ok());
        assert_eq!(
            service.peak.load(AtomicOrder::SeqCst),
            2,
            "the two requests were serialized, not served concurrently"
        );
    }

    #[tokio::test]
    async fn sequential_and_concurrent_chunks_reuse_one_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        let first = inner.p2p.pooled_connection_id(peer).await.unwrap();
        let hash = a_hash();
        let (a, b) = tokio::join!(
            asker.request_chunk(1, &hash, TEST_MAX_LEN),
            asker.request_chunk(1, &hash, TEST_MAX_LEN)
        );
        assert!(a.unwrap().is_ok() && b.unwrap().is_ok());
        let after = inner.p2p.pooled_connection_id(peer).await.unwrap();
        assert_eq!(first, after, "all streams should share one QUIC connection");
    }

    #[tokio::test]
    async fn a_closed_pooled_connection_is_redialed_once() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        let first = inner.p2p.pooled_connection_id(peer).await.unwrap();
        inner.p2p.close_pooled_connection(peer).await;
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        let replacement = inner.p2p.pooled_connection_id(peer).await.unwrap();
        assert_ne!(
            first, replacement,
            "a closed pooled connection must be replaced"
        );
    }

    /// A pooled connection that was closed (by the peer, or the idle
    /// timeout) must not be handed out again: the pool's own strong
    /// handle kept `weak_handle().upgrade()` succeeding, so the next
    /// request (which, unlike a chunk fetch, does not retry) failed.
    #[tokio::test]
    async fn a_closed_pooled_connection_is_not_reused_by_a_request() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        // Not `ping_node`: that bounds the round trip by production's
        // `REQUEST_TIMEOUT` (500 ms), and both pings here have to pay for
        // a full QUIC handshake inside it — the first to dial at all, the
        // second to redial after the close. On a loaded host that
        // handshake alone can outrun 500 ms, which reads here as "the
        // request after a close failed" when nothing about the pool went
        // wrong. What this test is about is *which connection* the pool
        // hands out, so the bound is the same generous one the reconcile
        // test uses, and the identity checks below carry the claim.
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        let first = inner.p2p.pooled_connection_id(peer).await.unwrap();
        inner.p2p.close_pooled_connection(peer).await;
        assert!(
            ping_within(&asker, Duration::from_secs(20)).await,
            "the first request after a close must redial, not fail"
        );
        assert_ne!(Some(first), inner.p2p.pooled_connection_id(peer).await);
    }

    /// A dial slower than the caller's timeout must still finish: each
    /// request used to abandon its own dial when its 500 ms ran out and
    /// the next started over, so on a loaded host a handshake that needed
    /// more than that never completed.
    #[tokio::test]
    async fn a_dial_slower_than_the_request_timeout_still_completes() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        inner.p2p.inject_dial(Duration::from_millis(700), 0);
        let started = Instant::now();
        let mut answered = false;
        while !answered && started.elapsed() < Duration::from_secs(10) {
            answered = ping_within(&asker, Duration::from_millis(300)).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            answered,
            "every attempt abandoned the dial before it finished"
        );
    }

    /// A lost path is re-dialed until it is back: the evict hook's first
    /// re-dial fails, and nothing else is asking for the peer.
    #[tokio::test]
    async fn a_failed_redial_after_an_evict_is_retried() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
        inner.p2p.close_pooled_connection(peer).await;
        inner.p2p.inject_dial(Duration::ZERO, 2);
        inner.p2p.fire_evict_hook(peer);
        let started = Instant::now();
        let connected = |a: &Peers| a.inner.as_ref().unwrap().peers.lock().unwrap()[&1].connected;
        while !connected(&asker) && started.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            connected(&asker),
            "the peer was not re-dialed after the first re-dial failed"
        );
    }

    /// The same for gossip: a rejoin that fails is tried again.
    #[tokio::test]
    async fn a_failed_gossip_rejoin_is_retried() {
        let (holder, asker, _service) = pair(false).await;
        let holder_id = holder.node_addr().unwrap().id;
        let asker_id = asker.node_addr().unwrap().id;
        let _holder_rx = holder.join_topic(vec![asker_id]).await.unwrap();
        let _asker_rx = asker.join_topic(vec![holder_id]).await.unwrap();
        let inner = asker.inner.as_ref().unwrap();
        inner.p2p.inject_rejoin_failures(2);
        inner.p2p.fire_evict_hook(holder_id);
        let started = Instant::now();
        while inner.p2p.rejoins() < 3 && started.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            inner.p2p.rejoins() >= 3,
            "a failed rejoin was not tried again ({} attempts)",
            inner.p2p.rejoins()
        );
    }

    /// Poll `cond` for up to `secs` seconds.
    async fn wait_for(secs: u64, mut cond: impl FnMut() -> bool) -> bool {
        let started = Instant::now();
        while !cond() {
            if started.elapsed() > Duration::from_secs(secs) {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        true
    }

    /// A connection whose handshake finished after the pool was reset
    /// (here: the local addresses it may have used are gone) must not be
    /// installed: the dial no longer holds the gate, so the reset found
    /// the slot empty and the finished handshake was pooled after it.
    #[tokio::test]
    async fn a_reset_during_a_dial_discards_the_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        inner.p2p.hold_dials();
        let waiter = asker.clone();
        let ping = tokio::spawn(async move { ping_within(&waiter, Duration::from_secs(20)).await });
        assert!(wait_for(10, || inner.p2p.dials_started() == 1).await);
        inner.p2p.reset_using_for_test().await;
        inner.p2p.release_dials(1);
        assert!(
            !ping.await.unwrap(),
            "the caller got a connection from a dial that a reset overtook"
        );
        assert!(
            !inner.p2p.pooled_any(peer).await,
            "a dial begun before the reset was installed after it"
        );
        let dialed = inner.p2p.dialed_connections();
        assert_eq!(dialed.len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), dialed[0].closed())
                .await
                .is_ok(),
            "the discarded connection was left open"
        );
        assert_eq!(inner.p2p.dialing_entries(), 0);
    }

    /// A holder, a dialer and two connections the dial did not make.
    async fn stuck_dial_setup() -> (
        P2p,
        iroh::EndpointAddr,
        iroh::endpoint::Connection,
        iroh::endpoint::Connection,
    ) {
        let topic = crate::topic_for(Some(&[3u8; 32]), "fs");
        let holder = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        // Not enrolled with the holder through `Peers`, so the dialer
        // learns no address of the holder but the one dialed here.
        let dialer = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_id = holder.addr().id;
        let port = holder
            .addr()
            .addrs
            .iter()
            .find_map(|a| match a {
                iroh::TransportAddr::Ip(sa) => Some(sa.port()),
                _ => None,
            })
            .expect("the holder is bound");
        let holder = Peers::new(holder, 1);
        holder.refresh_registry(vec![(
            2,
            dialer.pubkey_hex(),
            serde_json::to_value(dialer.addr()).unwrap(),
        )]);
        let serving = holder.clone();
        tokio::spawn(async move { serving.serve(Arc::new(Recorder::default())).await });
        let holder_addr = iroh::EndpointAddr {
            id: holder_id,
            addrs: [iroh::TransportAddr::Ip(
                format!("127.0.0.1:{port}").parse().unwrap(),
            )]
            .into(),
        };
        let first = dialer.connect_for_test(holder_addr.clone()).await.unwrap();
        let second = dialer.connect_for_test(holder_addr.clone()).await.unwrap();
        (dialer, holder_addr, first, second)
    }

    /// A dial that runs long, with no connection to the peer holding an
    /// iroh-selected path, closes the peer's connections. iroh sends the
    /// first packets of a new connection to the peer's one selected path
    /// and re-selects it when a connection is added or a path event
    /// arrives, not when one is closed. After a lost address the
    /// connections left open (gossip's) could hold none of it while it was
    /// the lost address: every dial to the peer timed out for as long as
    /// they lived (`tests/addr_churn.rs`, 130 s and more under load).
    #[tokio::test]
    async fn a_dial_stuck_behind_connections_without_the_selected_path_closes_them() {
        let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
        let dialer = Arc::new(dialer);
        // None of them holds the selection; the dial is held and the
        // timer looks when told, so no clock is raced.
        dialer.stick_dials_by_hand(None);
        dialer.hold_dials();
        let ping = Payload::Ping { node_id: 2 };
        let asked = tokio::spawn({
            let dialer = dialer.clone();
            async move { dialer.request(holder_addr, &ping).await }
        });
        assert!(wait_for(10, || dialer.dials_started() == 1).await);
        // A look can land on a datagram still in flight from the setup
        // (that connection is live, then); a quiet one is closed at the
        // next.
        let mut looks = 0;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(30)
            && !(first.close_reason().is_some() && second.close_reason().is_some())
        {
            dialer.stuck_look();
            looks += 1;
            assert!(wait_for(10, || dialer.stuck_looks() == looks).await);
        }
        assert!(
            first.close_reason().is_some() && second.close_reason().is_some(),
            "connections without the selected path stayed open under a stuck dial"
        );
        dialer.release_dials(1);
        let _ = asked.await;
    }

    /// A slow dial while one connection holds the selected path closes
    /// nothing: the selection is valid, the dial is merely slow, and
    /// closing healthy connections would fail the peer's in-flight RPCs
    /// (`request` does not retry).
    #[tokio::test]
    async fn a_slow_dial_closes_nothing_while_a_connection_holds_the_selected_path() {
        let (dialer, holder_addr, selected, other) = stuck_dial_setup().await;
        dialer.stick_dials_after(Duration::from_millis(100), Some(selected.stable_id()));
        dialer.inject_dial(Duration::from_millis(600), 0);
        let ping = Payload::Ping { node_id: 2 };
        let answer = dialer.request(holder_addr, &ping).await;
        assert!(answer.is_ok(), "the dial did not complete: {answer:?}");
        // The stuck timer fired long ago (100 ms against a 600 ms dial).
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            selected.close_reason().is_none() && other.close_reason().is_none(),
            "a connection was closed while one held the selected path"
        );
    }

    /// A connection that comes up while the dial runs (the peer's own dial
    /// to us, which is what makes ours slow on a loaded host) may not hold
    /// the selected path yet: the look that first sees it closes nothing
    /// (`a_slow_peer_keeps_its_pooled_connection`, under load). One that
    /// then stays silent is closed at a later look, without waiting for
    /// the dial to end.
    #[tokio::test]
    async fn a_connection_made_during_a_slow_dial_is_judged_at_a_later_look() {
        let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
        let dialer = Arc::new(dialer);
        dialer.stick_dials_by_hand(None);
        dialer.hold_dials();
        let ping = Payload::Ping { node_id: 2 };
        let asked = tokio::spawn({
            let dialer = dialer.clone();
            let holder_addr = holder_addr.clone();
            async move { dialer.request(holder_addr, &ping).await }
        });
        assert!(wait_for(10, || dialer.dials_started() == 1).await);
        let during = dialer.connect_for_test(holder_addr.clone()).await.unwrap();
        dialer.stuck_look();
        assert!(wait_for(10, || dialer.stuck_looks() == 1).await);
        assert!(
            during.close_reason().is_none()
                && first.close_reason().is_none()
                && second.close_reason().is_none(),
            "a connection was closed at the look that first saw one come up"
        );
        // Silent from here on: closed at a later look, the dial still held.
        let mut looks = 1;
        let started = Instant::now();
        while started.elapsed() < Duration::from_secs(30) && during.close_reason().is_none() {
            dialer.stuck_look();
            looks += 1;
            assert!(wait_for(10, || dialer.stuck_looks() == looks).await);
        }
        assert!(
            during.close_reason().is_some(),
            "a silent connection that came up during the dial was never judged"
        );
        assert_eq!(dialer.dials_started(), 1);
        dialer.release_dials(1);
        let _ = asked.await;
    }

    /// A connection that received datagrams since the dial began is live
    /// and is kept, though it was open before the dial and holds no
    /// selected path.
    #[tokio::test]
    async fn a_connection_that_receives_during_a_slow_dial_is_not_closed_as_stuck() {
        let (dialer, holder_addr, first, _second) = stuck_dial_setup().await;
        let dialer = Arc::new(dialer);
        dialer.stick_dials_by_hand(None);
        dialer.hold_dials();
        let ping = Payload::Ping { node_id: 2 };
        let asked = tokio::spawn({
            let dialer = dialer.clone();
            async move { dialer.request(holder_addr, &ping).await }
        });
        assert!(wait_for(10, || dialer.dials_started() == 1).await);
        let rx = || first.stats().udp_rx.datagrams;
        let rx0 = rx();
        // The holder acknowledges this.
        let (mut send, _recv) = first.open_bi().await.unwrap();
        send.write_all(b"x").await.unwrap();
        assert!(wait_for(10, || rx() > rx0).await);
        dialer.stuck_look();
        assert!(wait_for(10, || dialer.stuck_looks() == 1).await);
        assert!(
            first.close_reason().is_none(),
            "a connection that received datagrams during the dial was closed as stuck"
        );
        dialer.release_dials(1);
        let _ = asked.await;
    }

    /// Lets `dialer` look `looks` times, while the peer is heard on each of
    /// `live` between the looks.
    async fn look_while_heard(dialer: &P2p, live: &[&iroh::endpoint::Connection], looks: usize) {
        for _ in 0..looks {
            for conn in live.iter().filter(|c| c.close_reason().is_none()) {
                let (mut send, mut recv) = conn.open_bi().await.unwrap();
                let ping = Payload::Ping { node_id: 2 };
                crate::message::write_request(&mut send, None, &ping)
                    .await
                    .unwrap();
                send.finish().unwrap();
                let answer = crate::message::read_payload(&mut recv).await.unwrap();
                assert!(matches!(answer, Payload::Pong { .. }));
            }
            let done = dialer.stuck_looks();
            dialer.stuck_look();
            assert!(wait_for(10, || dialer.stuck_looks() == done + 1).await);
        }
    }

    /// Has `dialer` dial the holder, and keeps that dial from the network.
    async fn held_dial(
        dialer: &Arc<P2p>,
        holder_addr: &iroh::EndpointAddr,
    ) -> tokio::task::JoinHandle<anyhow::Result<Payload>> {
        dialer.hold_dials();
        let started = dialer.dials_started();
        let asked = tokio::spawn({
            let (dialer, holder_addr) = (dialer.clone(), holder_addr.clone());
            let ping = Payload::Ping { node_id: 2 };
            async move { dialer.request(holder_addr, &ping).await }
        });
        assert!(wait_for(10, || dialer.dials_started() == started + 1).await);
        asked
    }

    /// Live connections, none of them with the selected path, keep every dial
    /// stuck for as long as they live: iroh sends it to an address that is gone.
    /// When one has timed out they go, chunk lanes too. Once, until a dial comes
    /// through: where only the peer reaches us, it is not cut off for each dial.
    #[tokio::test]
    async fn a_dial_that_timed_out_behind_live_connections_closes_them_once() {
        let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
        let lane = dialer.connect_lane_for_test(holder_addr.clone());
        let lane = lane.await.unwrap();
        let live = [&first, &second, &lane];
        let closed = || live.map(|conn| conn.close_reason().is_some());
        let dialer = Arc::new(dialer);
        dialer.stick_dials_by_hand(None);
        let asked = held_dial(&dialer, &holder_addr).await;
        look_while_heard(&dialer, &live, 3).await;
        assert_eq!(closed(), [false; 3], "closed before the dial had its time");
        assert!(asked.await.unwrap().is_err());
        // (iroh keeps the selection until the last one has closed.)
        assert_eq!(closed(), [true; 3], "dials stay stuck behind them");
        assert_eq!(dialer.live_cuts(), 1);

        let next = || dialer.connect_for_test(holder_addr.clone());
        let later = next().await.unwrap();
        let asked = held_dial(&dialer, &holder_addr).await;
        look_while_heard(&dialer, &[&later], 1).await;
        assert!(asked.await.unwrap().is_err());
        assert!(later.close_reason().is_none(), "the peer was cut off twice");
        assert_eq!(dialer.live_cuts(), 1);

        // After another address was lost, or a dial came through, they may.
        dialer.reset_using_for_test().await;
        let after_loss = next().await.unwrap();
        let asked = held_dial(&dialer, &holder_addr).await;
        look_while_heard(&dialer, &[&after_loss], 1).await;
        assert!(asked.await.unwrap().is_err());
        assert!(after_loss.close_reason().is_some());
        assert_eq!(dialer.live_cuts(), 2);

        let asked = held_dial(&dialer, &holder_addr).await;
        dialer.release_dials(1);
        asked.await.unwrap().unwrap();
        dialer.evict_for_test(holder_addr.id).await;
        let last = next().await.unwrap();
        let asked = held_dial(&dialer, &holder_addr).await;
        look_while_heard(&dialer, &[&last], 1).await;
        assert!(asked.await.unwrap().is_err());
        assert!(last.close_reason().is_some());
        assert_eq!(dialer.live_cuts(), 3);
    }

    /// With only connections left that have no selected path, as those the peer
    /// dialed, a dial that is slow and comes through closes none of them.
    #[tokio::test]
    async fn a_slow_dial_that_comes_through_closes_no_live_connection() {
        let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
        let dialer = Arc::new(dialer);
        dialer.stick_dials_by_hand(None);
        let asked = held_dial(&dialer, &holder_addr).await;
        // As many looks as in 3 s.
        look_while_heard(&dialer, &[&first, &second], 5).await;
        dialer.release_dials(1);
        asked.await.unwrap().unwrap();
        assert!(first.close_reason().is_none() && second.close_reason().is_none());
        assert_eq!(dialer.live_cuts(), 0);
    }

    /// Runs each write it is asked for, and answers when let.
    struct SlowWrites {
        /// The rids, in the order they arrived.
        asked: Mutex<Vec<(u64, u32, u64)>>,
        go: tokio::sync::Semaphore,
    }

    impl PeerService for SlowWrites {
        fn segment_published(&self, _: &str, _: u64, _: u64) {}
        fn lease_requested(
            &self,
            part: String,
            _: u64,
            _: Option<u64>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            Box::pin(async move {
                Payload::LeaseHandoff {
                    part,
                    epoch: 1,
                    released: false,
                    etag: None,
                    head_seq: None,
                }
            })
        }
        fn node_id(&self) -> u64 {
            1
        }
        fn mutate_requested(
            &self,
            _part: String,
            _requester: u64,
            req_id: u64,
            _epoch_seen: u64,
            _op: Vec<u8>,
            rid: (u64, u32, u64),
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
            self.asked.lock().unwrap().push(rid);
            Box::pin(async move {
                self.go.acquire().await.unwrap().forget();
                Payload::MutateReply {
                    req_id,
                    outcome: vec![1],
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
    }

    async fn ping_node_within(from: &Peers, to: u64) -> bool {
        let ping = Payload::Ping {
            node_id: from.inner.as_ref().unwrap().node_id,
        };
        let bound = Duration::from_secs(60);
        let answer = from.request_to_node_timeout(to, &ping, bound).await;
        matches!(answer, Ok(Payload::Pong { .. }))
    }

    /// A write of the peer that is under way on a connection a stuck dial
    /// closes ends without an answer, as on any broken connection. It is not
    /// refused: this node may have run it. Asked again under its id it goes over
    /// a new connection.
    #[tokio::test]
    async fn a_write_under_way_on_a_connection_that_is_cut_gets_no_answer() {
        let topic = crate::topic_for(Some(&[8u8; 32]), "fs");
        let spawn = || P2p::spawn(iroh::SecretKey::generate(), topic);
        let (here, there) = (spawn().await.unwrap(), spawn().await.unwrap());
        let registry: Vec<_> = [(1, &here), (2, &there)]
            .map(|(id, p2p)| {
                let addr = serde_json::to_value(p2p.addr()).unwrap();
                (id, p2p.pubkey_hex(), addr)
            })
            .into();
        let (here, there) = (Peers::new(here, 1), Peers::new(there, 2));
        here.refresh_registry(registry.clone());
        there.refresh_registry(registry);
        // From the start: this node may dial on its own when the peer has.
        let p2p = &here.inner.as_ref().unwrap().p2p;
        p2p.stick_dials_by_hand(None);
        p2p.hold_dials();
        let writes = Arc::new(SlowWrites {
            asked: Mutex::default(),
            go: tokio::sync::Semaphore::new(0),
        });
        tokio::spawn({
            let (here, writes) = (here.clone(), writes.clone());
            async move { here.serve(writes).await }
        });
        tokio::spawn({
            let there = there.clone();
            async move { there.serve(Arc::new(Recorder::default())).await }
        });
        let write = || {
            let there = there.clone();
            let payload = Payload::MutateRequest {
                part: "p".into(),
                requester: 2,
                req_id: 7,
                epoch_seen: 0,
                op: vec![1],
                rid: (2, 1, 9),
                acked_through: 0,
                deps: Vec::new(),
                pending: Vec::new(),
                proven_under: None,
                applied: 0,
                lock_tag: Vec::new(),
                settle: false,
                routed_gen: 0,
                touched_gen: 0,
                inbox_ever: false,
                echo: None,
                df: Default::default(),
            };
            tokio::spawn(async move {
                let bound = Duration::from_secs(60);
                there.request_to_node_timeout(1, &payload, bound).await
            })
        };
        let first = write();
        let asked = |n| {
            let writes = writes.clone();
            move || writes.asked.lock().unwrap().len() == n
        };
        assert!(wait_for(20, asked(1)).await, "the write never arrived");

        // (A first dial may have begun before the peer's connection was there.)
        let begin = Instant::now();
        while p2p.live_cuts() == 0 && begin.elapsed() < Duration::from_secs(40) {
            assert!(
                !ping_node_within(&here, 2).await,
                "a held dial came through"
            );
        }
        assert_eq!(p2p.live_cuts(), 1);
        let end = first.await.unwrap();
        assert!(end.is_err(), "a write that was cut off got {end:?}");

        let again = write();
        assert!(wait_for(20, asked(2)).await, "it was not asked again");
        writes.go.add_permits(2);
        let end = again.await.unwrap();
        assert!(matches!(end, Ok(Payload::MutateReply { .. })), "{end:?}");
        assert_eq!(*writes.asked.lock().unwrap(), [(2, 1, 9); 2]);
    }

    /// A dial that timed out closes no live connection when one of them, or a
    /// chunk lane, has the selected path, or when one came up during the dial.
    /// The peer may also have none: it is switched off, or shares only the
    /// bucket.
    #[tokio::test]
    async fn a_dial_that_timed_out_beside_a_good_path_closes_no_live_connection() {
        #[derive(Debug, Clone, Copy, PartialEq)]
        enum Case {
            Selected,
            SelectedByALane,
            CameUp,
            NoConnection,
        }
        async fn check(case: Case) {
            let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
            let lane = dialer.connect_lane_for_test(holder_addr.clone());
            let lane = lane.await.unwrap();
            let mut live = vec![first, second, lane];
            let dialer = Arc::new(dialer);
            dialer.stick_dials_by_hand(match case {
                Case::Selected => Some(live[1].stable_id()),
                Case::SelectedByALane => Some(live[2].stable_id()),
                Case::CameUp | Case::NoConnection => None,
            });
            if case == Case::NoConnection {
                live.drain(..).for_each(|c| c.close(0u32.into(), b"test"));
            }
            let asked = held_dial(&dialer, &holder_addr).await;
            if case == Case::CameUp {
                live.push(dialer.connect_for_test(holder_addr).await.unwrap());
                dialer.stuck_look();
                assert!(wait_for(10, || dialer.stuck_looks() == 1).await);
            }
            assert!(asked.await.unwrap().is_err());
            assert!(live.iter().all(|c| c.close_reason().is_none()), "{case:?}");
            assert_eq!(dialer.live_cuts(), 0, "{case:?}");
        }
        tokio::join!(
            check(Case::Selected),
            check(Case::SelectedByALane),
            check(Case::CameUp),
            check(Case::NoConnection),
        );
    }

    /// The same with iroh's real `paths()` / `is_selected()` check and no
    /// seam: two real endpoints, connections that are up over loopback
    /// have a selected path, and `unstick` closes none of them.
    #[tokio::test]
    async fn unstick_with_iroh_selected_paths_closes_nothing() {
        let (dialer, holder_addr, first, second) = stuck_dial_setup().await;
        let selected =
            |conn: &iroh::endpoint::Connection| conn.paths().iter().any(|path| path.is_selected());
        assert!(
            wait_for(10, || selected(&first) || selected(&second)).await,
            "iroh selected no path of a live loopback connection"
        );
        assert_eq!(dialer.unstick_for_test(holder_addr.id), 0);
        assert!(
            first.close_reason().is_none() && second.close_reason().is_none(),
            "unstick closed a connection while iroh had a selected path"
        );
    }

    /// The same for `close_all` (a goodbye or a suspension).
    #[tokio::test]
    async fn a_close_all_during_a_dial_discards_the_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        inner.p2p.hold_dials();
        let waiter = asker.clone();
        let ping = tokio::spawn(async move { ping_within(&waiter, Duration::from_secs(20)).await });
        assert!(wait_for(10, || inner.p2p.dials_started() == 1).await);
        inner.p2p.close_all("test goodbye").await;
        inner.p2p.release_dials(1);
        assert!(!ping.await.unwrap());
        assert!(
            !inner.p2p.pooled_any(peer).await,
            "a dial begun before close_all was installed after it"
        );
        let dialed = inner.p2p.dialed_connections();
        assert_eq!(dialed.len(), 1);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), dialed[0].closed())
                .await
                .is_ok()
        );
    }

    /// After the goodbye to a successor no new dial may start.
    #[tokio::test]
    async fn no_dial_starts_after_the_goodbye() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        tokio::time::timeout(Duration::from_secs(30), inner.p2p.close_for_successor())
            .await
            .unwrap();
        assert!(!ping_within(&asker, Duration::from_secs(5)).await);
        assert_eq!(inner.p2p.dials_started(), 0, "a dial began after goodbye");
    }

    /// One caller drops the slot, the dial it would have joined finishes
    /// and leaves the map, and the caller then dials again: two
    /// connections for one peer, the first orphaned. The caller is held
    /// between looking at the slot and looking at the dials.
    #[tokio::test]
    async fn racing_callers_share_one_dial_and_one_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        inner.p2p.hold_dials();
        let first = asker.clone();
        let one = tokio::spawn(async move { ping_within(&first, Duration::from_secs(20)).await });
        assert!(wait_for(10, || inner.p2p.dials_started() == 1).await);
        inner.p2p.arm_pause();
        let second = asker.clone();
        let two = tokio::spawn(async move { ping_within(&second, Duration::from_secs(20)).await });
        assert!(wait_for(10, || inner.p2p.paused_callers() == 1).await);
        // The first dial completes while the second caller is held.
        inner.p2p.release_dials(1);
        assert!(wait_for(10, || !inner.p2p.dialed_connections().is_empty()).await);
        tokio::time::sleep(Duration::from_millis(300)).await;
        inner.p2p.release_dials(8);
        inner.p2p.resume_paused();
        assert!(one.await.unwrap() && two.await.unwrap());
        assert_eq!(inner.p2p.dials_started(), 1, "a second dial began");
        let dialed = inner.p2p.dialed_connections();
        assert_eq!(dialed.len(), 1, "two connections for one peer");
        assert_eq!(
            inner.p2p.pooled_connection_id(peer).await,
            Some(dialed[0].stable_id())
        );
        assert!(dialed[0].close_reason().is_none());
    }

    /// A dial task that panics must not leave its entry in the map: every
    /// later caller would join a dial that is never answered.
    #[tokio::test]
    async fn a_panicking_dial_leaves_no_entry_behind() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        inner.p2p.inject_dial_panic();
        assert!(!ping_within(&asker, Duration::from_secs(5)).await);
        assert!(
            wait_for(5, || inner.p2p.dialing_entries() == 0).await,
            "the panicked dial's entry is still in the map"
        );
        assert!(ping_within(&asker, Duration::from_secs(20)).await);
    }

    /// A re-dial loop holds no strong handle between attempts and ends
    /// when the handle is gone: it used to keep the whole node alive for
    /// up to the give-up time.
    #[tokio::test]
    async fn a_redial_loop_does_not_keep_the_node_alive() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        inner.p2p.inject_dial(Duration::ZERO, usize::MAX / 2);
        inner.p2p.fire_evict_hook(peer);
        inner.p2p.fire_evict_hook(peer);
        let weak = Arc::downgrade(inner);
        // Let the loop run an attempt or two.
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(asker);
        assert!(
            wait_for(10, || weak.strong_count() == 0).await,
            "the loops still hold the node"
        );
    }

    /// [`Peers::ping_node`] with a caller-chosen bound, so a test can say
    /// "it answered" without also asserting production's 500 ms
    /// `REQUEST_TIMEOUT` on a host that may not make it.
    async fn ping_within(asker: &Peers, timeout: Duration) -> bool {
        let node_id = asker.inner.as_ref().unwrap().node_id;
        matches!(
            asker
                .request_to_node_timeout(1, &Payload::Ping { node_id }, timeout)
                .await,
            Ok(Payload::Pong { .. })
        )
    }

    /// Plan 30 §M13's "slow is not gone": requests to a peer that is
    /// merely slow to answer time out at the application level, and the
    /// liveness probe they trigger must find its QUIC stack answering —
    /// the pooled connection stays, and `connection_alive` stays true.
    #[tokio::test]
    async fn a_slow_peer_keeps_its_pooled_connection() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_secs(5));
        let asker = chunk_pair(service).await;
        let inner = asker.inner.as_ref().unwrap();
        let peer = inner.peers.lock().unwrap().get(&1).unwrap().addr.id;
        assert!(asker.ping_node(1).await);
        let first = inner.p2p.pooled_connection_id(peer).await.unwrap();
        let started = Instant::now();
        while started.elapsed() < crate::endpoint::PROBE_WINDOW + Duration::from_secs(1) {
            let got = asker
                .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(200))
                .await;
            assert!(got.is_err(), "the slow serve should have timed out");
        }
        assert_eq!(
            inner.p2p.pooled_connection_id(peer).await,
            Some(first),
            "a slow but live peer's connection was evicted"
        );
        assert!(asker.connection_alive(1).await);
    }

    #[tokio::test]
    async fn chunk_timeout_bounds_the_wait_and_server_work_releases() {
        let service = ChunkServer::new(Some(vec![1u8; 4096]), Duration::from_millis(150));
        let asker = chunk_pair(service.clone()).await;
        // Warm the pooled QUIC connection. Otherwise the deliberately
        // tiny timeout can expire during the first handshake before
        // server work starts, making the assertion below scheduler-
        // dependent instead of testing cancellation of an active serve.
        asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        let started = Instant::now();
        let got = asker
            .request_chunk_with_timeout(1, &a_hash(), TEST_MAX_LEN, Duration::from_millis(20))
            .await;
        assert!(got.is_err());
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "foreground read outlived its timeout"
        );
        assert_eq!(
            service.in_flight.load(AtomicOrder::SeqCst),
            1,
            "test did not time out an active serve"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if service.in_flight.load(AtomicOrder::SeqCst) == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed-out server work never released its serving slot");
    }

    /// The same, but both requests share one QUIC connection — which is
    /// what a peer does when its transport pools. Handling streams
    /// one-at-a-time inside the accept loop passes the test above (each
    /// dial gets its own connection) while still stalling every request
    /// behind the slowest stream here, and capping the cooperative
    /// cache's serving budget at one serve per peer.
    #[tokio::test]
    async fn two_streams_on_one_connection_are_served_concurrently() {
        let topic = crate::topic_for(Some(&[10u8; 32]), "fs");
        let holder_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let client_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_addr = holder_p2p.addr();
        let holder = Peers::new(holder_p2p, 1);
        holder.refresh_registry(vec![
            (
                1,
                holder.pubkey_hex().unwrap(),
                serde_json::to_value(&holder_addr).unwrap(),
            ),
            (
                2,
                client_p2p.pubkey_hex(),
                serde_json::to_value(client_p2p.addr()).unwrap(),
            ),
        ]);
        let service = ChunkServer::new(Some(vec![5u8; 4096]), Duration::from_millis(300));
        let serving = holder.clone();
        let svc = service.clone();
        tokio::spawn(async move { serving.serve(svc).await });

        let conn = client_p2p
            .endpoint()
            .connect(holder_addr, ALPN)
            .await
            .unwrap();
        let msg = Payload::ChunkRequest { hash: a_hash() };
        let mut pending = Vec::new();
        for _ in 0..2 {
            let (mut send, recv) = conn.open_bi().await.unwrap();
            crate::message::write_request(&mut send, None, &msg)
                .await
                .unwrap();
            send.finish().ok();
            pending.push(recv);
        }
        for mut recv in pending {
            let body = crate::message::read_payload(&mut recv).await.unwrap();
            assert!(
                matches!(
                    body,
                    Payload::ChunkResponse {
                        status: crate::message::ChunkStatus::Found,
                        ..
                    }
                ),
                "unexpected reply {body:?}"
            );
        }
        assert_eq!(
            service.peak.load(AtomicOrder::SeqCst),
            2,
            "streams on one connection were handled one at a time"
        );
    }

    /// overload-cascade-2: a handler whose requester gave up (dropped its
    /// side of the stream after a timeout) ends and frees its stream
    /// permit. Before, handlers waiting on the node's core held their
    /// permits past their requesters' timeouts, and once a connection's
    /// `MAX_CONCURRENT_STREAMS` were held nothing more from that peer was
    /// accepted — its renewals and heartbeats included.
    #[tokio::test]
    async fn a_handler_whose_requester_gave_up_frees_its_stream_permit() {
        let topic = crate::topic_for(Some(&[11u8; 32]), "fs");
        let holder_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let client_p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let holder_addr = holder_p2p.addr();
        let holder = Peers::new(holder_p2p, 1);
        holder.refresh_registry(vec![
            (
                1,
                holder.pubkey_hex().unwrap(),
                serde_json::to_value(&holder_addr).unwrap(),
            ),
            (
                2,
                client_p2p.pubkey_hex(),
                serde_json::to_value(client_p2p.addr()).unwrap(),
            ),
        ]);
        // Every chunk request waits (as a handler parked on the core would).
        let service = ChunkServer::new(Some(vec![5u8; 16]), Duration::from_secs(3_600));
        let serving = holder.clone();
        let svc = service.clone();
        tokio::spawn(async move { serving.serve(svc).await });
        let conn = client_p2p
            .endpoint()
            .connect(holder_addr, ALPN)
            .await
            .unwrap();
        let chunk = Payload::ChunkRequest { hash: a_hash() };
        for _ in 0..MAX_CONCURRENT_STREAMS + 4 {
            let (mut send, recv) = conn.open_bi().await.unwrap();
            crate::message::write_request(&mut send, None, &chunk)
                .await
                .unwrap();
            send.finish().ok();
            // The requester times out: it drops its side.
            drop(recv);
        }
        let ping = Payload::Ping { node_id: 2 };
        let answered = tokio::time::timeout(Duration::from_secs(10), async {
            let (mut send, mut recv) = conn.open_bi().await?;
            crate::message::write_request(&mut send, None, &ping).await?;
            send.finish().ok();
            crate::message::read_payload(&mut recv).await
        })
        .await;
        assert!(
            matches!(answered, Ok(Ok(Payload::Pong { .. }))),
            "a request after abandoned ones was not served: {answered:?}"
        );
    }

    /// A decline is a clean `None`, not a transport error: the caller
    /// must be able to tell "peer said no" from "peer is broken".
    #[tokio::test]
    async fn a_declined_chunk_request_is_a_miss_not_an_error() {
        let service = ChunkServer::new(None, Duration::ZERO);
        let asker = chunk_pair(service).await;
        let got = asker.request_chunk(1, &a_hash(), TEST_MAX_LEN).await;
        assert!(
            matches!(got, Ok(Err(crate::message::ChunkDecline::Absent))),
            "expected a clean miss with its reason, got {got:?}"
        );
    }

    /// Answers reconciliation rounds from a fixed owner set.
    struct ReconServer {
        set: crate::reconcile::KeySet,
        /// The owner's delta log and summary, when it serves replay.
        replay: Option<(crate::reconcile::DeltaLog, crate::reconcile::Summary)>,
    }

    impl PeerService for ReconServer {
        fn segment_published(&self, _part: &str, _seq: u64, _epoch: u64) {}
        fn lease_requested(
            &self,
            part: String,
            _requester: u64,
            _epoch_applied: Option<u64>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            Box::pin(async move {
                Payload::LeaseHandoff {
                    part,
                    epoch: 0,
                    released: false,
                    etag: None,
                    head_seq: None,
                }
            })
        }
        fn reconcile_requested(
            &self,
            queries: Vec<crate::reconcile::Query>,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            Box::pin(async move {
                let summary = crate::reconcile::Summary {
                    incarnation: 1,
                    seq: 1,
                    root: self.set.root_fingerprint(),
                    count: self.set.len() as u64,
                };
                Payload::ReconcileReply {
                    reply: crate::reconcile::respond(
                        &self.set,
                        summary,
                        &queries,
                        crate::reconcile::REPLY_BUDGET,
                    ),
                }
            })
        }
        fn replay_requested(
            &self,
            incarnation: u64,
            after_seq: u64,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Payload> + Send + '_>> {
            Box::pin(async move {
                let reply = match &self.replay {
                    Some((log, summary)) => crate::reconcile::respond_replay(
                        log,
                        *summary,
                        incarnation,
                        after_seq,
                        crate::reconcile::REPLAY_PAGE_BUDGET,
                    ),
                    None => crate::reconcile::ReplayReply::unavailable(),
                };
                Payload::ReplayReply { reply }
            })
        }
        fn node_id(&self) -> u64 {
            1
        }
    }

    /// A multi-round session over real QUIC frames: the initial sync of
    /// 50k keys pages through several MAX_FRAME-bounded replies and the
    /// mirror comes out exact.
    #[tokio::test]
    async fn a_reconciliation_session_converges_over_quic() {
        use crate::reconcile::{start_bits_for, KeySet, Session};
        let owner =
            KeySet::from_keys((0..50_000u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        let topic = crate::topic_for(Some(&[9u8; 32]), "fs");
        let a = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let b = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let (a_key, b_key) = (a.pubkey_hex(), b.pubkey_hex());
        let (a_addr, b_addr) = (a.addr(), b.addr());
        let holder = Peers::new(a, 1);
        let asker = Peers::new(b, 2);
        let registry = vec![
            (1, a_key.clone(), serde_json::to_value(&a_addr).unwrap()),
            (2, b_key, serde_json::to_value(&b_addr).unwrap()),
        ];
        holder.refresh_registry(registry.clone());
        asker.refresh_registry(registry);
        assert_eq!(asker.node_id_for_key(&a_key), Some(1));
        assert_eq!(asker.node_id_for_key(&"00".repeat(32)), None);
        let service = Arc::new(ReconServer {
            set: owner.clone(),
            replay: None,
        });
        tokio::spawn(async move { holder.serve(service).await });

        let mut mirror = KeySet::new();
        let mut session = Session::new(start_bits_for(owner.len()));
        while let Some(queries) = session.next_request(&mirror) {
            let reply = asker
                .request_to_node_timeout(
                    1,
                    &Payload::ReconcileRequest { queries },
                    Duration::from_secs(20),
                )
                .await
                .expect("reconcile round failed");
            let Payload::ReconcileReply { reply } = reply else {
                panic!("unexpected reply {reply:?}");
            };
            session.apply(&mut mirror, &reply).unwrap();
        }
        assert!(session.rounds > 1, "50k keys cannot fit one frame");
        assert!(mirror == owner);
    }

    /// Plan 47 P3 over real QUIC frames: a backlog of deltas pages through
    /// several replies and the mirror comes out exactly the owner's set;
    /// an owner without the log answers "unavailable" and a session over
    /// the same connection repairs the same gap.
    #[tokio::test]
    async fn delta_replay_pages_over_quic_and_falls_back_to_a_session() {
        use crate::reconcile::{
            encode_keys, start_bits_for, Delta, DeltaLog, KeySet, Mirror, Session, Summary,
            MAX_REPLAY_PAGES,
        };
        // 24 ticks of 1,500 adds each on top of a 20k-key set.
        let mut set =
            KeySet::from_keys((0..20_000u64).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15)));
        let start = set.clone();
        let mut log = DeltaLog::new(1 << 30, Duration::from_secs(600));
        for seq in 1..=24u64 {
            let base = set.root_fingerprint();
            let adds: Vec<u64> = (0..1_500u64)
                .map(|i| (seq * 10_000 + i).wrapping_mul(0xD6E8_FEB8_6659_FD93))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            for &k in &adds {
                set.insert(k);
            }
            log.push(
                Delta {
                    incarnation: 3,
                    seq,
                    base,
                    root: set.root_fingerprint(),
                    adds: encode_keys(0, &adds),
                    removes: Vec::new(),
                },
                std::time::Instant::now(),
            );
        }
        let summary = Summary {
            incarnation: 3,
            seq: 24,
            root: set.root_fingerprint(),
            count: set.len() as u64,
        };
        for with_log in [true, false] {
            let topic = crate::topic_for(Some(&[10u8; 32]), "fs");
            let a = P2p::spawn(iroh::SecretKey::generate(), topic)
                .await
                .unwrap();
            let b = P2p::spawn(iroh::SecretKey::generate(), topic)
                .await
                .unwrap();
            let (a_key, b_key) = (a.pubkey_hex(), b.pubkey_hex());
            let (a_addr, b_addr) = (a.addr(), b.addr());
            let holder = Peers::new(a, 1);
            let asker = Peers::new(b, 2);
            let registry = vec![
                (1, a_key, serde_json::to_value(&a_addr).unwrap()),
                (2, b_key, serde_json::to_value(&b_addr).unwrap()),
            ];
            holder.refresh_registry(registry.clone());
            asker.refresh_registry(registry);
            let service = Arc::new(ReconServer {
                set: set.clone(),
                replay: with_log.then(|| (log.clone(), summary)),
            });
            tokio::spawn(async move { holder.serve(service).await });

            let mut mirror = Mirror {
                keys: start.clone(),
                incarnation: Some(3),
                last_seq: 0,
                exact_seq: Some(0),
            };
            let (inc, mut after) = mirror.replay_point().unwrap();
            let mut pages = 0;
            let mut replayed = false;
            for _ in 0..MAX_REPLAY_PAGES {
                let reply = asker
                    .request_to_node_timeout(
                        1,
                        &Payload::ReplayRequest {
                            incarnation: inc,
                            after_seq: after,
                        },
                        Duration::from_secs(20),
                    )
                    .await
                    .expect("replay request failed");
                let Payload::ReplayReply { reply } = reply else {
                    panic!("unexpected reply {reply:?}");
                };
                if !reply.available {
                    break;
                }
                pages += 1;
                after = mirror.apply_replay(&reply.deltas, after).unwrap();
                if after >= reply.summary.seq {
                    replayed = mirror.matches(&reply.summary);
                    break;
                }
            }
            if with_log {
                assert!(replayed && pages > 1, "replayed={replayed} pages={pages}");
            } else {
                assert!(!replayed && pages == 0);
                let mut session = Session::new(start_bits_for(mirror.keys.len()));
                while let Some(queries) = session.next_request(&mirror.keys) {
                    let reply = asker
                        .request_to_node_timeout(
                            1,
                            &Payload::ReconcileRequest { queries },
                            Duration::from_secs(20),
                        )
                        .await
                        .expect("reconcile round failed");
                    let Payload::ReconcileReply { reply } = reply else {
                        panic!("unexpected reply {reply:?}");
                    };
                    session.apply(&mut mirror.keys, &reply).unwrap();
                }
            }
            assert!(mirror.keys == set, "with_log={with_log}");
        }
    }

    /// TTFB is measured to the control reply, so it tracks how long the
    /// holder took to answer and excludes the body transfer. The source
    /// selector needs these apart to learn goodput at all.
    #[tokio::test]
    async fn chunk_fetch_reports_time_to_the_reply_not_to_the_last_byte() {
        let service = ChunkServer::new(Some(vec![2u8; 4096]), Duration::from_millis(250));
        let asker = chunk_pair(service).await;
        let fetch = asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        assert!(
            fetch.ttfb >= Duration::from_millis(250),
            "ttfb {:?} does not include the holder's own latency",
            fetch.ttfb
        );

        let service = ChunkServer::new(Some(vec![2u8; 4096]), Duration::ZERO);
        let asker = chunk_pair(service).await;
        let fetch = asker
            .request_chunk(1, &a_hash(), TEST_MAX_LEN)
            .await
            .unwrap()
            .unwrap();
        assert!(
            fetch.ttfb < Duration::from_millis(250),
            "ttfb {:?} looks like a constant, not a measurement",
            fetch.ttfb
        );
    }

    /// Refreshing the registry must not list ourselves as a peer (we
    /// would otherwise dial our own endpoint on every lease wait) while
    /// still enrolling our own key so peers accept us.
    #[tokio::test]
    async fn refresh_excludes_self_but_enrolls_own_key() {
        let topic = crate::topic_for(Some(&[5u8; 32]), "fs");
        let p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let (own_key, own_addr) = (p2p.pubkey_hex(), p2p.addr());
        let peers = Peers::new(p2p, 1);
        peers.refresh_registry(vec![(
            1,
            own_key.clone(),
            serde_json::to_value(&own_addr).unwrap(),
        )]);
        assert!(peers.snapshot().is_empty(), "must not dial ourselves");
        assert!(
            peers.request_lease("p0", None).await.is_none(),
            "nobody else to ask"
        );
    }

    /// A different node enrolled under *our* key (mounts sharing a node
    /// key) stays in the roster, but it is really us: the initiating
    /// paths must see it as self and leave it out.
    #[tokio::test]
    async fn a_peer_sharing_our_key_is_self_and_not_a_remote() {
        let topic = crate::topic_for(Some(&[7u8; 32]), "fs");
        let p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let other = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let (own_key, own_addr) = (p2p.pubkey_hex(), p2p.addr());
        let (other_key, other_addr) = (other.pubkey_hex(), other.addr());
        let peers = Peers::new(p2p, 1);
        peers.refresh_registry(vec![
            (1, own_key.clone(), serde_json::to_value(&own_addr).unwrap()),
            (2, own_key, serde_json::to_value(&own_addr).unwrap()),
            (3, other_key, serde_json::to_value(&other_addr).unwrap()),
        ]);
        let listed: Vec<u64> = peers.snapshot().iter().map(|p| p.node_id).collect();
        assert_eq!(listed, vec![2, 3], "the shared-key node stays enrolled");
        assert!(peers.is_self_node(1), "our own id");
        assert!(peers.is_self_node(2), "a node sharing our endpoint key");
        assert!(!peers.is_self_node(3));
        assert!(!peers.is_self_node(99), "unknown ids are not self");
        let remote: Vec<u64> = peers.remote_snapshot().iter().map(|p| p.node_id).collect();
        assert_eq!(remote, vec![3]);
        assert!(!Peers::disabled().is_self_node(1));
    }

    /// A registry record whose address will not parse must not drop the
    /// peer from the allowlist: it can still dial us even if we cannot
    /// dial it.
    #[tokio::test]
    async fn unparseable_peer_address_is_skipped_but_still_allowed() {
        let topic = crate::topic_for(Some(&[6u8; 32]), "fs");
        let p2p = P2p::spawn(iroh::SecretKey::generate(), topic)
            .await
            .unwrap();
        let own = p2p.pubkey_hex();
        let peers = Peers::new(p2p, 1);
        let other = "cc".repeat(32);
        peers.refresh_registry(vec![
            (1, own, serde_json::json!({})),
            (2, other.clone(), serde_json::json!("not-an-addr")),
        ]);
        assert!(peers.snapshot().is_empty(), "undialable peer is not listed");
        assert_eq!(
            peers.inner.as_ref().unwrap().p2p.check(&other),
            Decision::Accept,
            "but it stays enrolled so it may dial us"
        );
    }
}
