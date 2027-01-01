//! [`Engine`]: one node — one identity, one metadata replica, one chunk
//! cache — and the background tasks that keep it a member of its cluster
//! (plan 31 §4, §4.1). [`Engine::open_view`] opens a [`View`] of it for a
//! frontend; a host ([`crate::EngineHost`], a daemon, a CSI engine pod)
//! runs any number of views of one engine, and any number of engines.
//!
//! Plan 31 C4c moved this out of the `constellation` binary, where it was
//! `NodeRuntime::start` (plan 21's per-node half of the old monolithic
//! `mount()`): the backend, `meta.json` and its E2E unlock, the replica's
//! bootstrap and pruned-past rebuild, node identity and incarnation, the
//! staging and chunk caches, the metadata tree, the conditional-write
//! probe, P2P, the periodic GC and completed-table prune, epochs,
//! designations, coop, the authority driver (the sync task) and every
//! ticker (registry and roster, designations, placement, open-orphan
//! holds, atime, the pruner), root adoption, kernel-invalidation
//! delivery, and the clean shutdown's drain. The daemon host keeps what
//! is a host's: the control socket and web UI, the FUSE sessions and
//! their threads, `daemon.lock`/`daemon.pid`, signals.
//!
//! Environment knobs are read where they always were (`CONSTELLATION_*`,
//! documented at each read); an [`EngineConfig`] field overrides one only
//! where it says so.

use crate::view::{
    FsDependencies, HandleTableSnapshot, QuotaCache, SyncHandle, View, ViewHandoff, ViewSpec,
};
use crate::{
    coop, designation, epoch, forward, kernel_inval, lease, pin, placement, reintegrate, shipper,
    snapshot, staging, writeback,
};
use anyhow::{bail, Context, Result};
use constellation_fs_core::cache::{CacheVerify, DiskCache};
use constellation_meta::Meta;
use constellation_platform::{CredentialSource, HostServices};
use constellation_store_s3::{ChunkStore, FsMeta};
use constellation_vfs::{FrontendCaps, FrontendEvents, OpWatch};
use replicix_chunkfmt::CompressionSetting;
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use zeroize::Zeroizing;

/// Where an E2E filesystem's passphrase comes from.
pub enum PassphraseSource {
    /// Collected by the host already (a daemon asks in the foreground,
    /// before it forks away from the terminal).
    Given(Zeroizing<String>),
    /// Asked for only if the filesystem turns out to be encrypted (an
    /// environment variable, a terminal prompt, a CSI secret).
    Ask(Box<dyn FnOnce() -> Result<Zeroizing<String>> + Send>),
    /// None: an encrypted filesystem fails to start.
    Absent,
}

/// A host's hook into startup's phases (the daemon's `startup` watchdog
/// names the phase a stuck startup is in).
pub type PhaseHook = Arc<dyn Fn(&str) + Send + Sync>;

fn phase(hook: &Option<PhaseHook>, name: &str) {
    match hook {
        Some(hook) => hook(name),
        None => tracing::info!(phase = name, "engine startup phase"),
    }
}

/// The refusal to start a node that has left, saying what would go with its
/// store: whoever owns the state dir decides by it whether to delete it.
fn departed(meta: &Meta, why: String) -> anyhow::Error {
    use constellation_control::proto::types::{LEFT_STORE_EMPTY, LEFT_STORE_HOLDS};
    let held = match meta.unshipped() {
        Ok(held) if held.is_empty() => LEFT_STORE_EMPTY.to_string(),
        Ok(held) => format!("{LEFT_STORE_HOLDS}{held}"),
        Err(e) => format!("{LEFT_STORE_HOLDS}what cannot be read ({e})"),
    };
    anyhow::anyhow!("{why}\n{held}")
}

/// The refusal to start a node whose registry record is retired.
fn retired(meta: &Meta, node: u64) -> anyhow::Error {
    departed(
        meta,
        format!(
            "node {node} is retired in the registry; use a fresh --state-dir to re-enroll under \
             a new id"
        ),
    )
}

/// Everything that opens one node of one filesystem (plan 31 §4): what
/// the daemon's `mount` flags and the registry say about it.
pub struct EngineConfig {
    /// `s3://bucket/prefix`, `file:///path`, or an absolute path.
    pub backend: String,
    /// The node's local state (replica, caches, staging); `None`: the
    /// host's state dir for the filesystem's UUID ([`default_state_dir`]).
    pub state_dir: Option<PathBuf>,
    /// Start only as this node, with the store it has in the state directory: never
    /// make a new one, nor use another node's.
    pub only_node: Option<u64>,
    /// Chunk-cache bytes (`--cache-size`), capped by the host's share.
    pub cache_size: u64,
    /// Staging bytes; `None`: `CONSTELLATION_STAGING_BUDGET`, else a
    /// quarter of the cache.
    pub staging_budget: Option<u64>,
    /// `--cache-verify admit|always` (plan 38 §2.3): whether a disk-cache
    /// read re-hashes the file it read. `None`:
    /// `CONSTELLATION_CACHE_VERIFY`, else `admit`.
    pub cache_verify: Option<CacheVerify>,
    /// `--fsync-mode s3`.
    pub fsync_s3: bool,
    /// Plan 39: `--fsync-timeout`, the opt-in soft bound on how long an
    /// `fsync` waits for an unreachable S3. `None` (no flag):
    /// `CONSTELLATION_FSYNC_TIMEOUT`, else wait forever; `Some(None)`: an
    /// explicit `hard` (`0`/`off`/`hard`), which the environment does not
    /// override; `Some(Some(t))`: soft, `t`.
    pub fsync_timeout: Option<Option<std::time::Duration>>,
    /// `--cto strict`.
    pub cto_strict: bool,
    /// `--locks cluster` (`Some(true)`) / `local` (`Some(false)`) /
    /// neither (cluster when P2P runs).
    pub locks: Option<bool>,
    pub initial_write_mode: writeback::WriteMode,
    /// `--read-only-member` (fixed on the state dir's first start).
    pub read_only_member: bool,
    pub atime_mode: crate::atime::AtimeMode,
    pub passphrase: PassphraseSource,
    /// The local E2E pin `meta.json` is held against; `None` skips it.
    pub pin_target: Option<crate::e2e_pin::PinTarget>,
    /// The engine's S3 credentials (plan 31 §9.8).
    pub credentials: CredentialSource,
    /// The version this node publishes in the registry.
    pub version: String,
    /// The tokio runtime the engine runs on; `None`: the one this call is
    /// made in the context of (`Handle::try_current`). An
    /// [`crate::EngineHost`] sets its own. Startup blocks on it, so
    /// [`Engine::start`] must not be called from one of its workers.
    pub runtime: Option<tokio::runtime::Handle>,
    pub on_phase: Option<PhaseHook>,
    /// The space-accounting service's knobs (plan 32 §6.3); `None`:
    /// `CONSTELLATION_SNAPACCT*` ([`crate::snapacct::SnapAcctConfig::from_env`]).
    pub snapacct: Option<crate::snapacct::SnapAcctConfig>,
    /// What [`Engine::preopen`] opened ahead of this start (used if it
    /// opened this `backend`).
    pub preopened: Option<Preopened>,
}

/// What an engine start can open before it holds its state dir
/// ([`Engine::preopen`]): the backend's client, its conditional-write
/// probe and the P2P endpoint — everything of the start that needs
/// neither `meta.db` nor the node's identity in it.
pub struct Preopened {
    url: String,
    backend: Arc<dyn object_store::ObjectStore>,
    backend_info: crate::backend::BackendInfo,
    caps: replicix_objcas::Capabilities,
    p2p: Option<crate::p2p::BoundP2p>,
}

#[cfg(test)]
impl Preopened {
    /// `backend` as the S3 bucket `url`, so that several engines of one test
    /// share a store that enforces conditional writes.
    pub(crate) async fn for_test(url: &str, backend: Arc<dyn object_store::ObjectStore>) -> Self {
        let caps = ChunkStore::new(backend.clone())
            .probe_conditional_writes()
            .await
            .expect("probe the backend");
        Self {
            url: url.to_string(),
            backend,
            backend_info: crate::backend::BackendInfo {
                kind: crate::backend::BackendKind::S3,
                url: url.to_string(),
                s3: None,
            },
            caps,
            p2p: None,
        }
    }
}

impl EngineConfig {
    /// `backend` with the daemon's defaults: a 10 GiB cache, `fsync`
    /// local, `cto` bounded, write-through, atime off, the AWS chain.
    pub fn new(backend: impl Into<String>) -> Self {
        Self {
            backend: backend.into(),
            state_dir: None,
            only_node: None,
            cache_size: 10 * 1024 * 1024 * 1024,
            staging_budget: None,
            cache_verify: None,
            fsync_s3: false,
            fsync_timeout: None,
            cto_strict: false,
            locks: None,
            initial_write_mode: writeback::WriteMode::Through,
            read_only_member: false,
            atime_mode: crate::atime::AtimeMode::Off,
            passphrase: PassphraseSource::Absent,
            pin_target: None,
            credentials: CredentialSource::AwsDefaultChain,
            version: env!("CARGO_PKG_VERSION").to_string(),
            runtime: None,
            on_phase: None,
            snapacct: None,
            preopened: None,
        }
    }
}

/// `<data dir>/<uuid>` (the host's `Dirs::state_dir`); without a `HOME`,
/// relative to the working directory, as ever.
pub fn default_state_dir(host: &HostServices, meta: &FsMeta) -> PathBuf {
    let uuid = meta.uuid.to_string();
    host.dirs
        .state_dir(&uuid)
        .unwrap_or_else(|_| PathBuf::from(".local/share/constellation").join(uuid))
}

/// A frontend's [`FrontendEvents`] that exists only once the frontend
/// does: a FUSE session's notifier is born with the mount, and the mount
/// needs the view first. Invalidations before [`Self::set`] are dropped
/// (nothing can be cached yet).
#[derive(Default)]
pub struct DeferredEvents {
    events: OnceLock<Arc<dyn FrontendEvents>>,
    /// The kernel has pages from before (a mount that is handed over).
    resumed: bool,
}

impl DeferredEvents {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// For a mount that this process takes over: until the frontend exists, its
    /// kernel cannot be told to drop the pages that it has.
    pub fn resumed() -> Arc<Self> {
        Arc::new(Self {
            resumed: true,
            ..Self::default()
        })
    }

    /// Deliver to `events` from now on (the first call wins).
    pub fn set(&self, events: Arc<dyn FrontendEvents>) {
        let _ = self.events.set(events);
    }
}

impl FrontendEvents for DeferredEvents {
    fn invalidate(&self, batch: &[constellation_vfs::Invalidation]) {
        if let Some(events) = self.events.get() {
            events.invalidate(batch);
        }
    }

    fn undelivered(&self, batch: &[constellation_vfs::Invalidation]) {
        if let Some(events) = self.events.get() {
            events.undelivered(batch);
        }
    }

    fn suspect_all(&self) {
        if let Some(events) = self.events.get() {
            events.suspect_all();
        }
    }

    /// ADR-92: before the frontend of a new mount exists its kernel holds no
    /// page of any file, so there is nothing to write back or drop. That of a
    /// resumed mount may have pages, dirty ones too, and nobody can tell it.
    fn launder(
        &self,
        ino: constellation_vfs::Ino,
        purpose: constellation_vfs::LaunderPurpose,
    ) -> constellation_vfs::Laundered {
        match self.events.get() {
            Some(events) => events.launder(ino, purpose),
            None if self.resumed => constellation_vfs::Laundered::NotDelivered,
            None => constellation_vfs::Laundered::Delivered,
        }
    }
}

/// One open view, as [`Engine::views`] lists it.
#[derive(Debug, Clone)]
pub struct ViewInfo {
    pub id: u64,
    /// `ViewSpec::root` as given.
    pub root: String,
    pub labels: BTreeMap<String, String>,
    pub since: Instant,
}

struct OpenView {
    info: ViewInfo,
    /// The spec it resolved to (`Engine::export_view`).
    resolved: ViewSpec,
    quota_cache: QuotaCache,
    /// The view's cached subtree cap (`View::cached_subtree_quota`).
    subtree_quota_cache: QuotaCache,
    /// A `--rw --ephemeral` clone, removed when the view closes.
    ephemeral_clone: Option<String>,
}

/// Env: `CONSTELLATION_FAULT_FORWARD_REPLY_DELAY_MS`, milliseconds
/// (default 0 = no delay, and no `tokio::time::sleep` call at all).
///
/// Fault injection only (plan 30 M0) — no other code path reads this.
/// Delays a forwarded mutation's reply on the *holder* side
/// (`SyncRequest::Mutate` below), after the op has already executed and
/// the keepers lock has been released, so the delay races only the
/// requester's own `CONSTELLATION_FORWARD_TIMEOUT_MS` deadline and
/// blocks nothing else on this node. This reproduces bug A
/// (`docs/plans/v1/done/30-write-path-resilience-and-scale-out.md`
/// §1.1): the requester's forward times out, `request_mutate_with` maps
/// that to `Busy`, `mutate_op_rebasable` falls back to acquiring the
/// lease, and it re-executes locally an op the holder already applied.
///
/// A `SIGSTOP`-based trigger cannot do this deterministically: the
/// holder's `HandOff` arm and a forwarded execution race for the same
/// keepers lock, so freezing the process can freeze the handoff instead
/// of the reply. Read once: this is on the per-forward hot path.
fn fault_forward_reply_delay_ms() -> u64 {
    static DELAY_MS: OnceLock<u64> = OnceLock::new();
    *DELAY_MS.get_or_init(|| {
        std::env::var("CONSTELLATION_FAULT_FORWARD_REPLY_DELAY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    })
}

/// Ceiling of the sync task's idle poll backoff, in milliseconds
/// (`CONSTELLATION_SYNC_IDLE_MAX_MS`). `CONSTELLATION_SYNC_INTERVAL_MS`
/// is the floor.
///
/// 10 s rather than the 30 s plan 26 first chose. The ceiling was set high
/// because the idle probe was 16 GETs wide and therefore expensive to
/// repeat; narrowing it to one (`shipper::TAIL_PROBE_IDLE`) makes a 10 s
/// ceiling cost 8,640 requests/node/partition/day against 46,080 for the
/// 30 s/16-wide pairing — 5.3× cheaper *and* three times fresher. With
/// P2P down this is the freshness bound, so it is worth spending the
/// saving on latency rather than banking it.
const SYNC_IDLE_MAX_MS: u64 = 10_000;

/// What an unfinished unmount adds to "start the node again". A node that ran on while the main
/// node's machine lost power or crashed can show old contents once that one is the main node
/// again; in any other case it may have the only copy of changes, and has to start. `holder`:
/// who holds the lease as far as this node knows, if another node.
fn not_after_a_loss(holder: Option<u64>) -> String {
    let now = holder.map_or_else(String::new, |holder| {
        format!(" (as far as this node knows, node {holder} holds the lease now)")
    });
    format!(
        "If another node was the main node{now}, its machine lost power or crashed while this \
         node ran, and it has been the main node again since: don't start this node again; keep the \
         directory and see the docs, section \"After a power cut: which node to start first\". \
         In every other case start this node again."
    )
}

/// What an exiting node leaves behind ([`Engine::left_unshipped`]).
#[derive(Debug)]
struct Left {
    /// All of it, in words.
    what: String,
    /// What this node's next start does about it.
    then: &'static str,
    /// The changes of files among it that only this node has.
    changes: u64,
}

/// One node (see the module doc).
pub struct Engine {
    host: HostServices,
    profile: crate::EngineProfile,
    allotment: crate::ResourceBudget,
    node_id: u64,
    /// Plan 30 §M2: this node's incarnation (bumped once, before serving,
    /// in `Engine::start`). Part of every rid it allocates.
    incarnation: u32,
    /// Plan 30 §M2: the next `seq` to allocate within this incarnation,
    /// shared with every view's `SyncHandle`, so rid allocation is unique
    /// across views. Volatile — the incarnation bump keeps that safe.
    next_rid_seq: Arc<AtomicU64>,
    fsmeta: FsMeta,
    /// The cookie key and the listing hint cache every view shares.
    listing: Arc<crate::view::Listing>,
    backend_url: String,
    state_dir: PathBuf,
    meta: Arc<Meta>,
    store: Arc<ChunkStore>,
    cache: Arc<DiskCache>,
    /// The published tree's node cache: its progress counter is how the
    /// shutdown drain tells a slow final publish from a stuck one.
    tree_nodes: Arc<constellation_store_s3::NodeCache>,
    compression: CompressionSetting,
    snapshots: Arc<snapshot::SnapshotManager>,
    /// Plan 32 Step 0.1: every snapshot row write, routed to the
    /// root-lease holder.
    snapshot_batches: Arc<crate::snapshot_batch::SnapshotBatcher>,
    /// Plan 32 Steps 3.2–3.3: the snapshot scheduler (its ticker runs on
    /// every node; one leads).
    snapsched: Arc<crate::snapsched::Scheduler>,
    staging_dir: PathBuf,
    staging_budget: Arc<staging::StagingBudget>,
    lease_mode: replicix_objcas::LeaseMode,
    /// The authority core's lease state, mirrored for the views' fast path.
    lease: Arc<lease::LeaseView>,
    /// Plan 30 §M11: the delegations this node holds.
    delegates: Arc<lease::DelegateView>,
    /// The core's observable state, for `status` and the tickers.
    core_status: Arc<Mutex<crate::authority_driver::CoreStatus>>,
    /// What the driver's runtime probe says of the shared runtime
    /// ([`Engine::runtime_stalled`]).
    off_core: Arc<crate::authority_driver::OffCore>,
    /// Rid seqs the views' fast path completed, drained by the driver.
    pending_acks: Arc<Mutex<Vec<u64>>>,
    acquire_deadline: Duration,
    write_mode: Arc<writeback::WriteModeState>,
    sync_tx: tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    /// The views' coalesced wake-ups (`crate::sync::WakeCoalesce`).
    coalesce: Arc<crate::sync::WakeCoalesce>,
    peers: constellation_net::Peers,
    epochs: Arc<epoch::EpochManager>,
    designations: Arc<designation::DesignationManager>,
    coop: Arc<coop::Coop>,
    upload: Arc<crate::upload::UploadRuntime>,
    forward: Arc<forward::ForwardState>,
    placement: Arc<placement::Placement>,
    departed: Arc<AtomicBool>,
    unsent_nodes: crate::unsent::UnsentNodes,
    /// Node-level read-time atime accumulator (plan 20), shared by every
    /// view and drained by the flush ticker.
    atime: Arc<crate::atime::AtimeAccumulator>,
    /// Node-level prune counters (plan 22).
    prune_stats: Arc<crate::prune::PruneStats>,
    /// Node-level snapshot-schedule counters (plan 32).
    snapsched_stats: Arc<crate::snapsched::SnapSchedStats>,
    /// Plan 32 §6.3: this filesystem's space-accounting index.
    snapacct: Arc<crate::snapacct::SnapAcctService>,
    /// Wait-clock-ms heartbeat of the sync task's last loop pass.
    last_sync_ms: Arc<AtomicU64>,
    read_only_member: bool,
    fsync_s3: bool,
    /// Plan 39: every view's `fsync` policy and waits.
    fsync_waits: Arc<crate::fsync_wait::FsyncWaits>,
    cto_strict: bool,
    /// Plan 30 §M14: the effective `--locks` mode, and every view's flush
    /// for a recalled grant.
    locks_cluster: bool,
    /// ADR-92: the node's quarantine clear pool (running with `--locks cluster`).
    kq_clearer: Arc<crate::locks::KqClearer>,
    /// Plan 43 F-b: how long a non-blocking lock request waits for an
    /// owner that cannot grant yet (`Deadlines::lock_owner_wait_max`), and
    /// how often it first asks again (`Deadlines::lock_poll`).
    lock_owner_wait_max_ms: u64,
    /// `Deadlines::leave_wait`: the bound of a holder's sticky release at
    /// unmount (plan 46 M1.3 step 7).
    sticky_release_wait_ms: u64,
    lock_poll_ms: u64,
    lock_flushers: Arc<crate::locks::LockFlushers>,
    /// Open-orphan holds (DESIGN.md §3): every view's open-handle table,
    /// and the writer of this node's `holds/<node>.json`.
    hold_sources: Arc<crate::holds::HoldSources>,
    holds: Arc<crate::holds::Holds>,
    pins: Arc<pin::PinManager>,
    reintegration: Arc<reintegrate::ReintegrationState>,
    stop: Arc<AtomicBool>,
    /// The replica can no longer advance (a handoff closed P2P, or the
    /// drain's `Control::Shutdown` was answered): a strict read wait ends
    /// `EIO` at once instead of running out its span. Set once, never
    /// cleared; not derived from `stop`, which the drain sets first.
    reads_abort: Arc<AtomicBool>,
    /// [`Self::stop_for_local_handoff`] started: the snapshot batcher
    /// starts no more batches (`EngineBatchHost::handing_off`).
    handing_off: Arc<AtomicBool>,
    rt: tokio::runtime::Handle,
    started: Instant,
    /// Plan 30 §M7: drops the frontends' cached view of what another
    /// node's writes changed; `None` when `CONSTELLATION_KERNEL_INVALIDATE=0`.
    kernel_inval: Option<kernel_inval::KernelInvalidator>,
    /// The request watchdog every view's ops register with: one per node,
    /// so `status` keeps counting across views coming and going.
    op_watch: OpWatch,
    views: Mutex<HashMap<u64, OpenView>>,
    next_view_id: AtomicU64,
    /// Where its S3 credentials come from (plan 31 §9.8): `fs.unlock`
    /// rotates a static source in place.
    credentials: Arc<CredentialSource>,
    shutdown_started: AtomicBool,
    /// The unmount could not end its delegations because nobody was there to
    /// write the log.
    no_log_at_exit: AtomicBool,
    /// Who was connected at the last look of the unmount's wait for the log: what
    /// it did not wait for is not left either when that node ends before this one.
    connected_at_exit: Mutex<Option<std::collections::BTreeSet<u64>>>,
    /// See [`Self::drop_sessions_deferred`].
    drop_sessions_deferred: AtomicU64,
    /// Why the shutdown could not ship everything, when it could not.
    shutdown_error: Mutex<Option<String>>,
    /// Why the last step of a clean shutdown failed ([`Self::shutdown_warning`]).
    shutdown_warning: Mutex<Option<String>>,
    /// By view, the files whose writes it could not publish when it closed
    /// ([`Self::close_view`]): lost, so the shutdown is not a clean one.
    unpublished: Mutex<BTreeMap<u64, Vec<String>>>,
    /// [`Self::begin_stop`].
    stopping: Arc<AtomicBool>,
    /// Plan 31 C8: the host's lifecycle events, applied.
    lifecycle: Arc<crate::lifecycle::Lifecycle>,
}

/// How long a node stopping for a successor on its own state dir
/// ([`Engine::stop_for_local_handoff`]) asks its backups to hold their
/// seal watch: the successor's engine start (2-9 s measured on a loaded
/// kind host, 37-k5a) with room to spare. It ends early, at the
/// successor's first append; a successor that never starts costs a
/// takeover this much later than the backup's usual budget.
pub const LOCAL_HANDOFF_BACKUP_HOLD: Duration = Duration::from_secs(15);

/// The longest a node handing its identity to a successor waits for its
/// peers to acknowledge the close of its P2P connections
/// ([`Engine::close_p2p_for_successor`]). The close takes a fraction of a
/// millisecond to a few milliseconds when the peers answer (0.3 ms for 4
/// connections measured); a peer that does not is left to its restart
/// probe, as before.
const SUCCESSOR_CLOSE_BUDGET: Duration = Duration::from_millis(500);

impl Engine {
    /// Open what [`Self::start`] can open without the state dir (see
    /// [`Preopened`]) — for plan 37 §8's standby, which may not touch the
    /// state dir while the engine it replaces still serves, and whose
    /// start is the pause the handed-over sessions' callers see. The
    /// endpoint is bound under the node key, which the serving engine
    /// uses too: harmless, as nobody can reach the new one before its
    /// start publishes it ([`crate::p2p::BoundP2p`]). `credentials` must
    /// be the start's; `p2p`: the start's profile runs P2P.
    pub fn preopen(
        backend_url: &str,
        credentials: CredentialSource,
        host: &HostServices,
        p2p: bool,
        rt: &tokio::runtime::Handle,
    ) -> Result<Preopened> {
        let credentials = Arc::new(credentials);
        rt.block_on(async {
            let (backend, backend_info) =
                crate::backend::open_backend_described_with(backend_url, Some(&credentials))
                    .await
                    .context("opening backend")?;
            let fsmeta = crate::backend::load_fs_explained(&backend, &backend_info, None)
                .await
                .context("loading filesystem")?;
            let caps = ChunkStore::new(backend.clone())
                .probe_conditional_writes()
                .await
                .context("probing backend conditional writes")?;
            // An E2E filesystem's topic comes from its keyring, which
            // needs the passphrase: the start binds that one itself.
            let p2p = if p2p && !fsmeta.e2e {
                crate::p2p::bind_p2p(host, &fsmeta, None).await
            } else {
                None
            };
            Ok(Preopened {
                url: backend_url.to_string(),
                backend,
                backend_info,
                caps,
                p2p,
            })
        })
    }

    /// Open and start one node (see the module doc): no view is open yet.
    pub fn start(
        cfg: EngineConfig,
        host: HostServices,
        profile: crate::EngineProfile,
    ) -> Result<Engine> {
        Self::start_with(cfg, host, profile, crate::ResourceBudget::unlimited())
    }

    /// [`Self::start`] within `allotment`, an [`crate::EngineHost`]'s
    /// share of its budget.
    pub(crate) fn start_with(
        cfg: EngineConfig,
        host: HostServices,
        profile: crate::EngineProfile,
        allotment: crate::ResourceBudget,
    ) -> Result<Engine> {
        let EngineConfig {
            backend: backend_url,
            state_dir,
            only_node,
            cache_size,
            staging_budget,
            cache_verify,
            fsync_s3,
            fsync_timeout,
            cto_strict,
            locks,
            initial_write_mode,
            read_only_member,
            atime_mode,
            passphrase,
            pin_target,
            credentials,
            version,
            runtime,
            on_phase,
            snapacct: snapacct_config,
            preopened,
        } = cfg;
        let snapacct_config =
            snapacct_config.unwrap_or_else(crate::snapacct::SnapAcctConfig::from_env);
        let rt = match runtime {
            Some(rt) => rt,
            None => tokio::runtime::Handle::try_current()
                .context("Engine::start needs a tokio runtime (EngineConfig::runtime)")?,
        };
        crate::fault::start_runtime_hog(&rt);
        let credentials = Arc::new(credentials);
        // The host's share, or the profile's explicit override of it, and
        // never more than the engine asked for.
        let cache_size = cache_size.min(profile.cache_budget.unwrap_or(allotment.cache_bytes));
        let fault_forward_delay_ms = fault_forward_reply_delay_ms();
        if fault_forward_delay_ms > 0 {
            tracing::warn!(
                "fault injection: delaying forwarded-mutation replies by \
                 {fault_forward_delay_ms} ms (testing only)"
            );
        }

        let preopened = preopened.filter(|p| p.url == backend_url);
        match &preopened {
            Some(_) => phase(&on_phase, "loading meta.json (the backend was pre-opened)"),
            None => phase(&on_phase, "opening the backend and meta.json"),
        }
        let (backend, backend_info, preopened_caps, preopened_p2p) = match preopened {
            Some(p) => (p.backend, p.backend_info, Some(p.caps), p.p2p),
            None => {
                let (backend, info) = rt
                    .block_on(crate::backend::open_backend_described_with(
                        &backend_url,
                        Some(&credentials),
                    ))
                    .context("opening backend")?;
                (backend, info, None, None)
            }
        };
        let fsmeta = rt
            .block_on(crate::backend::load_fs_explained(
                &backend,
                &backend_info,
                None,
            ))
            .context("loading filesystem")?;
        // `meta.json` is unauthenticated: hold its E2E state against this
        // machine's pin before trusting `e2e` or the keyring block.
        let pin = pin_target
            .as_ref()
            .map(|target| crate::e2e_pin::check_in(&host, target, &fsmeta))
            .transpose()?;
        let e2e_keys = if fsmeta.e2e {
            // Prefer the passphrase collected in the foreground before the
            // fork; fall back to the env var / a prompt (works in
            // `--foreground`, where the terminal is still attached).
            let secret = match passphrase {
                PassphraseSource::Given(secret) => secret,
                PassphraseSource::Ask(ask) => ask()?,
                PassphraseSource::Absent => {
                    bail!("the filesystem is end-to-end encrypted and no passphrase was supplied")
                }
            };
            Some(
                fsmeta
                    .unlock(&secret)
                    .context("unlocking E2E keyring (wrong passphrase?)")?,
            )
        } else {
            None
        };
        if let Some(pin) = &pin {
            pin.confirm(e2e_keys.as_deref())?;
        }
        // Directory cookies are keyed by the filesystem's own secret
        // (plan 40 §4.9): a non-E2E filesystem without a `gossip_secret`
        // has none and is not served. Both knobs are read once here: a
        // cookie width other than 62 or 31 fails the start (a 32-bit fleet
        // must not get 62-bit cookies by a typo); an unparseable hint cache
        // size warns and keeps the default.
        let listing = crate::view::Listing::with_caps(
            crate::view::CookieKey::derive(
                e2e_keys.as_ref(),
                &fsmeta,
                crate::view::CookieBits::from_env()?,
            )?,
            crate::view::hint_bytes_from(
                std::env::var(crate::view::HINT_BYTES_ENV).ok().as_deref(),
            ),
            crate::view::PinCaps::from_env(),
        );
        let store = Arc::new(match &e2e_keys {
            Some(keys) => ChunkStore::new_e2e(backend.clone(), keys.clone()),
            None => ChunkStore::new(backend.clone()),
        });
        let state_dir = state_dir.unwrap_or_else(|| default_state_dir(&host, &fsmeta));
        let db_path = state_dir.join("meta.db");
        let not_its_own = |node: u64| {
            anyhow::anyhow!(
                "{} does not hold the store of node {node}: its disk may not be mounted, or \
                 another one is mounted there. No new store was made",
                state_dir.display()
            )
        };
        if let Some(node) = only_node.filter(|_| !db_path.exists()) {
            return Err(not_its_own(node));
        }
        std::fs::create_dir_all(&state_dir)?;
        let log = match &e2e_keys {
            Some(keys) => constellation_store_s3::LogStore::new_e2e(backend, keys.clone()),
            None => constellation_store_s3::LogStore::new(backend),
        };
        // Fresh node: rebuild the replica from the commit chain plus log
        // replay (or, with no commit yet, a genesis replay of the whole log).
        // A replica a crash left half-loaded is removed and rebuilt too.
        let opened = shipper::open_existing_replica(&db_path)?;
        if let Some(node) = only_node {
            let found = opened.as_ref().map(|meta| meta.kv_get("node_id"));
            if found.transpose()?.flatten() != Some(node.to_string()) {
                return Err(not_its_own(node));
            }
        }
        let existing_replica = opened.is_some();
        if !existing_replica {
            phase(&on_phase, "bootstrapping the metadata replica from S3");
            rt.block_on(shipper::bootstrap(&db_path, &log))
                .context("bootstrapping metadata replica")?;
        }
        phase(&on_phase, "opening meta.db");
        let meta = Arc::new(match opened {
            Some(meta) => meta,
            None => Meta::open(&db_path)?,
        });
        // (Warned once the kept changes take a tenth of what is free.)
        if let Some(free) = free_bytes(&db_path) {
            meta.set_kept_aside_warn(free / 10);
        }
        let known_id: Option<u64> = meta
            .kv_get("node_id")?
            .map(|id| id.parse().context("corrupt node_id in state dir"))
            .transpose()?;
        if matches!(meta.kv_get("left")?.as_deref(), Some("1")) {
            return Err(departed(
                &meta,
                "this state directory has permanently left the cluster (kv left=1); mount with \
                 a fresh --state-dir to re-enroll under a new node id"
                    .into(),
            ));
        }
        // Before anything below changes the store or the bucket by what the other one
        // says: it may be the store of another file system, whose nodes have the same
        // ids.
        if existing_replica {
            phase(&on_phase, "checking whose state directory this is");
            let registry = store.inner().clone();
            rt.block_on(crate::mount_record::check(registry, &meta, &state_dir))?;
            // A retired node is refused here, before the start changes the
            // directory: it may be the only holder of what it has. (Not while a
            // leave of its own is unsettled: the settling below notes its end.)
            if let Some(node) = known_id {
                if meta.kv_get(constellation_meta::LEAVE_UNSETTLED)?.is_none() {
                    let registry = store.inner().clone();
                    let record = rt
                        .block_on(constellation_store_s3::get_node(registry, node))
                        .with_context(|| format!("reading the registry record of node {node}"))?;
                    if record.is_some_and(|info| info.retired) {
                        return Err(retired(&meta, node));
                    }
                }
            }
        }
        meta.serve_a_node()?;
        meta.scratch_purge_all()?;
        if existing_replica {
            // A replica the log was pruned past while this node was
            // offline is rebuilt from the head commit before anything
            // tails or mounts (DESIGN.md §14 "Falling behind segment GC").
            phase(&on_phase, "checking the replica against the retained log");
            rt.block_on(shipper::rebuild_if_pruned(&meta, &log, &state_dir))
                .context("checking the replica against the retained log")?;
        }
        meta.note_start(constellation_platform::clock::boot_id(), !existing_replica)?;
        // Plan 31 C8: the node's background work pauses as the profile and
        // the host's lifecycle say (`crate::lifecycle`).
        let background = crate::lifecycle::BackgroundGate::new();
        spawn_vacuum(&meta, &background);
        // Node identity: claim a cluster-unique id on first mount of this
        // state dir; it scopes ino allocation and marks log segment origin.
        phase(&on_phase, "resolving the node identity in the registry");
        let first_mount = known_id.is_none();
        let node_id: u64 = match known_id {
            Some(id) => id,
            None => {
                let id = rt
                    .block_on(constellation_store_s3::claim_node_id_as(
                        store.inner().clone(),
                        read_only_member,
                    ))
                    .context("claiming node id")?;
                meta.kv_set("node_id", &id.to_string())?;
                id
            }
        };
        // A leave whose retirement was sent and never answered, by a process
        // that is gone: settled before this one answers anything. Without S3
        // the mount fails.
        phase(&on_phase, "checking for a leave whose outcome is unknown");
        let settled = rt
            .block_on(crate::leave::settle_leave(
                store.inner().clone(),
                &meta,
                node_id,
            ))
            .context("leave: outcome unknown, waiting for S3")?;
        if settled == constellation_store_s3::Retirement::NoRecord {
            // (Not `departed`, as below.)
            bail!(
                "node {node_id} was leaving the cluster and has no registry record any more, so \
                 nothing tells whether it left. Do not delete {}: it may hold changes that are \
                 nowhere else",
                state_dir.display()
            );
        }
        if settled == constellation_store_s3::Retirement::Landed {
            return Err(departed(
                &meta,
                format!(
                    "node {node_id} has left the cluster (its retirement had landed); mount \
                     with a fresh --state-dir to re-enroll under a new node id"
                ),
            ));
        }
        // A remount whose registry record was retired (or deleted) under us
        // must not silently reclaim that id.
        let (registered_read_only, claim) = match rt.block_on(constellation_store_s3::get_node(
            store.inner().clone(),
            node_id,
        ))? {
            None => {
                return Err(crate::mount_record::not_registered(node_id, &state_dir));
            }
            Some(info) if info.retired => return Err(retired(&meta, node_id)),
            Some(info) => (info.ro, info.claim),
        };
        // The registry has the mode since the id was claimed; it is recorded
        // here after that. A first mount that ended in between is finished in
        // the registry's mode only: whoever has read an id as read-only takes
        // it for no peer, whatever it sends, so it must never become a writer.
        let recorded = meta.kv_get("read_only_member")?;
        let mode = match recorded.as_deref() {
            Some(mode) => mode == "1",
            None => registered_read_only,
        };
        if recorded.is_none() && mode {
            // A read-only member ships nothing, and has nothing to ship.
            let work = meta
                .unshipped_work()
                .context("looking for unshipped work")?;
            if let Some(work) = work {
                bail!(
                    "node {node_id} is registered as a read-only member, but this state \
                     directory holds {work}, which no mount of it would ship: keep the \
                     directory, do not delete it, and mount with a fresh --state-dir"
                );
            }
        }
        if read_only_member != mode {
            let (is, how) = if mode {
                ("a read-only member", "with")
            } else {
                ("a writable node", "without")
            };
            bail!(
                "--read-only-member is fixed on first mount for this state directory, and this \
                 is {is}: mount it {how} --read-only-member, or use a fresh, empty --state-dir"
            );
        }
        if recorded.is_none() {
            meta.kv_set("read_only_member", if read_only_member { "1" } else { "0" })?;
        }
        meta.set_node_prefix(node_id)?;
        // Plan 30 §M2: this node's incarnation is set before serving any
        // mutation. It is what keeps a rid unique across a crash: the
        // volatile per-incarnation seq counter (`ForwardState`'s
        // `next_rid_seq`) restarts at 1 every mount, but the incarnation
        // never repeats, so the pair never does either. The registry
        // grants it (and an ino range), above both its own record and this
        // state directory's counter, so a directory restored from an older
        // copy cannot repeat what an earlier process minted (ADR-93).
        phase(
            &on_phase,
            "adopting the mount's incarnation from the registry",
        );
        let adopted = rt.block_on(crate::mount_adopt::adopt(
            store.inner().clone(),
            &meta,
            node_id,
            read_only_member,
            crate::mount_record::arbitration(backend_info.kind),
            &rt,
        ));
        let adopted = adopted.map_err(|e| match e.downcast_ref() {
            Some(constellation_store_s3::StoreError::StateDirNeverMounted { .. })
                if first_mount =>
            {
                e.context(format!(
                    "the registry had no nodes/{node_id:08x}.json, so this start took node id \
                     {node_id} and wrote that record anew, and nothing else in the bucket; a \
                     node {node_id} that is running stops writing until it is mounted again"
                ))
            }
            _ => e,
        })?;
        let node_id = adopted.node_id;
        let incarnation = adopted.incarnation;
        let claim = if adopted.reenrolled {
            let record = constellation_store_s3::get_node(store.inner().clone(), node_id);
            rt.block_on(record)?.and_then(|info| info.claim)
        } else {
            claim
        };
        // (The mount record has just shown that the directory is this node's, in
        // this bucket.)
        match &claim {
            Some(claim) => meta.kv_set(crate::leave::CLAIM, claim)?,
            None => meta.kv_del(crate::leave::CLAIM)?,
        }
        let first_mount = first_mount || adopted.reenrolled;
        tracing::info!(node_id, incarnation, "node incarnation");
        crate::mount_record::note_file_system(&meta, &fsmeta)?;
        let unsent_nodes = crate::unsent::UnsentNodes::default();
        let mut unsent = crate::unsent::UnsentWatch::start(
            node_id,
            claim.clone(),
            store.inner().clone(),
            meta.clone(),
            unsent_nodes.clone(),
        )?;
        let registry = store.inner().clone();
        rt.block_on(crate::mount_record::scope_trims(
            registry,
            &meta,
            Some((node_id, incarnation)),
        ));
        if first_mount {
            // A node id claimed by this very process has granted nothing:
            // nobody holds a read delegation from it, so the delegate
            // read-grant horizon is settled (ADR-46) rather than left
            // absent, which a restart reads as a full span. A state
            // directory that was not created here (an existing id) never
            // gets this: its key, absent or not, is what the previous
            // process left.
            meta.settle_deleg_grant_horizon(crate::locks::now())
                .context("recording that a new node has granted nothing")?;
        }
        // F1: the fencing token is checked again once an op's transaction
        // holds the store's writer lock, on this clock read there — the
        // one every other lock decision of this node reads.
        meta.locks().set_clock(Arc::new(crate::locks::now));
        // The open dated the stored read holds by another clock.
        meta.reload_read_holds().context("reading the read holds")?;
        tracing::info!(node_id, "node identity");

        // Mirror the creation-time cap from meta.json into node-local kv.
        // `read_quota` falls back to it only while no replicated `SetQuota`
        // exists, so this never journals, never needs a lease, and cannot
        // resurrect a cap an operator cleared live.
        match fsmeta.max_logical_bytes {
            Some(cap) => {
                meta.kv_set(
                    constellation_meta::store::QUOTA_CREATION_KV_KEY,
                    &cap.to_string(),
                )?;
                tracing::info!(cap, "filesystem quota from meta.json");
            }
            None => meta.kv_del(constellation_meta::store::QUOTA_CREATION_KV_KEY)?,
        }

        // Mount-time staging GC (plan 05a step 6): nothing under
        // `staging/` can be live at mount start. A crash mid-write leaves
        // no orphaned staging bytes because this always runs first.
        // Local disk work, not registry round trips: named apart from the
        // identity phase, so a slow startup's log says which it was (the
        // staging GC walks `staging/`, the cache open lists and stats every
        // chunk file — a write-back backlog of gigabytes on a busy disk).
        phase(&on_phase, "clearing orphaned staging files");
        let staging_dir = state_dir.join("staging");
        let reclaimed = staging::gc(&staging_dir).context("clearing orphaned staging files")?;
        if reclaimed > 0 {
            tracing::info!(
                bytes = reclaimed,
                "reclaimed orphaned staging bytes (previous crash)"
            );
        }
        // `EngineConfig::staging_budget`, else `CONSTELLATION_STAGING_BUDGET`
        // (bytes), else a quarter of the cache.
        let staging_budget_bytes: u64 = staging_budget
            .or_else(|| {
                std::env::var("CONSTELLATION_STAGING_BUDGET")
                    .ok()
                    .and_then(|v| v.parse().ok())
            })
            .unwrap_or(cache_size / 4)
            .min(allotment.staging_bytes);
        let staging_budget = staging::StagingBudget::new(staging_budget_bytes);

        // Verified chunk contents in memory (`fs-core::memcache`), sized
        // from this engine's memory share (`EngineProfile::chunk_memcache`).
        let chunk_memcache = crate::profile::chunk_memcache_bytes(
            &profile,
            profile.memory_budget.unwrap_or(allotment.memory_bytes),
            cache_size,
        );
        tracing::info!(bytes = chunk_memcache, "chunk memory cache");
        // Plan 38 §2.3: `admit` trusts a chunk file this process hashed
        // (in flight on the fetch, or on the first read of a file the
        // startup scan found); `always` re-hashes every disk read.
        let cache_verify = crate::profile::cache_verify(cache_verify);
        tracing::info!(mode = cache_verify.as_str(), "disk cache verification");
        phase(&on_phase, "opening the chunk cache (rescanning its files)");
        let cache = Arc::new(
            match &e2e_keys {
                Some(keys) => DiskCache::open_keyed(
                    state_dir.join("cache"),
                    cache_size,
                    *keys.addressing_key(),
                )?,
                None => DiskCache::open(state_dir.join("cache"), cache_size)?,
            }
            .with_memory_cache(chunk_memcache)
            .with_verify(cache_verify),
        );
        // Before anything reads, serves or inserts: the scan above made
        // every file Clean, pending chunks included.
        let restored = crate::upload::restore_pending_dirty(&cache, &meta)
            .context("re-marking pending chunks in the cache")?;
        if restored > 0 {
            tracing::info!(
                chunks = restored,
                "pending upload chunks kept out of eviction"
            );
        }
        let compression: CompressionSetting = fsmeta
            .compression
            .parse()
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        // Plan 28's metadata tree: one node cache per node, shared by the
        // publisher and by snapshot reads.
        //
        // The hasher has to match the one the disk cache was opened
        // with. On an E2E filesystem node identity, the boundary function
        // and blob addressing are all keyed under the addressing key
        // (§P13), so a plain-hashing reader or writer would look for
        // nodes nothing names and build a tree of a different shape.
        let tree_hasher = match &e2e_keys {
            Some(keys) => constellation_mtree::Hasher::Keyed(*keys.addressing_key()),
            None => constellation_mtree::Hasher::Plain,
        };
        // …and on an E2E filesystem every tree object is also sealed
        // (§P13): pack frames and indices, spilled blobs, commits.
        let tree_sealing = constellation_store_s3::TreeSealing::for_keys(e2e_keys.as_ref());
        let tree_access = snapshot::TreeAccess {
            nodes: Arc::new(constellation_store_s3::NodeCache::new(
                constellation_store_s3::PackStore::new(store.inner().clone())
                    .with_sealing(tree_sealing.clone()),
                cache.clone(),
                tree_hasher,
                rt.clone(),
            )),
            config: constellation_mtree::record::config().with_hasher(tree_hasher),
            blobs: constellation_store_s3::BlobStore::new(store.inner().clone(), tree_hasher)
                .with_sealing(tree_sealing.clone()),
        };
        let snapshots_base =
            snapshot::SnapshotManager::new(meta.clone(), store.clone(), fsmeta.chunk_size, node_id)
                .with_tree(tree_access.clone())
                .with_host(&host);

        // Write authority (DESIGN.md §4/§5). Renew and takeover need
        // If-Match; a backend without it can only be driven safely by one
        // node at a time, so say so loudly and fall back to create-only
        // lease semantics instead of refusing to mount at all.
        let caps = match preopened_caps {
            Some(caps) => caps,
            None => {
                phase(&on_phase, "probing the backend's conditional writes");
                rt.block_on(store.probe_conditional_writes())
                    .context("probing backend conditional writes")?
            }
        };
        if !caps.create_if_absent {
            bail!(
                "backend lacks create-if-absent (If-None-Match); unusable as a constellation backend"
            );
        }
        let lease_mode = if caps.etag_cas {
            replicix_objcas::LeaseMode::Cas
        } else {
            tracing::warn!(
                "backend has no etag CAS (If-Match): lease renew/takeover cannot be \
                 enforced. Running in single-writer mode — mount this filesystem from \
                 ONE node only. Run `constellation doctor` and use an S3 backend with \
                 If-Match for multi-node operation."
            );
            replicix_objcas::LeaseMode::SingleWriter
        };
        let write_mode = Arc::new(writeback::WriteModeState::new(initial_write_mode));
        // Plan 30 M5: the lease is the authority core's state; this is the
        // lock-free mirror the FUSE fast path and `status` read.
        let lease_view = Arc::new(lease::LeaseView::default());
        let delegate_view = Arc::new(lease::DelegateView::default());
        // A mutation waits at most ~2 TTLs for a foreign holder to release
        // or expire before failing with EIO.
        let acquire_deadline = Duration::from_millis(2 * lease::lease_ttl_ms());

        // Sync task channel: FUSE nudges it on close (publication point),
        // blocks on it for fsync in --fsync-mode s3, and asks it to take
        // the lease on the first mutation.
        let (sync_tx, sync_rx) = tokio::sync::mpsc::unbounded_channel::<crate::sync::SyncRequest>();

        // A snapshot is a retained metadata root (plan 28), so taking one
        // forces a publish on the sync task, which owns the publisher. A
        // read-only member publishes nothing and so cannot take one.
        let snapshots = Arc::new(if read_only_member {
            snapshots_base
        } else {
            let tx = sync_tx.clone();
            snapshots_base.with_publisher(Arc::new(move |through| {
                let tx = tx.clone();
                Box::pin(async move {
                    // Plan 30 §M3a: a replica with forwarded ops the log
                    // has not confirmed yet cannot publish; that clears
                    // as soon as the holder ships them, so wait it out
                    // (bounded) rather than fail the snapshot.
                    let mut waited = 0u32;
                    loop {
                        let (reply, receive) = tokio::sync::oneshot::channel();
                        tx.send(crate::sync::SyncRequest::Publish { through, reply })
                            .map_err(|_| anyhow::anyhow!("sync task is not running"))?;
                        match receive
                            .await
                            .map_err(|_| anyhow::anyhow!("metadata publish stopped"))?
                        {
                            Ok(commit) => return Ok(commit),
                            // Plan 32 Step 0.1: snapshots now run at the
                            // holder, which may be writing continuously; a
                            // publish that kept deferring behind its writes
                            // is retried the same way.
                            Err(e)
                                if (e.contains(crate::mtree_publish::SPECULATION_OUTSTANDING)
                                    || e.contains("speculation outstanding")
                                    || e.contains(crate::mtree_publish::PUBLISH_DEFERRED))
                                    && waited < 100 =>
                            {
                                waited += 1;
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            Err(e) => return Err(anyhow::anyhow!(e)),
                        }
                    }
                })
            }))
        });

        // P2P fast path (DESIGN.md §8, M3.3). Every failure here is
        // non-fatal: without peers the daemon behaves exactly as phases 1-2,
        // reaching other nodes through S3 polling. Built before `fs` because
        // the offline-designation gate (phase 4a) needs it for delegation
        // requests.
        phase(&on_phase, "starting P2P (endpoint bind, registry peers)");
        let peers = if profile.p2p_enabled() {
            rt.block_on(crate::p2p::start_p2p(
                &host,
                &fsmeta,
                e2e_keys.as_ref(),
                store.inner().clone(),
                node_id,
                &version,
                preopened_p2p,
            ))
        } else {
            tracing::info!("P2P off by the engine profile; using the S3 path only");
            constellation_net::Peers::disabled()
        };
        // Plan 31 C8: a dial-only endpoint refuses inbound connections
        // from before it serves any.
        peers.set_dial_only(profile.p2p == crate::P2pMode::DialOnly);
        phase(
            &on_phase,
            "configuring the node (roster, designations, lease)",
        );
        let _gc_task = {
            let interval = std::env::var("CONSTELLATION_GC_INTERVAL_S")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(crate::gc::DEFAULT_GC_INTERVAL_S);
            let object_store = store.inner().clone();
            let chunks = store.clone();
            let meta = meta.clone();
            let gc_peers = peers.clone();
            let gc_sync_tx = sync_tx.clone();
            let background = background.clone();
            rt.spawn(async move {
                // At the start, not only with the first round a day later:
                // an older version may have left chunks listed.
                let replaced = crate::gc::replace_old_pointer(
                    &object_store,
                    crate::lease::lease_ttl_ms(),
                    crate::gc::Deletes::production(),
                );
                if let Err(error) = replaced.await {
                    tracing::warn!(%error, "GC: could not replace the condemned pointer");
                }
                let mut timer =
                    tokio::time::interval(std::time::Duration::from_secs(interval.max(1)));
                timer.tick().await;
                loop {
                    timer.tick().await;
                    background.wait_active().await;
                    let tail = crate::gc::GcTail::Daemon {
                        sync: gc_sync_tx.clone(),
                        stalled_after: None,
                    };
                    if let Err(error) = crate::gc::run(
                        object_store.clone(),
                        chunks.clone(),
                        meta.clone(),
                        lease_mode,
                        false,
                        Some(&gc_peers),
                        &tail,
                    )
                    .await
                    {
                        tracing::warn!(%error, "periodic bucket GC pass failed");
                    }
                }
            })
        };
        // Plan 30 §M2: prune `completed` entries older than the
        // retention window on a cadence tied to that window itself
        // (a quarter of it, clamped to something reasonable) rather
        // than the much coarser bucket-GC interval above — the two
        // serve different purposes (bucket cleanup vs. bounding this
        // node-local table's size) and the default retention (900s) is
        // far shorter than the default GC interval (a day).
        let retention_s = std::env::var("CONSTELLATION_COMPLETION_RETENTION_S")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(crate::gc::DEFAULT_COMPLETION_RETENTION_S);
        let _completed_prune_task = {
            let meta = meta.clone();
            let prune_interval = (retention_s / 4).clamp(30, 3600);
            let background = background.clone();
            rt.spawn(async move {
                let mut timer =
                    tokio::time::interval(std::time::Duration::from_secs(prune_interval));
                timer.tick().await;
                loop {
                    timer.tick().await;
                    background.wait_active().await;
                    let now_ms = replicix_objcas::lease::now_unix_ms();
                    // Off the runtime's worker (finding 14): one prune can
                    // be tens of thousands of rows behind a slow disk.
                    let pruned = crate::store_io::store_call(|| {
                        meta.prune_completed(now_ms, retention_s as i64 * 1000)
                    })
                    .await;
                    match pruned {
                        Ok(0) => {}
                        Ok(pruned) => tracing::debug!(pruned, "pruned expired completed rids"),
                        Err(error) => tracing::warn!(%error, "completed-table prune failed"),
                    }
                    // Plan 30 §M2 coordinator review item 1: the
                    // per-(node,incarnation) entry cap in
                    // `Meta::remember_outcome` bounds `recent`'s *size*
                    // on every insert, but a low-traffic requester whose
                    // in-flight ops never get acked (a crash, a
                    // permanently departed peer) can sit under that cap
                    // indefinitely with genuinely stale entries. Same
                    // cadence and window as the `completed` prune above.
                    let pruned_recent =
                        meta.prune_recent_older_than(now_ms, retention_s as i64 * 1000);
                    if pruned_recent > 0 {
                        tracing::debug!(
                            pruned = pruned_recent,
                            "pruned stale recent-outcome entries"
                        );
                    }
                }
            })
        };
        let epochs = Arc::new(epoch::EpochManager::new(
            node_id,
            meta.clone(),
            peers.clone(),
        ));
        let lost_on_mount = matches!(meta.kv_get("lease_lost")?.as_deref(), Some("1"));
        // The startup read: the mount fails on an incomplete registry
        // (`RegistryScan::roster`); it reaches the core as read number 0, so
        // every later read is newer.
        let startup_scan = rt
            .block_on(constellation_store_s3::registry_scan(
                store.inner().as_ref(),
            ))
            .context("loading write-eligible roster")?;
        let roster = startup_scan
            .roster()
            .context("loading write-eligible roster")?;
        epochs.set_roster(roster);
        let initial_roster = startup_scan.roster_read();

        let designations = Arc::new(designation::DesignationManager::new(
            constellation_store_s3::designation::DesignationStore::new(
                store.inner().clone(),
                if lease_mode == replicix_objcas::LeaseMode::Cas {
                    constellation_store_s3::designation::DesignationMode::Cas
                } else {
                    constellation_store_s3::designation::DesignationMode::SingleWriter
                },
            ),
            meta.clone(),
            peers.clone(),
            node_id,
        ));
        rt.block_on(designations.refresh());

        let coop = crate::coop::Coop::new(
            cache.clone(),
            store.clone(),
            peers.clone(),
            node_id,
            fsmeta.chunk_size,
        );
        coop.set_epoch_members(epochs.members_open.clone());
        coop.set_background(background.clone());
        let upload = Arc::new(crate::upload::UploadRuntime::new(
            caps.create_if_absent,
            Some(coop.clone()),
            crate::existence::Existence::with_meta(meta.clone()),
        ));
        upload.inherit(meta.pending_uploads()?.into_iter().map(|(hash, _)| hash));
        let forward = forward::ForwardState::new(incarnation);
        let placement = Arc::new(placement::Placement::new());
        let departed = Arc::new(AtomicBool::new(false));
        let atime_stats = crate::atime::AtimeStats::new();
        let atime = Arc::new(crate::atime::AtimeAccumulator::new(atime_mode, atime_stats));
        let prune_stats = crate::prune::PruneStats::new();
        let snapsched_stats = crate::snapsched::SnapSchedStats::new();
        let last_sync_ms = Arc::new(AtomicU64::new(crate::prune::wait_ms()));

        // Background metadata sync: tail foreign segments + ship the
        // journal, every interval or on demand (close/fsync nudges).
        let interval_ms: u64 = std::env::var("CONSTELLATION_SYNC_INTERVAL_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(500);
        // The interval is the *floor* of an exponential idle backoff; this
        // is its ceiling (see `next_poll_ms`).
        let idle_max_ms: u64 = std::env::var("CONSTELLATION_SYNC_IDLE_MAX_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(SYNC_IDLE_MAX_MS);
        // A continuation epoch opens only once S3 has been failing for a
        // whole round interval (plan 30 M5: rounds are no longer cancelled
        // by requests, so failing rounds complete more often than before;
        // the grace keeps a blip inside one interval from opening an epoch).
        epochs.set_propose_grace(Duration::from_millis(interval_ms));
        // Plan 30 M5: the authority core's tunables, from the same
        // `CONSTELLATION_*` knobs the extracted code read.
        let mut core_config = crate::authority_driver::load_config(
            node_id,
            incarnation,
            lease_mode,
            peers.is_enabled(),
            read_only_member,
            interval_ms,
            idle_max_ms,
            retention_s,
        );
        // Plan 30 §M8: a lone strict sequencer keeps a short kernel cache
        // TTL; the core drains it (see `cto::lone_kernel_ttl_ms`) before
        // acknowledging anything another node started.
        if cto_strict {
            core_config.kernel_cache_ttl_ms = crate::cto::lone_kernel_drain_ms();
        }
        // Plan 30 §M9: `ack=s3` is the filesystem's policy (M16: one
        // policy for every mount and tenure, fixed at `fs create`); a
        // strict mount marks its tenures as serving strict reads (a fast
        // successor then waits the delegation horizon).
        core_config.ack_s3 = crate::authority_driver::ack_s3_of(fsmeta.ack_policy.as_deref());
        if let Ok(env) = std::env::var("CONSTELLATION_ACK") {
            if !env.trim().is_empty()
                && crate::authority_driver::ack_s3_of(Some(&env)) != core_config.ack_s3
            {
                tracing::warn!(
                    CONSTELLATION_ACK = %env,
                    fs_policy = fsmeta.ack_policy.as_deref().unwrap_or("local"),
                    "CONSTELLATION_ACK only sets `fs create`'s default; this filesystem's \
                     acknowledgement policy applies"
                );
            }
        }
        core_config.strict_mounts = cto_strict;
        // Plan 31 C8: `LeaseMode::ForwardOnly` from the first op on.
        core_config.forward_only = profile.leases == crate::LeaseMode::ForwardOnly;
        // Plan 30 §M14: cluster locks need a P2P path to the sequencer.
        let locks_cluster = crate::locks::cluster_effective(locks, peers.is_enabled())?;
        // ADR-92: a lock release writes the kernel's dirty pages back through
        // a whole-file invalidation, and a quarantine is cleared by one.
        if locks_cluster && !kernel_inval::enabled() {
            anyhow::bail!(crate::locks::NEEDS_KERNEL_INVAL);
        }
        core_config.locks = locks_cluster;
        // The protocol deadlines, once every knob they read is set (the
        // promise TTL set below enters none of the checks): the
        // read-delegation TTL is cut to fit D11/D11b, and a refused
        // invariant stops the start.
        crate::authority_driver::enforce_deadlines(&mut core_config)?;
        let lock_owner_wait_max_ms =
            constellation_authority::deadlines::Deadlines::new(&core_config).lock_owner_wait_max;
        let lock_poll_ms =
            constellation_authority::deadlines::Deadlines::new(&core_config).lock_poll;
        let sticky_release_wait_ms =
            constellation_authority::deadlines::Deadlines::new(&core_config).leave_wait;
        tracing::info!(
            locks = if locks_cluster { "cluster" } else { "local" },
            "file locks"
        );
        // A close (`FLUSH`) sent from inside its caller's `execve(2)` names
        // the caller's process while this node holds any cluster lock
        // (`crate::locks::process_of`); without pidfs that reads
        // `/proc/<pid>/stat`, which some kernels make wait for the exec.
        if locks_cluster {
            if let Some(why) = constellation_platform::native()
                .process
                .lineage_waits_for_exec()
            {
                tracing::warn!(target: "constellation::locks", "{why}");
            }
        }
        let lock_flushers = Arc::new(crate::locks::LockFlushers::default());
        // Plan 30 §M10: flexible-quorum continuation epochs.
        core_config.epoch_slack = fsmeta.epoch_slack();
        {
            let promise = constellation_store_s3::PromiseConfig::from_env(core_config.ttl_ms);
            if let Err(why) = promise.validate(core_config.ttl_ms) {
                if core_config.epoch_slack > 0 {
                    anyhow::bail!("epoch_slack {}: {why}", core_config.epoch_slack);
                }
                tracing::warn!(%why, "promise TTL invalid (unused while epoch_slack is 0)");
            }
            core_config.promise_ttl_ms = promise.ttl_ms;
        }
        epochs.set_slack(core_config.epoch_slack);
        if core_config.epoch_slack > 0 {
            tracing::info!(
                epoch_slack = core_config.epoch_slack,
                promise_ttl_ms = core_config.promise_ttl_ms,
                "flexible-quorum continuation epochs"
            );
        }
        if core_config.ack_s3 {
            tracing::info!("acknowledgement policy: s3 (every acknowledgement waits for the log)");
        }
        // Plan 28 §11: publish the §P6 tree on the publish cadence.
        // A read-only member publishes nothing: it ships no segments, so
        // it has no authority to commit one.
        let publisher = if read_only_member {
            None
        } else {
            let mut publisher = crate::mtree_publish::TreePublisher::new(
                meta.clone(),
                tree_access.nodes.clone(),
                tree_access.blobs.clone(),
                constellation_store_s3::CommitChain::new(store.inner().clone())
                    .with_sealing(tree_sealing.clone()),
                tree_access.config,
                node_id,
            );
            publisher
                .restore()
                .context("restoring the published metadata tree")?;
            let publisher = Arc::new(tokio::sync::Mutex::new(publisher));
            {
                let publisher = publisher.clone();
                rt.spawn(async move {
                    if let Err(e) = publisher.lock().await.warm_up().await {
                        tracing::debug!(error = %e, "publisher warm-up failed; the first publish will retry it");
                    }
                });
            }
            Some(publisher)
        };
        let pins = Arc::new(pin::PinManager::new(
            meta.clone(),
            store.clone(),
            cache.clone(),
            Some(coop.clone()),
        ));
        pins.set_background(background.clone());
        let reintegration = Arc::new(reintegrate::ReintegrationState::default());
        // Only a persisted deposition is known to be a stranded branch.
        // Ordinary crash-recovery journals must retain their existing
        // ship-in-place path; treating every pending row as deposed would
        // unnecessarily rebuild a healthy replica on each remount.
        let reintegrate_on_mount = lost_on_mount && !epochs.is_open();
        let core_status = Arc::new(std::sync::Mutex::new(
            crate::authority_driver::CoreStatus::default(),
        ));
        let pending_acks: Arc<std::sync::Mutex<Vec<u64>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        // Open-orphan holds (DESIGN.md §3): the writer is built here so
        // the sync task can nudge it; its loop starts once `stop` exists.
        let hold_sources = Arc::new(crate::holds::HoldSources::default());
        let holds = crate::holds::Holds::new(
            store.inner().clone(),
            store.clone(),
            meta.clone(),
            node_id,
            hold_sources.clone(),
            crate::holds::HoldConfig::from_env(core_config.ttl_ms),
        );
        // The driver's urgent lane and what it shares with the peer
        // service off the core's step (`authority_driver::OffCore`).
        let (urgent_tx, urgent_rx) = tokio::sync::mpsc::unbounded_channel();
        let coalesce = Arc::new(crate::sync::WakeCoalesce::default());
        let off_core = Arc::new(crate::authority_driver::OffCore::for_config(&core_config));
        // One `OffCore` pairs with one `Core` (the driver built below is the
        // only one that hands lapses and takes snapshots through it): that
        // is what makes the lapse counts of `Event::Peers` and the core's
        // `OwnLag` count agree.
        // I1 class 2: the fast path does not answer alone while a lapse of
        // this process has not been handed to its core (a frozen process
        // wakes its FUSE threads before its driver).
        // ADR-57: how long a read of a key a pending acknowledged row touches
        // waits for the row before it fails with `EIO`.
        let read_deadlines = constellation_authority::deadlines::Deadlines::new(&core_config);
        meta.set_read_hold_span(std::time::Duration::from_millis(
            read_deadlines.read_hold_span,
        ));
        // Q-STRICT-READ-EIO: a strict read waits for its replica up to the
        // read span (what a read grant or a restart quarantine can outlive),
        // then ends `EIO`.
        meta.set_strict_wait_span(std::time::Duration::from_millis(read_deadlines.read_span));
        {
            let off_core = off_core.clone();
            meta.session().set_lone_guard(Arc::new(move || {
                off_core.lapse_unhanded(crate::authority_driver::wait_now_ms())
            }));
        }
        // The core's IO driver: the sync task (plan 30 M5).
        {
            let driver = crate::authority_driver::Driver::new(
                crate::authority_driver::DriverDeps {
                    meta: meta.clone(),
                    store_inner: store.inner().clone(),
                    log: log.with_partition(constellation_store_s3::log::PARTITION),
                    lease_mode,
                    e2e: e2e_keys.clone(),
                    peers: peers.clone(),
                    view: lease_view.clone(),
                    delegates: delegate_view.clone(),
                    epochs: epochs.clone(),
                    designations: designations.clone(),
                    placement: placement.clone(),
                    pins: pins.clone(),
                    publisher,
                    cache: cache.clone(),
                    chunk_store: store.clone(),
                    compression,
                    upload: upload.clone(),
                    forward: forward.clone(),
                    reintegration: reintegration.clone(),
                    state_dir: state_dir.clone(),
                    last_sync_ms: last_sync_ms.clone(),
                    pending_acks: pending_acks.clone(),
                    status: core_status.clone(),
                    config: core_config,
                    lock_flush: {
                        let flushers = lock_flushers.clone();
                        let meta = meta.clone();
                        Arc::new(move |ino, grant| {
                            let (outcome, views) = flushers.flush(ino, grant);
                            // No view: no kernel holds pages of the file
                            // (the sessions ended): nothing to launder, and
                            // the release may end (ADR-92 K18).
                            if views == 0 {
                                if let Some(mark) = meta.locks().mark_launder(ino, grant) {
                                    meta.locks().confirm_launder(ino, grant, mark);
                                }
                            }
                            outcome
                        })
                    },
                    view_roots: {
                        let flushers = lock_flushers.clone();
                        Arc::new(move || flushers.view_roots())
                    },
                    fault_reply_delay_ms: fault_forward_delay_ms,
                    holds: Some(holds.clone()),
                    off_core: off_core.clone(),
                    urgent_rx: Some(urgent_rx),
                    urgent_tx: Some(urgent_tx.clone()),
                    coalesce: Some(coalesce.clone()),
                },
                sync_tx.clone(),
                sync_rx,
            );
            // A panic in the core or the driver must not leave a mounted
            // filesystem whose every mutation now waits on a dead sync
            // task: the task's join error is turned into a loud abort
            // (the kill-9 model every scenario already covers), not a
            // silent wedge (M5 round 5).
            // The driver runs on a thread of its own, polled there by
            // `Handle::block_on`: its steps write the metadata store
            // synchronously, and a step that waits behind a slow journal
            // write (finding 08) used to block a worker of the shared
            // runtime, taking with it the tasks queued on that worker —
            // the P2P service among them, so a delegate's renewal that
            // reached the root during the stall was read only when the
            // stall ended (`delegate-store-stall` with the root stalled,
            // about half of the runs failed). The runtime's I/O and timers
            // are still driven by its own workers.
            let (done_tx, done_rx) = tokio::sync::oneshot::channel::<bool>();
            // A task of the runtime holds the sender of `gone`: when the
            // runtime is torn down (a process exit, a test's second engine on
            // the same state dir) it drops, and the thread lets go of the
            // driver and the store it holds.
            let (alive_tx, gone) = tokio::sync::oneshot::channel::<()>();
            rt.spawn(async move {
                let _alive = alive_tx;
                std::future::pending::<()>().await
            });
            let driver_rt = rt.clone();
            let spawned = std::thread::Builder::new()
                .name("cst-authority".into())
                .spawn(move || {
                    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        driver_rt.block_on(async move {
                            tokio::select! {
                                _ = driver.run() => {}
                                _ = gone => {}
                            }
                        })
                    }));
                    let _ = done_tx.send(r.is_err());
                });
            if let Err(error) = spawned {
                tracing::error!(%error, "could not start the authority driver's thread; aborting");
                crate::log_buffer::flush_process(std::time::Duration::from_millis(500));
                std::process::abort();
            }
            rt.spawn(async move {
                if let Ok(true) = done_rx.await {
                    tracing::error!("the authority driver panicked; aborting");
                    // The line that says why survives a healthy sink;
                    // a stalled one cannot hold the abort (plan 44).
                    crate::log_buffer::flush_process(std::time::Duration::from_millis(500));
                    std::process::abort();
                }
            });
        }
        // (Read before the core ran: no requester can predate it.)
        let _ = sync_tx.send(crate::sync::SyncRequest::Roster {
            stamp: crate::sync::RosterStamp {
                seq: 0,
                lapses: 0,
                issued: constellation_authority::WaitMs(i64::MIN),
            },
            read: initial_roster,
        });
        if !read_only_member {
            phase(&on_phase, "adopting the root directory owner");
            rt.block_on(adopt_root(&host, &meta, &sync_tx, &forward, node_id))
                .context("adopting the root directory owner")?;
        }
        phase(&on_phase, "starting the node's background tasks");
        let handing_off = Arc::new(AtomicBool::new(false));
        let snapshot_batches = Arc::new(crate::snapshot_batch::SnapshotBatcher::new(
            node_id,
            meta.clone(),
            snapshots.clone(),
            Arc::new(crate::snapshot_batch::EngineBatchHost {
                node_id,
                lease: lease_view.clone(),
                handing_off: handing_off.clone(),
                sync_tx: sync_tx.clone(),
                ack: crate::control_ack::ControlAck {
                    meta: meta.clone(),
                    tx: sync_tx.clone(),
                    lease: lease_view.clone(),
                },
                store: store.inner().clone(),
                lease_mode,
                peers: peers.clone(),
                next_req: std::sync::atomic::AtomicU64::new(1),
            }),
            forward.clone(),
            read_only_member,
        ));
        let bridge = Arc::new(crate::p2p::P2pBridge {
            snapshot_batches: snapshot_batches.clone(),
            node_id,
            nudge: sync_tx.clone(),
            urgent: urgent_tx,
            off_core: off_core.clone(),
            epochs: epochs.clone(),
            store: store.inner().clone(),
            coop: coop.clone(),
            placement: placement.clone(),
        });
        let mut own_record = crate::own_record::OwnRecord {
            node_id,
            claim,
            store: store.inner().clone(),
            meta: meta.clone(),
            departed: departed.clone(),
            sync_tx: sync_tx.clone(),
            in_doubt: false,
        };
        if peers.is_enabled() {
            // Refresh-on-miss: an unknown key may be a peer that mounted
            // after us, which on a cold start is the normal case rather than
            // the exception.
            {
                let (p, store_inner, epochs) =
                    (peers.clone(), store.inner().clone(), epochs.clone());
                peers.set_refresher(Arc::new(move || {
                    let (p, store_inner, epochs) = (p.clone(), store_inner.clone(), epochs.clone());
                    Box::pin(async move {
                        let _ = crate::p2p::refresh_peers(&p, store_inner, Some(&epochs)).await;
                    })
                }));
            }
            // Accept inbound peer connections.
            {
                let (peers, bridge) = (peers.clone(), bridge.clone());
                rt.spawn(async move { peers.serve(bridge).await });
            }
            // Join the gossip topic and consume it. Bootstrapping from the
            // registry replaces a global discovery service; the node that
            // mounts first has nobody to bootstrap from, so poll briefly for
            // a peer instead of joining a topic alone.
            {
                let (peers, bridge, store_inner, epochs) = (
                    peers.clone(),
                    bridge.clone(),
                    store.inner().clone(),
                    epochs.clone(),
                );
                rt.spawn(async move {
                    for _ in 0..40 {
                        if !peers.snapshot().is_empty() {
                            break;
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        crate::p2p::refresh_peers(&peers, store_inner.clone(), Some(&epochs)).await;
                    }
                    let bootstrap: Vec<constellation_net::EndpointId> =
                        peers.snapshot().iter().map(|p| p.addr.id).collect();
                    tracing::info!(bootstrap = bootstrap.len(), "joining the gossip topic");
                    match peers.join_topic(bootstrap).await {
                        Ok(rx) => constellation_net::run_gossip(peers.clone(), rx, bridge).await,
                        Err(e) => {
                            tracing::warn!(error = %e, "gossip unavailable; peers will poll S3")
                        }
                    }
                });
            }
            // Cooperative-cache digest publisher (DESIGN.md §7).
            {
                let coop = coop.clone();
                rt.spawn(async move { coop.publish_loop().await });
            }
            // Periodically re-read the registry so nodes that join later are
            // dialable and enrolled without a remount. Also detect our own
            // record being retired (admin leave under us) or removed.
            {
                let (peers, store_inner, epochs, node_id, sync_tx, off_core) = (
                    peers.clone(),
                    store.inner().clone(),
                    epochs.clone(),
                    node_id,
                    sync_tx.clone(),
                    off_core.clone(),
                );
                let version = version.clone();
                let background = background.clone();
                rt.spawn(async move {
                    let mut tick: u64 = 0;
                    loop {
                        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                        background.wait_active().await;
                        // Stamped before the LIST (the scan below is it).
                        let stamp = off_core.roster_stamp();
                        let scan =
                            crate::p2p::refresh_peers(&peers, store_inner.clone(), Some(&epochs))
                                .await;
                        if let Some(req) = crate::sync::roster_request(scan.as_ref(), stamp) {
                            let _ = sync_tx.send(req);
                        }
                        peers.probe_all().await;
                        tick += 1;
                        if tick.is_multiple_of(SLACK_REREAD_TICKS) {
                            reread_slack(&store_inner, &sync_tx).await;
                        }
                        if let Some(scan) = scan.as_ref() {
                            crate::p2p::republish_addr_if_changed(
                                &peers,
                                store_inner.clone(),
                                node_id,
                                &version,
                                scan,
                            )
                            .await;
                        }
                        own_record.check(scan.as_ref()).await;
                        unsent.tick(scan.as_ref()).await;
                    }
                });
            }
        } else {
            // P2P off: still refresh the epoch roster and watch our own record.
            let (store_inner, epochs, off_core) =
                (store.inner().clone(), epochs.clone(), off_core.clone());
            let sync_tx_roster = sync_tx.clone();
            let background = background.clone();
            rt.spawn(async move {
                let mut tick: u64 = 0;
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    background.wait_active().await;
                    tick += 1;
                    if tick.is_multiple_of(SLACK_REREAD_TICKS) {
                        reread_slack(&store_inner, &sync_tx_roster).await;
                    }
                    // Stamped before the LIST (the scan below is it).
                    let stamp = off_core.roster_stamp();
                    let scan = crate::epoch::poll_registry(&epochs, store_inner.clone()).await;
                    if let Some(req) = crate::sync::roster_request(scan.as_ref(), stamp) {
                        // A requester this holder has not polled yet (a
                        // node that mounted after our last read): the core
                        // polls it at once (plan 30 M13 round 2).
                        let _ = sync_tx_roster.send(req);
                    }
                    own_record.check(scan.as_ref()).await;
                    unsent.tick(scan.as_ref()).await;
                }
            });
        }
        // Designations are rare, operator-driven objects, but the daemon
        // must notice one appear/disappear without a remount (e.g. another
        // node ran `offline`). Poll less aggressively than the peer
        // registry since S3 LIST is not free and there is no gossip signal
        // for this yet.
        {
            let designations = designations.clone();
            let deleg_tx = sync_tx.clone();
            let background = background.clone();
            rt.spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                    background.wait_active().await;
                    designations.refresh().await;
                    // Plan 30 §M11 phase 2b: the root keeps the table in
                    // step with the designations (a no-op elsewhere).
                    if let Some((entries, damaged)) = designations.delegation_entries() {
                        let _ = deleg_tx
                            .send(crate::sync::SyncRequest::SyncDesignations { entries, damaged });
                    }
                }
            });
        }
        if peers.is_enabled() {
            let (placement, peers, lease_view) =
                (placement.clone(), peers.clone(), lease_view.clone());
            let background = background.clone();
            rt.spawn(async move {
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(5)).await;
                    background.wait_active().await;
                    let status = lease_view.status();
                    if !(status.held && status.holder == node_id) || lease_view.is_lost() {
                        continue;
                    }
                    placement.gossip_rtts(&peers, node_id).await;
                    if let Some(best) = placement.recommend(node_id, &peers) {
                        placement.note_offer(best);
                        let _ = peers
                            .request_to_node(
                                best,
                                &constellation_net::Payload::LeaseOffer {
                                    part: constellation_store_s3::log::PARTITION.to_string(),
                                    epoch: status.epoch,
                                },
                            )
                            .await;
                    }
                }
            });
        }
        let stop = Arc::new(AtomicBool::new(false));
        rt.spawn(holds.clone().run(stop.clone()));
        // Plan 32 §6.3: the space-accounting index. Under the default
        // `auto` its task sleeps until something asks for a size.
        let snapacct = crate::snapacct::SnapAcctService::new(
            snapacct_config,
            crate::snapacct::SnapAcctDeps {
                meta: meta.clone(),
                chunks: store.clone(),
                tree: tree_access.clone(),
                // A refresh with nothing new is then one GET that misses
                // and one of the known head (`discover_head`).
                commits: constellation_store_s3::CommitChain::new(store.inner().clone())
                    .with_sealing(tree_sealing.clone())
                    .with_probe_window(1),
                dir: state_dir.join(crate::snapacct::service::DIR),
                fs_uuid: fsmeta.uuid.to_string(),
            },
        );
        rt.spawn(snapacct.clone().run(stop.clone(), Some(background.clone())));
        // Read-time atime flush ticker (plan 20). Off-mode accumulators
        // never queue anything, so this loop drains empty and is cheap;
        // it only does work when the operator opted in.
        if atime.mode() != crate::atime::AtimeMode::Off {
            let (atime, meta, lease_view, forward, sync_tx, stop) = (
                atime.clone(),
                meta.clone(),
                lease_view.clone(),
                forward.clone(),
                sync_tx.clone(),
                stop.clone(),
            );
            let background = background.clone();
            rt.spawn(async move {
                let period = crate::atime::flush_interval();
                loop {
                    tokio::time::sleep(period).await;
                    background.wait_active().await;
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    atime_flush_once(
                        &atime,
                        &meta,
                        &lease_view,
                        &sync_tx,
                        &forward,
                        node_id,
                        read_only_member,
                    )
                    .await;
                }
            });
        }
        // Snapshot scheduler ticker (plan 32 Steps 3.2–3.3). Without a
        // `user.constellation.snapshots` policy anywhere a tick reads the
        // local replica's xattr index and stops: no S3 request at all.
        let snapsched = crate::snapsched::Scheduler::new(crate::snapsched::SchedDeps {
            node_id,
            store: store.inner().clone(),
            meta: meta.clone(),
            batches: snapshot_batches.clone(),
            lease_mode,
            read_only_member,
            departed: departed.clone(),
            epoch_frozen: Some(epochs.writes_refused.clone()),
            last_sync_ms: last_sync_ms.clone(),
            stats: snapsched_stats.clone(),
            config: crate::snapsched::SchedConfig::from_env(),
            clock: crate::snapsched::wall_clock(),
            snapacct: Some(snapacct.clone()),
        });
        snapsched.spawn(&rt, stop.clone(), Some(background.clone()));
        // Retention pruner ticker (plan 22, Step 4). The default has no
        // marked roots, so a run walks nothing and is cheap; it only does
        // work once an operator sets a `user.constellation.prune` policy.
        {
            let (store_inner, meta, lease_view, forward, stop, departed, epoch_frozen) = (
                store.inner().clone(),
                meta.clone(),
                lease_view.clone(),
                forward.clone(),
                stop.clone(),
                departed.clone(),
                epochs.writes_refused.clone(),
            );
            let sync_tx = sync_tx.clone();
            let prune_stats = prune_stats.clone();
            let last_sync_ms = last_sync_ms.clone();
            let background = background.clone();
            rt.spawn(async move {
                let mut timer = tokio::time::interval(crate::prune::interval());
                timer.tick().await;
                loop {
                    timer.tick().await;
                    background.wait_active().await;
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    if !crate::prune::enabled() {
                        continue;
                    }
                    let lag = std::time::Duration::from_millis(
                        crate::prune::wait_ms()
                            .saturating_sub(last_sync_ms.load(Ordering::Relaxed)),
                    );
                    let deps = crate::prune::PruneDeps {
                        store: store_inner.clone(),
                        meta: meta.clone(),
                        sync_tx: sync_tx.clone(),
                        lease: lease_view.clone(),
                        forward: forward.clone(),
                        node_id,
                        lease_mode,
                        read_only_member,
                        departed: departed.clone(),
                        epoch_frozen: Some(epoch_frozen.clone()),
                        stats: prune_stats.clone(),
                        replica_lag: lag,
                    };
                    if let Err(error) = crate::prune::run(&deps, None, false).await {
                        tracing::warn!(%error, "periodic prune pass failed");
                    }
                }
            });
        }

        if reintegrate_on_mount {
            let (reply, receive) = tokio::sync::oneshot::channel();
            sync_tx
                .send(crate::sync::SyncRequest::Reintegrate(reply))
                .map_err(|_| anyhow::anyhow!("sync task stopped before automatic reintegration"))?;
            rt.block_on(receive)
                .context("automatic reintegration task stopped")?
                .map_err(anyhow::Error::msg)
                .context("automatic reintegration after mount")?;
        }

        let kernel_inval = kernel_inval::enabled().then(kernel_inval::KernelInvalidator::start);
        let lifecycle_of_hook = Arc::new(std::sync::OnceLock::<
            std::sync::Weak<crate::lifecycle::Lifecycle>,
        >::new());
        {
            // Every foreign apply feeds the kernel invalidations and the
            // cooperative cache's fresh-chunk hints (who wrote the chunks
            // a new manifest names, `coop::fresh`).
            let inval = kernel_inval.as_ref().map(|k| k.hook());
            let coop = coop.clone();
            let lifecycle = lifecycle_of_hook.clone();
            meta.set_foreign_apply_hook(Box::new(move |records| {
                if let Some(inval) = &inval {
                    inval(records);
                }
                coop.note_foreign_records(records);
                // (None yet: no view is open.)
                if let Some(lifecycle) = lifecycle.get().and_then(std::sync::Weak::upgrade) {
                    for view in lifecycle.open_views() {
                        view.foreign_applied(records);
                    }
                }
            }));
            // Plan 42 §5.1.5: so does every row a stranding pass restores.
            if let Some(k) = &kernel_inval {
                let open = hold_sources.clone();
                meta.set_rollback_hook(k.rollback_hook(move || open.open_inos()));
            }
        }
        let kq_clearer = match (&kernel_inval, locks_cluster) {
            (Some(k), true) => crate::locks::KqClearer::start(&meta, &k.inodes()),
            _ => Default::default(),
        };
        // Plan 31 C8: the host's lifecycle, applied from now on.
        let lifecycle = crate::lifecycle::Lifecycle::new(
            profile.clone(),
            crate::lifecycle::LifecycleDeps {
                sync_tx: sync_tx.clone(),
                peers: peers.clone(),
                upload: upload.clone(),
                write_mode: write_mode.clone(),
                meta: meta.clone(),
                lease: lease_view.clone(),
                core_status: core_status.clone(),
                background,
                rt: rt.clone(),
                sticky_release_wait: Duration::from_millis(sticky_release_wait_ms),
            },
        );
        let _ = lifecycle_of_hook.set(Arc::downgrade(&lifecycle));
        if profile.leases == crate::LeaseMode::ForwardOnly
            || profile.p2p == crate::P2pMode::DialOnly
            || profile.uploads == crate::UploadMode::UnmeteredOnly
            || profile.background == crate::BackgroundMode::OnDemand
        {
            tracing::info!(
                p2p = profile.p2p.as_str(),
                leases = profile.leases.as_str(),
                uploads = profile.uploads.as_str(),
                background = profile.background.as_str(),
                "engine profile"
            );
        }
        lifecycle.spawn(&host.lifecycle, stop.clone());
        Ok(Engine {
            lifecycle,
            credentials,
            host,
            profile,
            allotment,
            kernel_inval,
            kq_clearer,
            op_watch: OpWatch::from_env("fuse-watch"),
            node_id,
            incarnation,
            next_rid_seq: Arc::new(AtomicU64::new(crate::view::FIRST_RID_SEQ)),
            fsmeta,
            listing,
            backend_url,
            state_dir,
            meta,
            store,
            cache,
            tree_nodes: tree_access.nodes.clone(),
            compression,
            snapshots,
            snapshot_batches,
            snapsched,
            staging_dir,
            staging_budget,
            lease_mode,
            lease: lease_view,
            delegates: delegate_view,
            core_status,
            off_core,
            pending_acks,
            acquire_deadline,
            write_mode,
            sync_tx,
            coalesce,
            peers,
            epochs,
            designations,
            coop,
            upload,
            forward,
            placement,
            departed,
            unsent_nodes,
            atime,
            prune_stats,
            snapsched_stats,
            snapacct,
            last_sync_ms,
            read_only_member,
            fsync_s3,
            fsync_waits: Arc::new(crate::fsync_wait::FsyncWaits::new(
                fsync_timeout.unwrap_or_else(crate::fsync_wait::timeout_from_env),
            )),
            cto_strict,
            locks_cluster,
            lock_owner_wait_max_ms,
            sticky_release_wait_ms,
            lock_poll_ms,
            lock_flushers,
            hold_sources,
            holds,
            pins,
            reintegration,
            stop,
            reads_abort: Arc::new(AtomicBool::new(false)),
            handing_off,
            rt,
            started: Instant::now(),
            views: Mutex::new(HashMap::new()),
            next_view_id: AtomicU64::new(1),
            shutdown_started: AtomicBool::new(false),
            no_log_at_exit: AtomicBool::new(false),
            connected_at_exit: Mutex::new(None),
            drop_sessions_deferred: AtomicU64::new(0),
            shutdown_error: Mutex::new(None),
            shutdown_warning: Mutex::new(None),
            unpublished: Mutex::default(),
            stopping: Arc::default(),
        })
    }

    /// Open a view of this node for a frontend with `caps`, delivering
    /// its cache invalidations to `events` (plan 31 §4). Resolves the
    /// spec's root (a subtree, a frozen snapshot, or a writable clone of
    /// one, created here), applies its labels, QoS and `confine_links`,
    /// and registers the view with the node's lock flushes, open-orphan
    /// holds and — unless it is frozen — invalidation delivery. Close it
    /// with [`Self::close_view`].
    pub fn open_view(
        &self,
        spec: ViewSpec,
        caps: FrontendCaps,
        events: Arc<dyn FrontendEvents>,
    ) -> Result<Arc<View>> {
        self.open_view_with(spec, caps, events, None)
    }

    /// Reopen a view handed over from another process (plan 31 §6.11): a
    /// [`ViewHandoff`]'s spec (already resolved: no clone is made) with its
    /// handle table imported before the view serves anything. Everything
    /// else is [`Self::open_view`]'s.
    pub fn open_view_resumed(
        &self,
        spec: ViewSpec,
        handles: HandleTableSnapshot,
        caps: FrontendCaps,
        events: Arc<dyn FrontendEvents>,
    ) -> Result<Arc<View>> {
        if spec.rw_snapshot {
            bail!("a handed-over view spec is resolved: it names no snapshot to clone");
        }
        self.open_view_with(spec, caps, events, Some(handles))
    }

    /// What reopens `view` in the next process ([`Self::open_view_resumed`]):
    /// its resolved spec and its handle table. Take it once nothing
    /// reaches the view any more (its frontend detached).
    pub fn export_view(&self, view: &View) -> Result<ViewHandoff> {
        let spec = self
            .views
            .lock()
            .unwrap()
            .get(&view.id())
            .map(|v| v.resolved.clone())
            .with_context(|| format!("view {} is not open", view.id()))?;
        Ok(ViewHandoff {
            spec,
            handles: view.export_handles(),
        })
    }

    fn open_view_with(
        &self,
        spec: ViewSpec,
        caps: FrontendCaps,
        events: Arc<dyn FrontendEvents>,
        resumed: Option<HandleTableSnapshot>,
    ) -> Result<Arc<View>> {
        if self.shutdown_started.load(Ordering::SeqCst) {
            bail!("engine is shutting down; retry once it has exited");
        }
        let selector = spec
            .root
            .contains('@')
            .then(|| snapshot::split_selector(&spec.root))
            .transpose()?;
        if spec.rw_snapshot && selector.is_none() {
            bail!("--rw is only valid when mounting <path>@<snapshot>");
        }
        // A handed-over `ephemeral` spec names the temporary clone itself.
        let mut ephemeral_clone = (resumed.is_some() && spec.ephemeral && selector.is_none())
            .then(|| snapshot::normalize_path(&spec.root));
        let mounted_path = if let Some((source_path, snapshot_name)) = &selector {
            if spec.rw_snapshot {
                let destination = if spec.ephemeral {
                    format!(
                        "/.constellation-ephemeral-{}-{}",
                        std::process::id(),
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|duration| duration.as_millis())
                            .unwrap_or(0)
                    )
                } else {
                    let clone_name = spec
                        .clone_name
                        .as_deref()
                        .context("--rw snapshot mounts require --clone-name or --ephemeral")?;
                    snapshot::clone_path(source_path, clone_name)
                };
                let ack = crate::control_ack::ControlAck {
                    meta: self.meta.clone(),
                    tx: self.sync_tx.clone(),
                    lease: self.lease.clone(),
                };
                ack.clone_snapshot(
                    &self.rt,
                    &self.snapshots,
                    (source_path, snapshot_name),
                    &destination,
                    &self.clone_lease_wait(),
                )
                .map_err(|error| {
                    if spec.ephemeral && crate::control_ack::is_unknown(&error) {
                        tracing::warn!(path = %destination, "an ephemeral clone may stay behind: if the directory is there, delete it by hand");
                    }
                    anyhow::Error::msg(error)
                })?;
                if spec.ephemeral {
                    ephemeral_clone = Some(destination.clone());
                }
                destination
            } else {
                source_path.clone()
            }
        } else {
            snapshot::normalize_path(&spec.root)
        };
        let frozen = spec.is_frozen();
        // (A frontend that caches nothing has nothing to drop, and could not
        // answer that it did.)
        let caches = caps.push_inval != constellation_vfs::PushInval::None;
        let mut view = View::new(
            FsDependencies {
                inflight: self
                    .kernel_inval
                    .as_ref()
                    .map_or_else(kernel_inval::InFlight::disabled, |k| k.inflight()),
                listing: self.listing.clone(),
                meta: self.meta.clone(),
                store: self.store.clone(),
                cache: self.cache.clone(),
                rt: self.rt.clone(),
                sync: Some(SyncHandle {
                    tx: self.sync_tx.clone(),
                    coalesce: Some(self.coalesce.clone()),
                    fsync_s3: self.fsync_s3,
                    fsync: self.fsync_waits.clone(),
                    cto_strict: self.cto_strict,
                    locks: self.locks_cluster.then(|| {
                        self.meta
                            .locks()
                            .set_first_use_budget_ms(crate::locks::first_use_budget_ms(&self.meta));
                        // Plan 30 §M14 phase 2: a recalled grant's release
                        // that waits for tagged mutations goes on as soon
                        // as the last of them is answered.
                        let tx = self.sync_tx.clone();
                        self.meta.locks().set_release_wake(Arc::new(move |ino| {
                            let _ = tx.send(crate::sync::SyncRequest::LockReleaseWake { ino });
                        }));
                        Arc::new(crate::locks::ClusterLocks {
                            meta: self.meta.clone(),
                            tx: self.sync_tx.clone(),
                            inval: self.kernel_inval.as_ref().map(|k| k.inodes()),
                            lineage: Default::default(),
                            owner_wait_max: std::time::Duration::from_millis(
                                self.lock_owner_wait_max_ms,
                            ),
                            poll_hint: std::time::Duration::from_millis(self.lock_poll_ms),
                            waits: Default::default(),
                            orphans: Default::default(),
                            kq: self.kq_clearer.clone(),
                        })
                    }),
                    lease: self.lease.clone(),
                    delegates: self.delegates.clone(),
                    acquire_deadline: self.acquire_deadline,
                    epoch_frozen: Some(self.epochs.writes_refused.clone()),
                    epoch_active: Some(self.epochs.active.clone()),
                    departed: Some(self.departed.clone()),
                    read_only_member: self.read_only_member,
                    write_mode: self.write_mode.clone(),
                    node_id: self.node_id,
                    incarnation: self.incarnation,
                    next_rid_seq: self.next_rid_seq.clone(),
                    acked: self.pending_acks.clone(),
                    reads_abort: self.reads_abort.clone(),
                }),
                coop: Some(self.coop.clone()),
                staging_dir: self.staging_dir.clone(),
                staging_budget: self.staging_budget.clone(),
                snapshots: self.snapshots.clone(),
                atime: self.atime.clone(),
                prune_stats: self.prune_stats.clone(),
                snapsched_stats: self.snapsched_stats.clone(),
                holds: Some(self.holds.clone()),
                watch: self.op_watch.clone(),
                caps,
                host: self.host.clone(),
            },
            self.fsmeta.chunk_size,
            self.compression,
        );
        if let Some(handles) = &resumed {
            // Before the root: a snapshot root's synthetic key then finds
            // the number the kernel knows it by.
            view.import_handles(handles);
        }
        let rooted = match &selector {
            Some((path, name)) if !spec.rw_snapshot => view.set_snapshot_root(path, name),
            _ => view.set_subtree_root(&mounted_path),
        };
        if let Err(error) = rooted {
            self.remove_ephemeral(&view, ephemeral_clone.as_deref());
            return Err(error);
        }
        view.apply_spec(&spec);
        // What this view is, resolved: reopening it (a handover) must not
        // clone again.
        let resolved = if spec.rw_snapshot || ephemeral_clone.is_some() {
            ViewSpec {
                root: mounted_path.clone(),
                rw_snapshot: false,
                clone_name: None,
                ephemeral: ephemeral_clone.is_some(),
                ..spec.clone()
            }
        } else {
            spec.clone()
        };
        let id = self.next_view_id.fetch_add(1, Ordering::Relaxed);
        view.set_id(id);
        let view = Arc::new(view);
        view.bind();
        tracing::info!(
            view = id,
            root = %spec.root,
            labels = ?spec.labels,
            confine_links = spec.confine_links,
            qos = ?spec.qos,
            "view opened"
        );
        // Plan 30 §M14: a recalled lock grant's flush reaches this view's
        // write state; DESIGN.md §3: its open handles hold orphans.
        self.lock_flushers.register(
            id,
            Arc::downgrade(&(view.clone() as Arc<dyn crate::locks::LockFlush>)),
        );
        self.hold_sources.register(
            id,
            Arc::downgrade(&(view.clone() as Arc<dyn crate::holds::OpenHandles>)),
        );
        if let (Some(k), true) = (&self.kernel_inval, caches && !frozen) {
            k.register(id, events, view.view_root());
            // In this order: see `ClusterLocks::make_ready`.
            self.meta.locks().view_added();
        }
        self.lifecycle.register_view(id, Arc::downgrade(&view));
        self.views.lock().unwrap().insert(
            id,
            OpenView {
                resolved,
                info: ViewInfo {
                    id,
                    root: spec.root.clone(),
                    labels: spec.labels.clone(),
                    since: Instant::now(),
                },
                quota_cache: view.quota_cache_handle(),
                subtree_quota_cache: view.subtree_quota_cache_handle(),
                ephemeral_clone,
            },
        );
        Ok(view)
    }

    /// Has the kernels of this node's views drop files' pages.
    #[cfg(test)]
    pub(crate) fn inodes(&self) -> kernel_inval::InodeInvalidator {
        self.kernel_inval.as_ref().expect("an invalidator").inodes()
    }

    /// The frontend serving `view` is gone: unregister it, remove its
    /// ephemeral clone, and let the hold writer publish that its handles
    /// closed. Returns whether it was the last open view. Idempotent.
    pub fn close_view(&self, view: &View) -> bool {
        let id = view.id();
        // What a failed last close left goes with the view.
        let lost = self.publish_left(Some(id), shutdown_stall_limit(), true);
        if !lost.is_empty() {
            tracing::error!(
                view = id,
                files = %lost.join(", "),
                "the writes of these files could not be published and are lost with their view"
            );
            self.unpublished.lock().unwrap().insert(id, lost);
        }
        // No `release` will arrive for whatever this frontend had open,
        // so the passthrough handles' pins go now rather than whenever
        // the last `Arc<View>` happens to die (plan 38 §3(c)).
        view.drop_all_passthrough();
        view.drop_all_zero_copy();
        // Nor a `RELEASEDIR` for its open directories: their listing pins
        // (node-wide, plan 40 §4.9) go now too.
        view.release_dir_streams();
        if let Some(k) = &self.kernel_inval {
            k.unregister(id);
        }
        self.lock_flushers.unregister(id);
        self.hold_sources.unregister(id);
        self.lifecycle.unregister_view(id);
        self.holds.nudge();
        let (entry, now_empty) = {
            let mut views = self.views.lock().unwrap();
            let entry = views.remove(&id);
            (entry, views.is_empty())
        };
        if let Some(entry) = entry {
            self.remove_ephemeral(view, entry.ephemeral_clone.as_deref());
        }
        now_empty
    }

    /// A view whose frontend was handed over to another process (plan 31
    /// §6.11): stop delivering to it and forget it, but leave its
    /// ephemeral clone (the next process serves it) and its open-orphan
    /// claims (the next process's hold writer takes them over; a
    /// withdrawal now would let another node reap an orphan an
    /// application still has open).
    pub fn close_view_for_handover(&self, view: &View) {
        let id = view.id();
        // Not `drop_all_passthrough`, unlike `close_view`: the kernel goes
        // on serving the handed-over passthrough handles from the backing
        // files this process registered, so their chunks stay pinned here
        // until the process `exec`s (the view lives that long), and the
        // resumed view re-pins them from the snapshot (plan 38 Z3b).
        if let Some(k) = &self.kernel_inval {
            k.unregister(id);
        }
        self.lock_flushers.unregister(id);
        self.lifecycle.unregister_view(id);
        self.views.lock().unwrap().remove(&id);
    }

    fn remove_ephemeral(&self, view: &View, path: Option<&str>) {
        if let Some(path) = path {
            let removed =
                tokio::task::block_in_place(|| remove_live_subtree(&self.meta, view, path));
            if let Err(e) = removed {
                tracing::warn!(error = %e, path, "an ephemeral clone stays behind, whole or in part: delete the directory by hand");
            }
        }
    }

    /// Try once more to publish the writes that failed closes left in the open
    /// view `view`, or in every open view (`None`): what a shutdown, a `leave`
    /// and an unmount ask first. The files that still have unpublished writes,
    /// each by its path and why. After `stall` without a file published, the
    /// rest is named untried. `last`: nothing is tried after this ([`View::publish_left`]).
    pub fn publish_left(&self, view: Option<u64>, stall: Duration, last: bool) -> Vec<String> {
        self.publishing_views()
            .iter()
            .filter(|v| view.is_none_or(|id| id == v.id()))
            .flat_map(|v| v.publish_left(stall, last))
            .collect()
    }

    /// The files whose writes could not be published, of every open view, at most
    /// `most` of them.
    pub(crate) fn failed_files(
        &self,
        most: usize,
    ) -> Vec<constellation_control::proto::types::UnpublishedFile> {
        let mut files = Vec::new();
        for view in self.publishing_views() {
            files.extend(view.failed_files(most - files.len()));
        }
        files
    }

    pub(crate) fn failed_count(&self) -> u64 {
        self.publishing_views()
            .iter()
            .map(|v| v.failed_count())
            .sum()
    }

    fn publishing_views(&self) -> Vec<Arc<View>> {
        let mut open = self.lifecycle.open_views();
        {
            // (An ephemeral clone goes with its view, files and all.)
            let views = self.views.lock().unwrap();
            open.retain(|v| {
                views
                    .get(&v.id())
                    .is_none_or(|o| o.ephemeral_clone.is_none())
            });
        }
        open
    }

    /// Another at each start of the engine ([`Self::views`]' ids are not).
    pub fn incarnation(&self) -> u32 {
        self.incarnation
    }

    /// What was lost with the closed views, by view.
    pub fn lost_with_views(&self) -> BTreeMap<u64, String> {
        let said = |files: &Vec<String>| {
            let files = some_files(files);
            format!("the writes of {files} could not be published and are lost")
        };
        let unpublished = self.unpublished.lock().unwrap();
        unpublished.iter().map(|(v, f)| (*v, said(f))).collect()
    }

    /// The clone that the ephemeral view `id` serves; `None` for any other view.
    pub fn ephemeral_clone(&self, id: u64) -> Option<String> {
        self.views.lock().unwrap().get(&id)?.ephemeral_clone.clone()
    }

    /// The open views.
    pub fn views(&self) -> Vec<ViewInfo> {
        let mut views: Vec<ViewInfo> = self
            .views
            .lock()
            .unwrap()
            .values()
            .map(|v| v.info.clone())
            .collect();
        views.sort_by_key(|v| v.id);
        views
    }

    /// The kernel invalidator's counters: sent, deferred, dropped.
    pub fn kernel_inval_counts(&self) -> (u64, u64, u64) {
        self.kernel_inval.as_ref().map_or((0, 0, 0), |k| {
            let s = k.stats();
            (
                s.sent.load(Ordering::Relaxed),
                s.deferred.load(Ordering::Relaxed),
                s.dropped.load(Ordering::Relaxed),
            )
        })
    }

    /// Wait until every cache invalidation queued so far has been
    /// delivered to the views' [`FrontendEvents`] (or dropped as
    /// redundant): `true` then, `false` if `timeout` ran out first (see
    /// `KernelInvalidator::wait_idle`). Immediately `true` with
    /// invalidation off (`CONSTELLATION_KERNEL_INVALIDATE=0`). The
    /// invalidations a foreign apply produces are queued before the apply
    /// returns, so this is the barrier after one (the conformance kit's
    /// `settle`).
    pub fn wait_invalidations_delivered(&self, timeout: Duration) -> bool {
        self.kernel_inval
            .as_ref()
            .is_none_or(|k| k.wait_idle(timeout))
    }

    /// Invalidate every open view's cached quota cap after a live
    /// `SetQuota`. Quota is node-level, but each view keeps its own
    /// short-TTL read of it (`QUOTA_CACHE_TTL`), which a single-view
    /// invalidation would leave stale in the others.
    pub fn invalidate_quota_caches(&self) {
        for view in self.views.lock().unwrap().values() {
            View::invalidate_quota_cache(&view.quota_cache);
            View::invalidate_quota_cache(&view.subtree_quota_cache);
        }
    }

    /// `repair drop-held`: the lost chunks every open view's write session
    /// of `ino` has sealed (`View::live_write_sessions`).
    pub fn live_write_sessions(&self, ino: u64) -> constellation_meta::LiveSessions {
        let mut live = constellation_meta::LiveSessions::default();
        for view in self.lifecycle.open_views() {
            let one = view.live_write_sessions(ino);
            live.hashes.extend(one.hashes);
            live.in_flight |= one.in_flight;
        }
        live
    }

    /// `repair drop-held` dropped `lost`: the write sessions of `ino` that
    /// sealed one of them fail (`View::fail_write_session_naming`).
    /// Returns how many.
    pub fn fail_write_sessions_naming(
        &self,
        ino: u64,
        lost: &std::collections::BTreeSet<replicix_chunkfmt::ChunkHash>,
    ) -> (usize, usize) {
        use crate::view::SessionFate;
        let (mut failed, mut busy) = (0, 0);
        for view in self.lifecycle.open_views() {
            match view.fail_write_session_naming(ino, lost) {
                SessionFate::Failed => failed += 1,
                SessionFate::Busy => busy += 1,
                SessionFate::Untouched => {}
            }
        }
        self.drop_sessions_deferred
            .fetch_add(busy as u64, Ordering::Relaxed);
        (failed, busy)
    }

    /// Write sessions (or flushes in flight) `repair drop-held` could not
    /// discard since start; their lost chunks stay held (`status.held`).
    pub fn note_drop_sessions_deferred(&self, n: u64) {
        self.drop_sessions_deferred.fetch_add(n, Ordering::Relaxed);
    }

    pub fn drop_sessions_deferred(&self) -> u64 {
        self.drop_sessions_deferred.load(Ordering::Relaxed)
    }

    /// How a clone made here waits for the write lease.
    pub(crate) fn clone_lease_wait(&self) -> crate::control_ack::LeaseWait {
        let forwards = self.core_status.lock().unwrap().authority.forwards();
        crate::control_ack::LeaseWait {
            longest: if forwards {
                Duration::ZERO
            } else {
                crate::control_ack::CLONE_LEASE_WAIT
            },
            stopping: self.stopping.clone(),
        }
    }

    /// The node is to end, before [`Self::shutdown`]: a view that is being opened
    /// waits for no other node any more.
    pub fn begin_stop(&self) {
        self.stopping.store(true, Ordering::SeqCst);
    }

    /// The node goes on after all: its host could not end it.
    pub fn cancel_stop(&self) {
        self.stopping.store(false, Ordering::SeqCst);
    }

    /// Whether the node is to end ([`Self::begin_stop`]) or [`Self::shutdown`] was called:
    /// a host takes no new view.
    pub fn is_stopping(&self) -> bool {
        self.stopping.load(Ordering::SeqCst) || self.is_shutting_down()
    }

    /// Whether [`Self::shutdown`] has begun (new views are refused).
    pub fn is_shutting_down(&self) -> bool {
        self.shutdown_started.load(Ordering::SeqCst)
    }

    /// Clean shutdown: drain the uploads and the shipper, publish,
    /// release the lease, withdraw the open-orphan claim. Idempotent —
    /// called once, when the last view closes or on a signal; later calls
    /// are a harmless no-op (and [`Self::is_shutting_down`] refuses new
    /// views from the first). The host removes its own files (a daemon's
    /// `control.sock`/`daemon.pid`) after it.
    ///
    /// A drain that fails (records held back behind a lost chunk, S3
    /// unreachable, a drain that stops making progress) never blocks the
    /// exit: the journal, the pending-upload rows and the held set all
    /// stay in `meta.db` and the chunks in the cache, and the next mount
    /// ships them. If anything is actually left unshipped, the error is
    /// logged, returned, and recorded for [`Self::shutdown_error`] so the
    /// foreground `mount` exits non-zero; a failure that left nothing
    /// behind (typically the lease release losing a race, which costs
    /// peers at most a TTL) is only a warning.
    pub fn shutdown(&self) -> Result<()> {
        self.shutdown_inner(true)
    }

    /// [`Self::shutdown`] before a session handover (plan 31 §6.11): the
    /// same drain, publish and lease release — the next process restarts
    /// on this state dir exactly as a remount would — except that the
    /// open-orphan claim is left in place for the next process's hold
    /// writer (applications still hold those files open, across the
    /// handover). The replica is synced to disk last: the process may
    /// `exec` rather than exit, and nothing is dropped then.
    ///
    /// Every P2P connection is closed last, with a close frame
    /// ([`Self::close_p2p_for_successor`]): the new image has this node's
    /// identity on a new port, and a peer that is not told keeps answering
    /// into the old connection for its 2 s restart probe.
    pub fn shutdown_for_handover(&self) -> Result<()> {
        let result = self.shutdown_inner(false);
        if let Err(error) = self.meta.sync() {
            tracing::warn!(%error, "syncing the replica before the handover failed");
        }
        self.close_p2p_for_successor();
        result
    }

    /// Say goodbye on P2P before the process gives its node identity to
    /// a successor (the in-place upgrade's `exec`, the local handoff's
    /// exit): every connection is closed with a close frame and the
    /// endpoint closed ([`constellation_net::Peers::close_for_successor`]),
    /// so each peer drops its pooled connection to this incarnation now and
    /// its next request reaches the successor, instead of the successor's
    /// first request waiting for the peer's answer into the dead connection
    /// until its 2 s restart probe (a delegation's first renewal after a
    /// resume: 2.0-2.7 s before). Bounded by [`SUCCESSOR_CLOSE_BUDGET`]; a
    /// peer that does not acknowledge in time is left to its probe. Nothing
    /// is sent or accepted on P2P afterwards, so call it once nothing needs
    /// it. A plain daemon exit could say goodbye the same way (not done:
    /// there is no successor whose first request waits).
    pub fn close_p2p_for_successor(&self) {
        if !self.peers.is_enabled() {
            return;
        }
        let peers = self.peers.clone();
        let started = Instant::now();
        let closed = self.rt.block_on(async move {
            tokio::time::timeout(SUCCESSOR_CLOSE_BUDGET, peers.close_for_successor())
                .await
                .ok()
        });
        let took_ms = started.elapsed().as_millis() as u64;
        match closed {
            Some(closed) => {
                tracing::info!(
                    closed,
                    took_ms,
                    "closed every P2P connection for the successor"
                )
            }
            None => tracing::warn!(
                took_ms,
                "peers did not acknowledge the close of their P2P connections in time; \
                 they fall back to probing this incarnation"
            ),
        }
    }

    /// Stop for a handoff to a **successor on this very state dir**, with
    /// no drain at all (plan 37 §8's engine-pod replacement): new views are
    /// refused, the background loops stop, and the replica is synced. The
    /// journal, the `pending_upload` rows, the held set and the cached
    /// chunks stay where they are, the lease and the open-orphan claims
    /// stay this node's — and the successor, the same node identity on the
    /// same `meta.db`, picks every one of them up as it would after a
    /// restart: the sync task drains the pending uploads and ships the
    /// journal, and the lease, still naming this node and unreleased, is
    /// re-adopted at its epoch through the takeover gate (M4,
    /// `Plan::Claim` over our own lease) instead of being released and
    /// re-acquired.
    ///
    /// So the caller must exit (or otherwise give the state dir up) at
    /// once, never serve again, and never let anything but this state dir's
    /// next opener use the identity. What it leaves is exactly what a
    /// process crash at this instant leaves — commits reach the OS on
    /// commit (`Meta::sync`'s doc), and a crash at any point is already
    /// lossless and re-adopted — plus the sync, which closes the power-loss
    /// window; anything the core still does before the exit (a ship in
    /// flight, a renewal) is what it could have been doing at a crash.
    /// What it saves is the drain: chunk uploads and the journal's ship,
    /// unbounded under a busy writer on a slow bucket, no longer stand
    /// between the old process and the new one serving.
    ///
    /// First, though, the lease's committed backups are asked to hold
    /// their seal watch for [`LOCAL_HANDOFF_BACKUP_HOLD`] (bounded by one
    /// backup round trip): the successor is silent until its engine has
    /// started, longer than a backup's takeover budget, and a backup that
    /// sealed the epoch meanwhile would leave the successor without one
    /// (`PeerMsg::BackupHold`). Returns the backups that confirmed.
    ///
    /// Last, every P2P connection is closed with a close frame
    /// ([`Self::close_p2p_for_successor`]): the successor has this node's
    /// identity, and its first request would otherwise wait for a peer's
    /// answer into the dead incarnation's connection (the peers' 2 s
    /// restart probe). The exit that follows is silence to the backups
    /// holding their seal watch either way, and a closed connection is
    /// nothing more than that to them. One consequence: under `ack=s3`, a
    /// peer with no live log-stream subscription decides the holder's
    /// liveness on link state alone, so its takeover clock now starts at
    /// this close rather than when the dead connection was noticed (3-30 s
    /// later): it may take the lease about 1.5 s after the handoff, before
    /// the successor serves. That is fenced by the log-slot CAS (latency,
    /// not safety); the K5 local-handoff scenarios and an `ack=s3` local
    /// handoff must be run before the next CSI gate, and this call dropped
    /// if they regress.
    pub fn stop_for_local_handoff(&self) -> Result<Vec<u64>> {
        let held = self.hold_backups_for_handoff();
        self.shutdown_started.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::Relaxed);
        self.handing_off.store(true, Ordering::SeqCst);
        let backlog =
            crate::held::count_or_unread(constellation_meta::MetaStore::journal_len(&*self.meta));
        let pending = crate::held::count_or_unread(self.meta.pending_upload_count());
        tracing::info!(
            journal_backlog = %backlog,
            pending_uploads = %pending,
            backups_holding = ?held,
            "stopping for a handoff on this state dir: the successor ships what is left"
        );
        let synced = self
            .meta
            .sync()
            .context("syncing the replica before the handoff");
        // A closed connection is silence to the backups holding their seal
        // watch, as the exit that follows is (`BackupHold` extends
        // `last_heard`; no link event moves a backup). It lets every
        // other peer drop this incarnation now, so the successor's first
        // request is answered at once.
        self.close_p2p_for_successor();
        // From here the replica takes no new log; the successor serves. Fresh
        // dispatch is already stopped (the views were detached before the
        // commit), so only waits in flight are ended.
        self.reads_abort.store(true, Ordering::SeqCst);
        synced?;
        Ok(held)
    }

    /// [`Self::stop_for_local_handoff`]'s backup hold: the backups that
    /// confirmed (none when this node holds no lease, has no backup, or
    /// the authority task is gone).
    fn hold_backups_for_handoff(&self) -> Vec<u64> {
        let (reply, answer) = tokio::sync::oneshot::channel();
        let for_ms = LOCAL_HANDOFF_BACKUP_HOLD.as_millis() as u64;
        if self
            .sync_tx
            .send(crate::sync::SyncRequest::HoldBackups { for_ms, reply })
            .is_err()
        {
            return Vec::new();
        }
        self.rt
            .block_on(async { tokio::time::timeout(Duration::from_secs(2), answer).await })
            .ok()
            .and_then(|answer| answer.ok())
            .unwrap_or_default()
    }

    fn shutdown_inner(&self, withdraw_holds: bool) -> Result<()> {
        if self.shutdown_started.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        // Staged writes do not outlive the process: before the drain, which
        // ships what this still publishes.
        let mut lost = self.publish_left(None, shutdown_stall_limit(), true);
        lost.extend(self.unpublished.lock().unwrap().values().flatten().cloned());
        // The store says what is left, whatever the drain answered.
        let drained = self.drain_for_shutdown(withdraw_holds);
        let left = self.left_unshipped(withdraw_holds);
        let changes = left.as_ref().map_or(0, |left| left.changes);
        let result = match (drained, left) {
            (Ok(()), None) => Ok(()),
            (Err(error), None) if self.release_left() => {
                tracing::info!(
                    error = %format!("{error:#}"),
                    "the end of this node's delegation is not in the log yet; the next \
                     mount sends it"
                );
                Ok(())
            }
            (Err(error), None) => {
                tracing::warn!(
                    error = %format!("{error:#}"),
                    "final flush failed, but nothing is left unshipped; exiting cleanly"
                );
                *self
                    .shutdown_warning
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some(format!("{error:#}"));
                Ok(())
            }
            (
                drained,
                Some(Left {
                    what: left, then, ..
                }),
            ) => {
                let why = match drained {
                    Err(error) => format!("final flush failed: {error:#}"),
                    Ok(()) => "the final flush did not ship everything".to_string(),
                };
                let holder = self.lease.status().holder;
                let next = if matches!(self.meta.kv_get("left"), Ok(Some(v)) if v == "1") {
                    "the node has left the cluster and cannot ship them".to_string()
                } else {
                    let other = (holder != 0 && holder != self.node_id).then_some(holder);
                    let start = match other {
                        Some(holder)
                            if self.lease_mode() == replicix_objcas::LeaseMode::SingleWriter =>
                        {
                            format!(
                                "start the node again, and node {holder}, which alone can write \
                                 the log on this store: {then}"
                            )
                        }
                        _ => format!("start the node again: {then}"),
                    };
                    format!("{start}. {}", not_after_a_loss(other))
                };
                let message = format!(
                    "{why}; {left}. Keep the state directory {}; {next}",
                    self.state_dir.display()
                );
                tracing::error!("{message}");
                Err(anyhow::anyhow!(message))
            }
        };
        let result = if lost.is_empty() {
            result
        } else {
            let files = lost.join(", ");
            let lost = format!(
                "the writes of {} could not be published and are lost with this process",
                some_files(&lost)
            );
            tracing::error!(%files, "{lost}");
            Err(match result {
                Ok(()) => anyhow::anyhow!(lost),
                Err(error) => anyhow::anyhow!("{lost}. Also, {error:#}"),
            })
        };
        if let Err(error) = &result {
            *self.shutdown_error.lock().unwrap() = Some(format!("{error:#}"));
        }
        // Beside the flush of the replica below, to add little to the exit.
        let kept = self.meta.kept_aside_count().unwrap_or_else(|error| {
            tracing::warn!(%error, "whether changes are kept aside on this disk cannot be read");
            0
        });
        if kept > 0 {
            tracing::warn!(
                kept,
                "changes that are not in the shared log are kept on this disk only, and nobody \
                 sends them (see `constellation kept-aside`). Keep the state directory {}",
                self.state_dir.display()
            );
        }
        match self.meta.set_aside_count() {
            Ok(0) => {}
            Ok(set_aside) => tracing::warn!(
                set_aside,
                "operations that may not have run are set aside on this disk only, and nobody \
                 runs them again (`held.set_aside` in `constellation status`). Keep the \
                 state directory {}",
                self.state_dir.display()
            ),
            Err(error) => {
                tracing::warn!(%error, "whether operations are set aside on this disk cannot be read");
            }
        }
        let note =
            (withdraw_holds && changes + kept > 0).then(|| self.note_unsent((changes, kept)));
        // The final exit (not a handover: its successor opens this very
        // state dir, and the handover's window is not the place for a
        // flush): flush the replica's memtables so the next mount replays
        // no journal. Whatever the drain left stays in the replica either
        // way, and a failed flush only costs the next open its replay.
        if withdraw_holds {
            // Said at both ends: on a busy disk it takes seconds after "drain
            // complete", and a silent daemon there looks hung.
            tracing::info!("flushing the local metadata store before the exit");
            let started = std::time::Instant::now();
            // (The close syncs it.)
            let noted = self.meta.note_clean_stop();
            match noted.and_then(|()| self.meta.close()) {
                Ok(()) => tracing::info!(
                    seconds = started.elapsed().as_secs_f64(),
                    "flushed the local metadata store"
                ),
                Err(error) => tracing::warn!(
                    %error,
                    seconds = started.elapsed().as_secs_f64(),
                    "flushing the replica at shutdown failed; the next mount replays its journals"
                ),
            }
        }
        if let Some(note) = note.flatten() {
            let _ = self.rt.block_on(note);
        }
        result
    }

    /// Tells the other nodes that this one stops with changes only it has: those it
    /// sends once it runs again, and those kept aside.
    fn note_unsent(&self, changes: (u64, u64)) -> Option<tokio::task::JoinHandle<()>> {
        let claim = self.meta.kv_get(crate::leave::CLAIM);
        let claim = claim
            .inspect_err(|error| {
                tracing::warn!(%error, "the other nodes are not told of this node's unsent changes")
            })
            .ok()?;
        let store = self.store.inner().clone();
        let stop = (self.node_id, self.incarnation);
        let note = crate::unsent::note_at_stop(store, stop, claim, changes);
        Some(self.rt.spawn(note))
    }

    /// Why the node-wide shutdown left something unshipped, if it did.
    pub fn shutdown_error(&self) -> Option<String> {
        self.shutdown_error.lock().unwrap().clone()
    }

    /// Why the last step of a shutdown that left nothing unshipped failed
    /// (the lease release, for one), if it did: the shutdown succeeded, and
    /// `umount` says this.
    pub fn shutdown_warning(&self) -> Option<String> {
        self.shutdown_warning
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Bring the replica to the log's end.
    async fn tail_to_head(&self) {
        let (reply, receive) = tokio::sync::oneshot::channel();
        if self
            .sync_tx
            .send(crate::sync::SyncRequest::TailToHead { reply })
            .is_ok()
        {
            // (Failed or not, the store says what the log has.)
            let _ = receive.await;
        }
    }

    /// What an exiting node leaves for its next mount that is not in S3 (a sticky
    /// delegation too, which holds others up until then), or
    /// `None` when nothing is left. What cannot be read counts as left.
    /// `copies`: also what other nodes answered or have here, which may be the
    /// last copy (a successor image goes on holding it).
    fn left_unshipped(&self, copies: bool) -> Option<Left> {
        let (held, ends) = match self.held_at_exit() {
            Ok(held) => held,
            Err(e) => {
                return Some(Left {
                    what: format!(
                        "whether changes are only on this node's disk cannot be read ({e})"
                    ),
                    then: "it ships them then",
                    changes: 0,
                })
            }
        };
        let mut left = Vec::new();
        if !held.only_releases() {
            left.push(format!(
                "{} change(s) are only on this node's disk: journal backlog {} record(s), {} \
                 operation(s) to run again, {} pending chunk upload(s)",
                held.own_changes(),
                held.journal,
                held.replays,
                held.uploads
            ));
        }
        if copies && held.awaiting_log > 0 {
            let root = self.lease.status();
            let nodes = self
                .meta
                .answered_by((root.epoch, root.holder))
                .unwrap_or_default();
            let who = match nodes.iter().map(u64::to_string).collect::<Vec<_>>() {
                nodes if nodes.is_empty() => "another node".to_string(),
                nodes => format!("node {}", nodes.join(", ")),
            };
            left.push(format!(
                "{} change(s) that {who} answered are not in S3 yet; this disk has a copy",
                held.awaiting_log
            ));
        }
        if copies && held.held_changes() > 0 {
            left.push(format!(
                "{} transaction(s) held here for other nodes are not in S3 yet; this disk has \
                 a copy",
                held.held_changes()
            ));
        }
        // (With no log to end it in nobody waits for a placed one: it ends by
        // itself.)
        if copies && !self.no_log_at_exit.load(Ordering::SeqCst) {
            left.extend(self.delegations_kept());
        }
        let lost = self.meta.held_summary();
        if lost.transactions > 0 {
            left.push(format!(
                "{} transaction(s) held back behind unrecoverable chunks of inode(s) {:?} \
                 (`constellation status` lists them. If the node that wrote them is away, start it \
                 with its data folder. If it does not come back, or has not got them: {})",
                lost.transactions,
                lost.inodes.keys().collect::<Vec<_>>(),
                constellation_fs_core::KEEP_AND_REPORT
            ));
        }
        let data = !left.is_empty();
        let mut then = "it ships them then";
        if copies && !ends.is_empty() {
            let nodes: Vec<String> = ends.keys().map(u64::to_string).collect();
            let nodes = nodes.join(", ");
            if !data {
                then = "it keeps the copy until S3 has it";
            }
            left.push(format!(
                "the end of a sticky delegation of node {nodes} is not in S3 yet; this disk has \
                 a copy, and it is in S3 once node {nodes} is mounted again"
            ));
        }
        if copies {
            match self.sticky_kept() {
                Ok(dirs) if dirs.is_empty() => {}
                Ok(dirs) => {
                    if !data {
                        then = "the directories are free again then";
                    }
                    left.push(format!(
                        "{}other nodes cannot write in {} until this node is mounted again",
                        if data { "" } else { "the files are safe, but " },
                        dirs.join(", ")
                    ));
                }
                Err(e) => left.push(format!(
                    "whether other nodes can write in every directory cannot be read ({e})"
                )),
            }
        }
        (!left.is_empty()).then(|| Left {
            what: left.join("; "),
            then,
            changes: held.own_file_changes(),
        })
    }

    /// What the store holds, and the copies in it that end a sticky delegation of
    /// a node that is not connected, by that node. (One that is has the row
    /// itself, and says so if it exits before the log has it.)
    fn held_at_exit(
        &self,
    ) -> Result<
        (
            constellation_meta::Unshipped,
            std::collections::BTreeMap<u64, u64>,
        ),
        constellation_meta::MetaError,
    > {
        let (held, mut ends) = self.meta.unshipped_and_ends()?;
        if !ends.is_empty() {
            let then = self.connected_at_exit.lock().unwrap().clone();
            let connected = then.unwrap_or_else(|| self.connected_nodes());
            ends.retain(|node, _| !connected.contains(node));
        }
        Ok((held, ends))
    }

    fn connected_nodes(&self) -> std::collections::BTreeSet<u64> {
        let peers = self.peers.snapshot();
        (peers.iter().filter(|p| p.connected))
            .map(|p| p.node_id)
            .collect()
    }

    /// Whether the unmount still waits for the log. What cannot be read counts.
    fn awaits_log(&self, connected: std::collections::BTreeSet<u64>) -> bool {
        *self.connected_at_exit.lock().unwrap() = Some(connected);
        self.held_at_exit().map_or(true, |(held, ends)| {
            held.awaiting_log + held.held_changes() + held.replays > 0 || !ends.is_empty()
        })
    }

    /// Whether ends of this node's delegations are left, and nothing else of its
    /// own ([`constellation_meta::Unshipped::only_releases`]).
    fn release_left(&self) -> bool {
        (self.meta.unshipped()).is_ok_and(|held| held.releases > 0 && held.only_releases())
    }

    /// The sticky delegations that are this node's for all others: those it has,
    /// and those whose release is only here. Unlike a placed one they do not end
    /// while it is away.
    fn sticky_kept(&self) -> Result<Vec<String>, constellation_meta::MetaError> {
        let mut dirs = self.meta.sticky_releases_unlogged()?;
        dirs.extend(
            (self.meta.delegation_table_folded().streams())
                .filter(|s| s.node == self.node_id)
                .flat_map(|s| s.subtrees)
                .filter(|(_, kind)| *kind == constellation_meta::SubtreeKind::Sticky)
                .map(|(dir, _)| dir),
        );
        Ok(dirs.into_iter().map(|dir| self.dir_name(dir)).collect())
    }

    fn dir_name(&self, dir: constellation_fs_core::Ino) -> String {
        (self.meta.path_of(dir)).unwrap_or_else(|_| format!("inode {dir}"))
    }

    /// The placed delegations the unmount could not hand back, which stay this
    /// node's. (A designation is meant to; for sticky ones see
    /// [`Self::sticky_kept`]. A mark that a stream was released whole
    /// says that this node gave it up, not that a root heard of it.)
    fn delegations_kept(&self) -> Option<String> {
        let kept: Vec<String> = self
            .meta
            .delegation_table()
            .streams()
            .filter(|s| s.node == self.node_id)
            .flat_map(|s| s.subtrees)
            .filter(|(_, kind)| *kind == constellation_meta::SubtreeKind::Placed)
            .map(|(dir, _)| self.dir_name(dir))
            .collect();
        (!kept.is_empty()).then(|| {
            format!(
                "the delegation of {} could not be handed back; other nodes may have to wait \
                 there until this node is back",
                kept.join(", ")
            )
        })
    }

    fn drain_for_shutdown(&self, withdraw_holds: bool) -> Result<()> {
        // Clean unmount: ship the journal tail, publish a metadata commit,
        // then release the lease so a peer does not have to wait out the
        // TTL. Skip when we already flushed and retired via `leave` — the
        // registry record is a tombstone and a second ship is unnecessary.
        tracing::info!("draining uploads and shipping journal before exit");
        self.stop.store(true, Ordering::Relaxed);
        if matches!(self.meta.kv_get("left")?.as_deref(), Some("1")) {
            tracing::info!("node already left; skipping final drain");
            return Ok(());
        }
        let pending = crate::held::count_or_unread(self.meta.pending_upload_count());
        let backlog =
            crate::held::count_or_unread(constellation_meta::MetaStore::journal_len(&*self.meta));
        tracing::info!(
            pending_uploads = %pending,
            journal_backlog = %backlog,
            "clean unmount drain starting"
        );
        while crate::fault::drain_held() {
            std::thread::sleep(Duration::from_millis(100));
        }
        let flush = async {
            // Plan 05a step 2: an orderly unmount must not publish manifests
            // for chunks that never made it to S3. If a previous best-effort
            // eager upload (`try_upload_dirty`) failed and only logged, this
            // is the last chance to drain `pending_upload` before the
            // journal ships — an unmount that refuses to finish cleanly here
            // is strictly better than one that silently strands content.
            if let Err(e) = crate::upload::upload_dirty_chunks(
                &self.cache,
                &self.meta,
                &self.store,
                self.compression,
                &self.upload,
                None,
                None,
            )
            .await
            {
                return Err(e).context(
                    "uploading dirty chunks before unmount; the journal was left un-shipped \
                     (run `constellation status --state-dir ...` after remounting to drain it)",
                );
            }
            // Plan 46 M1.3 step 7: a clean unmount releases the subtrees
            // delegated to this node before anything else leaves: the
            // holder's own decision, bounded by `Deadlines::leave_wait` (a
            // holder that cannot reach the root never hangs the exit). Not
            // for a handover: its successor carries the grants on.
            if withdraw_holds {
                let cap = Duration::from_millis(self.sticky_release_wait_ms);
                match crate::sync::release_sticky(
                    &self.sync_tx,
                    cap,
                    constellation_authority::StickyReleaseWhy::Unmount,
                )
                .await
                {
                    Ok(done) => tracing::info!(%done, "unmount: sticky grants released"),
                    Err(error) => {
                        let why = error.to_string();
                        let alone = why.contains(constellation_authority::NO_OTHER_ROOT);
                        if alone || why.contains(constellation_authority::NO_LOG) {
                            self.no_log_at_exit.store(true, Ordering::SeqCst);
                        }
                        tracing::warn!(%error, "unmount: sticky grants not released");
                        if alone {
                            // The root may have shipped this node's rows as its
                            // last act, and nothing here has read them yet.
                            self.tail_to_head().await;
                        }
                    }
                }
            }
            // What another node answered, or has a copy of here (no more are
            // taken since the release above), and has not shipped: if it dies
            // for good, this disk has the last copy. And what waits to be run
            // again (a conflict copy of `drop-held` among it): the core does
            // that a moment later, and only while it runs. (A successor image
            // has the same disk and the same queue.)
            if withdraw_holds {
                let bound = LOG_WAIT.min(shutdown_stall_limit() / 2);
                let awaited = || self.awaits_log(self.connected_nodes());
                wait_for_log(bound, awaited, || self.tail_to_head()).await;
            }
            // Plan 30 M5: the final flush + publish + release is the core's
            // `Control::Shutdown` — a release like any other (nothing new
            // executes locally from here on), after which the core stops.
            let (reply, receive) = tokio::sync::oneshot::channel();
            if self
                .sync_tx
                .send(crate::sync::SyncRequest::Shutdown { reply })
                .is_err()
            {
                self.reads_abort.store(true, Ordering::SeqCst);
                return Err(anyhow::anyhow!("sync task is not running"));
            }
            let answered = receive.await;
            // The core is answered or gone: it applies nothing more.
            self.reads_abort.store(true, Ordering::SeqCst);
            answered
                .map_err(|_| anyhow::anyhow!("sync task stopped before the final flush"))?
                .map_err(anyhow::Error::msg)
        };
        // Bound the drain by progress, not by a wall clock: a large
        // write-back backlog may legitimately take a long time, but a
        // drain that stops shrinking the journal and the pending uploads
        // (S3 unreachable: every PUT spends its retry budget and fails,
        // round after round) must not keep the process alive forever.
        // The final publish that follows an emptied journal is progress
        // too, measured as tree nodes read, written or located: it moves
        // neither count, and on a cold node cache at high S3 latency it
        // can outlast the stall limit while working normally (the
        // latency250 benchmark's delete phase: a 113k-key publish, given
        // up after 120 s, exited without its metadata commit).
        let stall = shutdown_stall_limit();
        let meta = self.meta.clone();
        let nodes = self.tree_nodes.clone();
        let watchdog = async move {
            let progress = || {
                (
                    meta.pending_upload_count().unwrap_or(u64::MAX),
                    constellation_meta::MetaStore::journal_len(&*meta).unwrap_or(u64::MAX),
                    nodes.progress(),
                )
            };
            let mut best = progress();
            let mut since = Instant::now();
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let now = progress();
                if now.0 < best.0 || now.1 < best.1 || now.2 > best.2 {
                    best = (now.0.min(best.0), now.1.min(best.1), now.2.max(best.2));
                    since = Instant::now();
                } else if since.elapsed() >= stall {
                    return (now.0, now.1);
                }
            }
        };
        let flush = self.rt.block_on(async {
            tokio::select! {
                result = flush => result,
                (pending, backlog) = watchdog => Err(anyhow::anyhow!(
                    "the drain made no progress for {stall:?} (pending uploads {pending}, \
                     journal backlog {backlog}; is S3 reachable?); giving up \
                     (CONSTELLATION_SHUTDOWN_STALL_S)"
                )),
            }
        });
        // Done with the tree either way: a publish the watchdog gave up on
        // may still be building in a blocking thread, which nothing stops
        // when the runtime shuts down — closed, its next node read fails
        // instead of polling a timer of a runtime that is gone.
        self.tree_nodes.close();
        flush.context("final log flush")?;
        // The core is done: a persisted restart horizon of grants made (the
        // read-grant and lock-grant keys) that has passed is cleared, so the
        // next start -- on another boot, the horizons' stamps would be waited
        // out by their span -- waits for nothing it does not owe (plan 43
        // C7a). One that has not passed stays. The last promise's stamp is
        // kept (its token 0 is the published promise): a reboot waits its
        // span before a continuation-epoch join.
        if let Err(error) = self
            .meta
            .clear_passed_horizons(constellation_platform::clock::protocol().now())
        {
            tracing::warn!(%error, "clearing the passed restart horizons failed");
        }
        // No view is left to hold an orphan open: withdraw the claim now
        // rather than let its TTL run out (unless a handover carries the
        // views on).
        if withdraw_holds {
            self.rt.block_on(self.holds.withdraw());
        }
        // Hand the scheduler's lease back rather than let a successor wait
        // out its TTL (a no-op, and no request, on a node not leading).
        self.rt.block_on(self.snapsched.resign());
        tracing::info!("clean unmount drain complete");
        Ok(())
    }

    pub fn host(&self) -> &HostServices {
        &self.host
    }
    pub fn profile(&self) -> &crate::EngineProfile {
        &self.profile
    }
    /// The budget this engine runs within (an [`crate::EngineHost`]'s
    /// share; unlimited for a standalone engine).
    pub fn allotment(&self) -> &crate::ResourceBudget {
        &self.allotment
    }
    pub fn node_id(&self) -> u64 {
        self.node_id
    }
    pub fn fsmeta(&self) -> &FsMeta {
        &self.fsmeta
    }
    pub fn backend_url(&self) -> &str {
        &self.backend_url
    }
    pub fn state_dir(&self) -> &std::path::Path {
        &self.state_dir
    }
    pub fn meta(&self) -> &Arc<Meta> {
        &self.meta
    }
    /// The views' coalesced wake-ups of the driver.
    #[cfg(test)]
    pub(crate) fn coalesce(&self) -> &Arc<crate::sync::WakeCoalesce> {
        &self.coalesce
    }
    pub fn store(&self) -> &Arc<ChunkStore> {
        &self.store
    }
    pub fn cache(&self) -> &Arc<DiskCache> {
        &self.cache
    }
    pub fn compression(&self) -> CompressionSetting {
        self.compression
    }
    pub fn snapshots(&self) -> &Arc<snapshot::SnapshotManager> {
        &self.snapshots
    }
    /// Plan 32 Step 0.1: snapshot creates, deletes and holds, executed at
    /// the root-lease holder ([`crate::snapshot_batch`]). The scheduler
    /// calls [`crate::snapshot_batch::SnapshotBatcher::submit`] directly,
    /// with one rid per batch ([`crate::snapshot_batch::SnapshotBatcher::next_rid`])
    /// kept across that batch's retries.
    pub fn snapshot_batches(&self) -> &Arc<crate::snapshot_batch::SnapshotBatcher> {
        &self.snapshot_batches
    }
    pub fn staging_budget(&self) -> &Arc<staging::StagingBudget> {
        &self.staging_budget
    }
    pub fn lease_mode(&self) -> replicix_objcas::LeaseMode {
        self.lease_mode
    }
    pub fn lease(&self) -> &Arc<lease::LeaseView> {
        &self.lease
    }
    pub fn core_status(&self) -> &Arc<Mutex<crate::authority_driver::CoreStatus>> {
        &self.core_status
    }
    /// How long the shared runtime has run nothing, as the driver's lag
    /// probe measures it (zero while the probe ticks or none runs).
    pub fn runtime_stalled(&self) -> std::time::Duration {
        self.off_core.runtime_stalled()
    }
    pub fn write_mode(&self) -> &Arc<writeback::WriteModeState> {
        &self.write_mode
    }
    pub fn sync_tx(&self) -> &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest> {
        &self.sync_tx
    }
    pub fn peers(&self) -> &constellation_net::Peers {
        &self.peers
    }
    pub fn epochs(&self) -> &Arc<epoch::EpochManager> {
        &self.epochs
    }
    pub fn designations(&self) -> &Arc<designation::DesignationManager> {
        &self.designations
    }
    pub fn coop(&self) -> &Arc<coop::Coop> {
        &self.coop
    }
    pub fn upload(&self) -> &Arc<crate::upload::UploadRuntime> {
        &self.upload
    }
    pub fn forward(&self) -> &Arc<forward::ForwardState> {
        &self.forward
    }
    pub fn placement(&self) -> &Arc<placement::Placement> {
        &self.placement
    }
    pub fn departed(&self) -> &Arc<AtomicBool> {
        &self.departed
    }
    pub(crate) fn unsent_nodes(&self) -> &crate::unsent::UnsentNodes {
        &self.unsent_nodes
    }
    pub fn atime(&self) -> &Arc<crate::atime::AtimeAccumulator> {
        &self.atime
    }
    pub fn prune_stats(&self) -> &Arc<crate::prune::PruneStats> {
        &self.prune_stats
    }
    /// Plan 32's snapshot scheduler: `snapshot.sched.status` and
    /// `snapshot.sched.run`.
    pub fn snapsched(&self) -> &Arc<crate::snapsched::Scheduler> {
        &self.snapsched
    }
    pub fn snapsched_stats(&self) -> &Arc<crate::snapsched::SnapSchedStats> {
        &self.snapsched_stats
    }
    /// Plan 32 §6.3: the space-accounting index (`32-m5c`'s surfaces
    /// query it; the host reports its web UI through it).
    pub fn snapacct(&self) -> &Arc<crate::snapacct::SnapAcctService> {
        &self.snapacct
    }
    pub fn last_sync_ms(&self) -> &Arc<AtomicU64> {
        &self.last_sync_ms
    }
    /// Plan 39: the node's `fsync` policy and waits (`node.status.fsync`).
    pub fn fsync_waits(&self) -> &Arc<crate::fsync_wait::FsyncWaits> {
        &self.fsync_waits
    }

    pub fn read_only_member(&self) -> bool {
        self.read_only_member
    }
    pub fn pins(&self) -> &Arc<pin::PinManager> {
        &self.pins
    }
    pub fn reintegration(&self) -> &Arc<reintegrate::ReintegrationState> {
        &self.reintegration
    }
    pub fn runtime(&self) -> &tokio::runtime::Handle {
        &self.rt
    }
    pub fn started(&self) -> Instant {
        self.started
    }
    /// The counters of the directory listing path every view of this node
    /// shares (plan 40 §4.11: `node.status`'s `readdir`).
    pub fn listing_stats(&self) -> crate::view::ListingStats {
        self.listing.stats()
    }
    /// Plan 30 §M8: `--cto strict`.
    pub fn cto_strict(&self) -> bool {
        self.cto_strict
    }
    /// Plan 30 §M14: whether views forward file locks cluster-wide.
    pub fn locks_cluster(&self) -> bool {
        self.locks_cluster
    }
    /// The request watchdog every view's ops register with.
    pub fn op_watch(&self) -> &OpWatch {
        &self.op_watch
    }

    /// The engine's credential source (plan 31 §9.8).
    pub fn credentials(&self) -> &Arc<CredentialSource> {
        &self.credentials
    }

    /// Plan 31 C8: the host's lifecycle, as this engine applies it.
    pub fn lifecycle(&self) -> &Arc<crate::lifecycle::Lifecycle> {
        &self.lifecycle
    }
}

/// How long an unmount waits for the log to have what other nodes answered
/// this one for or have a copy of here, and for the operations to run again:
/// normally a second or so.
const LOG_WAIT: Duration = Duration::from_secs(10);

/// While something is `awaited`, `tail` the log and look again, for `bound` at
/// most. Without anything awaited no time passes and nothing is asked.
async fn wait_for_log<F: std::future::Future<Output = ()>>(
    bound: Duration,
    awaited: impl Fn() -> bool,
    tail: impl Fn() -> F,
) {
    let look = async {
        while awaited() {
            tail().await;
            if awaited() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    };
    if tokio::time::timeout(bound, look).await.is_err() {
        tracing::warn!("not everything this disk has a copy of is in the log after {bound:?}");
    }
}

/// How long an unmount's drain may go without shrinking the journal or
/// the pending uploads before the process gives up and exits (non-zero,
/// everything left on disk for the next mount). `umount` gives up on a daemon
/// that does not answer for as long.
pub fn shutdown_stall_limit() -> Duration {
    Duration::from_secs(
        std::env::var("CONSTELLATION_SHUTDOWN_STALL_S")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &u64| *v > 0)
            .unwrap_or(120),
    )
}

/// One read-time atime flush (plan 20, Step 4). Drains the in-memory
/// accumulator, applies every bump to the *local* replica first (the
/// "always at least try" half, so local `stat` reflects local reads
/// regardless of what happens next), then chooses a publication path:
///
/// - local holder → queue into `atime_journal` for the core's ride-along
///   and standalone atime ships;
/// - non-holder (or a RO member with `CONSTELLATION_ATIME_RO_FORWARD`)
///   → one best-effort batched forward to the cached holder
///   (`Policy::BestEffort`), discarded on any failure — never retried
///   into a lease acquisition;
/// - RO member without the opt-in, or no known holder → local only.
///
/// Atime never acquires a lease and never wakes the shipper.
async fn atime_flush_once(
    atime: &crate::atime::AtimeAccumulator,
    meta: &Arc<Meta>,
    lease: &lease::LeaseView,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    forward: &forward::ForwardState,
    node_id: u64,
    read_only_member: bool,
) {
    use constellation_meta::MetaStore;
    let stats = &atime.stats;
    let drained = atime.drain();
    if drained.is_empty() {
        return;
    }
    // 1. Local apply through the shared helper (guard + clamp + max).
    match meta.apply_atime(&drained) {
        Ok((applied, clamped)) => {
            stats.applied.fetch_add(applied, Ordering::Relaxed);
            stats.skew_clamped.fetch_add(clamped, Ordering::Relaxed);
        }
        Err(e) => tracing::debug!(error = %e, "atime local apply failed"),
    }
    let ro_forward = crate::atime::ro_forward_enabled();
    if lease.usable() {
        // Holder: publish into atime_journal for the core's drain.
        match meta.queue_atime(&drained) {
            Ok(()) => stats.local_only.fetch_add(1, Ordering::Relaxed),
            Err(e) => {
                tracing::debug!(error = %e, "atime queue failed");
                0
            }
        };
    } else if read_only_member && !ro_forward {
        // RO member without the opt-in: applied locally, not published.
        stats.local_only.fetch_add(1, Ordering::Relaxed);
    } else {
        // Non-holder (or RO with forward enabled): one best-effort
        // forward to the cached holder. No holder known → kept local
        // (the core answers in doubt at once).
        let op = constellation_meta::MutateOp::AtimeBatch { entries: drained };
        let (reply, rx) = tokio::sync::oneshot::channel();
        if sync_tx
            .send(crate::sync::SyncRequest::Submit {
                op,
                rid: forward.next_system_rid(node_id),
                policy: constellation_authority::Policy::BestEffort,
                in_doubt: false,
                tag: constellation_meta::locks::LockTag::NONE,
                reply,
            })
            .is_err()
        {
            stats.local_only.fetch_add(1, Ordering::Relaxed);
            return;
        }
        match rx.await {
            Ok(constellation_authority::ClientReply::Outcome(
                constellation_meta::MutateOutcome::Accepted { .. },
            )) => {
                stats.forward_ok.fetch_add(1, Ordering::Relaxed);
            }
            // Busy / NotHolder / Errno / timeout / no holder known:
            // discard, never retry into a lease acquisition.
            _ => {
                stats.forward_err.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

/// Plan 30 §M10: re-read `meta.json`'s `epoch_slack` every this many
/// registry-poll ticks (5 s each): one GET a minute per node.
const SLACK_REREAD_TICKS: u64 = 12;

/// Plan 30 §M10: `fs set epoch-slack` changed `meta.json`: tell the core
/// (which re-advertises it in its heartbeat) and the epoch coordinator.
async fn reread_slack(
    store: &Arc<dyn object_store::ObjectStore>,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
) {
    match ChunkStore::new(store.clone()).load_fs().await {
        Ok(meta) => {
            let _ = sync_tx.send(crate::sync::SyncRequest::Slack(meta.epoch_slack()));
        }
        Err(e) => tracing::debug!(error = %e, "re-reading meta.json for epoch_slack failed"),
    }
}

/// Keep the churn keyspaces' tombstones bounded (`Meta::vacuum_churn`):
/// checked every 10 s, on a thread of its own (a compaction blocks), for
/// as long as the replica is open.
fn spawn_vacuum(meta: &Arc<Meta>, background: &Arc<crate::lifecycle::BackgroundGate>) {
    let weak = Arc::downgrade(meta);
    let background = background.clone();
    let spawned = std::thread::Builder::new()
        .name("meta-vacuum".into())
        .spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(10));
            let Some(meta) = weak.upgrade() else {
                return;
            };
            if background.is_paused() {
                continue;
            }
            match meta.vacuum_churn() {
                Ok(done) if !done.is_empty() => {
                    tracing::debug!(keyspaces = ?done, "vacuumed churn keyspaces")
                }
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "vacuuming churn keyspaces failed"),
            }
        });
    if let Err(error) = spawned {
        tracing::warn!(%error, "could not start the metadata vacuum thread");
    }
}

/// Give the root directory to the mounting user on a freshly created
/// filesystem. Skipped entirely unless the root is still 0:0, so this
/// costs nothing (and needs no lease) on every subsequent mount; when it
/// does apply, it takes the lease like any other mutation (through the
/// authority core).
///
/// EC2 finding R2-4: one attempt is not enough. A `Policy::System` op
/// gives up the moment its acquisition does not open the view, and a
/// fresh acquisition routinely waits a moment behind its takeover gate —
/// under `--cto strict`, when two nodes mount together, the kernel-cache
/// drain the first sight of the other node arms (plan 30 §M8) keeps the
/// gate shut for a second. Both nodes then answered "deferred" (the
/// holder's own attempt refused by its gate, the other's forward refused
/// by the holder's), nobody retried, and the root stayed genesis' `root:
/// root 0755` — unwritable by the mounting user and, without
/// `allow_other`, by root too. So: retry until the root has an owner
/// (this node's attempt or anyone else's, seen by tailing), for a short
/// while before the mount appears and then in the background.
async fn adopt_root(
    host: &HostServices,
    meta: &std::sync::Arc<Meta>,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    forward: &std::sync::Arc<crate::forward::ForwardState>,
    node_id: u64,
) -> Result<()> {
    let (euid, _) = host.process.effective_ids();
    if euid == 0 {
        return Ok(());
    }
    /// How long the mount waits for the root to have an owner before it
    /// appears anyway (and keeps adopting in the background).
    const BEFORE_MOUNT: std::time::Duration = std::time::Duration::from_secs(10);
    const RETRY: std::time::Duration = std::time::Duration::from_millis(250);
    let started = std::time::Instant::now();
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        if adopt_root_once(host, meta, sync_tx, forward, node_id).await? {
            if attempts > 1 {
                tracing::info!(attempts, "root directory owner adopted");
            }
            return Ok(());
        }
        if started.elapsed() >= BEFORE_MOUNT {
            break;
        }
        tokio::time::sleep(RETRY).await;
    }
    tracing::warn!(
        attempts,
        "root directory still has no owner; mounting anyway and adopting it in the background"
    );
    let (host, meta, sync_tx, forward) =
        (host.clone(), meta.clone(), sync_tx.clone(), forward.clone());
    tokio::spawn(async move {
        let mut wait = std::time::Duration::from_secs(1);
        loop {
            tokio::time::sleep(wait).await;
            wait = (wait * 2).min(std::time::Duration::from_secs(60));
            match adopt_root_once(&host, &meta, &sync_tx, &forward, node_id).await {
                Ok(true) => {
                    tracing::info!("root directory owner adopted");
                    return;
                }
                Ok(false) => {}
                // The sync task is gone: the mount is shutting down.
                Err(_) => return,
            }
        }
    });
    Ok(())
}

/// One adoption attempt: `Ok(true)` once the root has an owner (it
/// already had one, or this attempt gave it one), `Ok(false)` when the
/// attempt was deferred (the lease is held elsewhere or not open yet).
async fn adopt_root_once(
    host: &HostServices,
    meta: &std::sync::Arc<Meta>,
    sync_tx: &tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    forward: &crate::forward::ForwardState,
    node_id: u64,
) -> Result<bool> {
    let (euid, egid) = host.process.effective_ids();
    // Another node may already have done it; make sure we have its log.
    // A tail that fails (S3 unreachable) is not fatal: the replica we
    // have decides, and a later attempt tails again.
    let (reply, rx) = tokio::sync::oneshot::channel();
    sync_tx
        .send(crate::sync::SyncRequest::TailToHead { reply })
        .map_err(|_| anyhow::anyhow!("sync task is not running"))?;
    match rx.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => tracing::debug!(%error, "root adoption: tail failed"),
        Err(_) => anyhow::bail!("sync task stopped"),
    }
    let root =
        constellation_meta::MetaStore::getattr(&**meta, constellation_fs_core::types::ROOT_INO)?;
    tracing::debug!(
        uid = root.as_ref().map(|a| a.uid),
        gid = root.as_ref().map(|a| a.gid),
        applied = meta.applied_seq().unwrap_or(0),
        "root adoption check"
    );
    if !matches!(root, Some(a) if a.uid == 0) {
        return Ok(true);
    }
    let op = constellation_meta::MutateOp::Setattr {
        ino: constellation_fs_core::types::ROOT_INO,
        mode: None,
        uid: Some(euid),
        gid: Some(egid),
        size: None,
        atime_ns: None,
        mtime_ns: None,
    };
    let (reply, rx) = tokio::sync::oneshot::channel();
    sync_tx
        .send(crate::sync::SyncRequest::Submit {
            op,
            rid: forward.next_system_rid(node_id),
            policy: constellation_authority::Policy::System,
            in_doubt: false,
            tag: constellation_meta::locks::LockTag::NONE,
            reply,
        })
        .map_err(|_| anyhow::anyhow!("sync task is not running"))?;
    match rx.await {
        Ok(constellation_authority::ClientReply::Outcome(
            constellation_meta::MutateOutcome::Accepted { .. },
        )) => Ok(true),
        Err(_) => anyhow::bail!("sync task stopped"),
        // Another node holds authority (it adopts the root itself, or a
        // later attempt here reaches it), or this node's own fresh
        // acquisition has not opened its view yet (a takeover gate).
        other => {
            tracing::info!(reply = ?other, "root adoption deferred; retrying");
            Ok(false)
        }
    }
}

/// How many `files` there are, and the first ones (the log names all).
pub(crate) fn some_files(files: &[String]) -> String {
    const NAMED: usize = 5;
    let mut said = format!("{} file(s): ", files.len());
    said.push_str(&files[..files.len().min(NAMED)].join(", "));
    if files.len() > NAMED {
        said.push_str(", ...");
    }
    said
}

/// The longest that closing a view goes on deleting its ephemeral clone. (One deletion
/// that finds no sequencer ends with the deadline of any mutation, and is the last.)
const EPHEMERAL_REMOVE_MAX: Duration = Duration::from_secs(30);

/// Remove the live subtree at `path` (an ephemeral clone), each entry as an application
/// on `view` would: this node need not hold the write lease. Stops at the first failure.
fn remove_live_subtree(meta: &Meta, view: &View, path: &str) -> Result<()> {
    use constellation_meta::MutateOp;
    let ino = meta
        .resolve_path(path)?
        .with_context(|| format!("clone path {path} disappeared"))?;
    let started = Instant::now();
    let run = |op: MutateOp| {
        if started.elapsed() > EPHEMERAL_REMOVE_MAX {
            bail!("still deleting {path} after {EPHEMERAL_REMOVE_MAX:?}");
        }
        view.change(crate::view::FileRef::exact(ino), op)
            .map_err(|code| anyhow::anyhow!("removing an entry of {path}: {code:?}"))
    };
    fn clear(meta: &Meta, ino: u64, run: &impl Fn(MutateOp) -> Result<()>) -> Result<()> {
        for entry in constellation_meta::MetaStore::readdir(meta, ino)? {
            let (parent, name) = (ino, entry.name);
            if entry.kind == constellation_fs_core::InodeKind::Dir {
                clear(meta, entry.ino, run)?;
                run(MutateOp::Rmdir { parent, name })?;
            } else {
                run(MutateOp::Unlink { parent, name })?;
            }
        }
        Ok(())
    }
    clear(meta, ino, &run)?;
    let parent = meta
        .parent_of(ino)?
        .context("ephemeral clone cannot be the filesystem root")?;
    let name = path
        .rsplit('/')
        .find(|part| !part.is_empty())
        .context("ephemeral clone has no basename")?;
    let name = name.to_string();
    run(MutateOp::Rmdir { parent, name })
}

/// The bytes free to this process on the disk of `path`, where the system says.
pub(crate) fn free_bytes(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let path = std::ffi::CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `path` is a NUL-terminated string and `stat` is writable for one
    // `statvfs`, which the call fills where it returns 0.
    if unsafe { libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the call above returned 0, so it wrote the whole struct.
    let stat = unsafe { stat.assume_init() };
    #[allow(clippy::useless_conversion)]
    let (blocks, size) = (u64::from(stat.f_bavail), u64::from(stat.f_frsize));
    Some(blocks.saturating_mul(size))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Who owns the state dir deletes it on the first of these words.
    #[test]
    fn a_departed_node_says_what_its_store_still_holds() {
        use constellation_control::proto::types::{LEFT_STORE_EMPTY, LEFT_STORE_HOLDS};
        use constellation_meta::MetaStore as _;
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path().join("meta.db")).unwrap();
        let said = departed(&meta, "gone".into()).to_string();
        assert!(said.contains(LEFT_STORE_EMPTY), "{said}");
        meta.mkdir(1, "acked", 0o755, 0, 0).unwrap();
        let said = departed(&meta, "gone".into()).to_string();
        assert!(said.contains(LEFT_STORE_HOLDS), "{said}");
        assert!(!said.contains(LEFT_STORE_EMPTY), "{said}");
        // A kept change alone is something the store holds.
        let dir = tempfile::tempdir().unwrap();
        let meta = Meta::open(dir.path().join("meta.db")).unwrap();
        meta.keep_a_change_for_tests().unwrap();
        let said = departed(&meta, "gone".into()).to_string();
        assert!(said.contains(LEFT_STORE_HOLDS), "{said}");
        assert!(said.contains("do not delete"), "{said}");
    }
    use crate::control::{ControlHost, HostView};
    use crate::{EngineHost, EngineProfile, FsId, P2pMode, ResourceBudget, ViewQos};
    use constellation_control::fd::OwnedFd;
    use constellation_control::proto::{types as api, ControlError};
    use constellation_fs_core::types::ROOT_INO;
    use constellation_vfs::{
        Blocking, Caller, LockOwner, Name, OpCtx, OpKind, OpenFlags, OpenOwner, Vfs, WriteData,
    };

    fn create_fs(rt: &tokio::runtime::Runtime, backend: &str) {
        let store = ChunkStore::new(
            rt.block_on(crate::backend::open_backend(backend))
                .expect("open backend"),
        );
        rt.block_on(store.create_fs(&FsMeta::new(1024 * 1024, "raw")))
            .expect("create_fs");
    }

    fn config(rt: &tokio::runtime::Runtime, backend: &str, state: PathBuf) -> EngineConfig {
        EngineConfig {
            state_dir: Some(state),
            cache_size: 64 * 1024 * 1024,
            runtime: Some(rt.handle().clone()),
            ..EngineConfig::new(backend)
        }
    }

    /// Whether no `lock` file under `dir` (the meta store's database lock)
    /// is held by a live handle of this process.
    fn store_locks_are_free(dir: &std::path::Path) -> bool {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return true;
        };
        entries.flatten().all(|entry| {
            let path = entry.path();
            if path.is_dir() {
                return store_locks_are_free(&path);
            }
            if path.file_name().is_none_or(|n| n != "lock") {
                return true;
            }
            match std::fs::File::open(&path) {
                Ok(file) => file.try_lock().is_ok(),
                Err(_) => true,
            }
        })
    }

    fn offline() -> EngineProfile {
        EngineProfile {
            p2p: P2pMode::Off,
            ..EngineProfile::desktop()
        }
    }

    /// ADR-116: a mount that is taken over may have old pages until its frontend
    /// can be told, and makes no grant ready before. A new one has none.
    #[test]
    fn a_resumed_mount_holds_locks_back_until_its_frontend_exists() {
        struct Told;
        impl FrontendEvents for Told {
            fn invalidate(&self, _batch: &[constellation_vfs::Invalidation]) {}
            fn launder(
                &self,
                _ino: constellation_vfs::Ino,
                _purpose: constellation_vfs::LaunderPurpose,
            ) -> constellation_vfs::Laundered {
                constellation_vfs::Laundered::Delivered
            }
        }
        use constellation_vfs::Laundered;
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        let caps = FrontendCaps::linux_fuse(false);
        let grant = constellation_meta::locks::GrantId { node: 1, seq: 1 };
        let drop_pages = || engine.inodes().drop_pages_for_lock(7, grant, 0, &|| true);
        let views = || engine.meta().locks().views_added();
        let _new = engine
            .open_view(ViewSpec::new("/"), caps.clone(), DeferredEvents::new())
            .unwrap();
        assert_eq!(drop_pages(), Laundered::Delivered);
        let before = views();
        let events = DeferredEvents::resumed();
        let _resumed = engine
            .open_view(ViewSpec::new("/"), caps, events.clone())
            .unwrap();
        assert!(views() > before, "no grant stays ready");
        assert_eq!(drop_pages(), Laundered::NotDelivered);
        // Nor does a release count its dirty pages as written.
        let release = || events.launder(7, constellation_vfs::LaunderPurpose::Release);
        assert_eq!(release(), Laundered::NotDelivered);
        events.set(Arc::new(Told));
        assert_eq!(drop_pages(), Laundered::Delivered);
        assert_eq!(release(), Laundered::Delivered);
    }

    /// The engine passes a replaced namespace on to a mounted frontend: a
    /// notification for the file that is open there, and all files suspect.
    #[test]
    fn a_rebuilt_replica_reaches_the_frontend_of_a_mount() {
        use constellation_vfs::Invalidation;
        #[derive(Default)]
        struct Told(std::sync::Mutex<Vec<Option<constellation_vfs::Ino>>>);
        impl FrontendEvents for Told {
            fn invalidate(&self, batch: &[Invalidation]) {
                let files = batch.iter().filter_map(|i| match i {
                    Invalidation::Data { ino, .. } => Some(Some(*ino)),
                    _ => None,
                });
                self.0.lock().unwrap().extend(files);
            }
            fn suspect_all(&self) {
                self.0.lock().unwrap().push(None);
            }
        }
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        let events = DeferredEvents::new();
        let told = Arc::new(Told::default());
        events.set(told.clone());
        let view = engine
            .open_view(
                ViewSpec::new("/"),
                FrontendCaps::linux_fuse(false),
                events.clone(),
            )
            .unwrap();
        let caller = Caller::root();
        let (open, _opened) = Blocking::run(|r| {
            view.create(
                &OpCtx::new(OpKind::Create, &caller),
                ROOT_INO,
                Name::new("open"),
                0o644,
                OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap();
        assert!(engine
            .kernel_inval
            .as_ref()
            .unwrap()
            .wait_idle(Duration::from_secs(10)));
        told.0.lock().unwrap().clear();
        let side = Meta::open_in_memory().unwrap();
        engine
            .meta()
            .replace_ns_from_rebuilt(&side, &std::collections::HashSet::from([open.attr.ino]))
            .unwrap();
        assert!(engine
            .kernel_inval
            .as_ref()
            .unwrap()
            .wait_idle(Duration::from_secs(10)));
        let told = told.0.lock().unwrap().clone();
        assert!(told.contains(&None), "all suspect: {told:?}");
        assert!(told.contains(&Some(open.attr.ino)), "{told:?}");
    }

    /// `Engine::start` on a local backend, two views (the root and a
    /// confined subtree) through `open_view`, ops through `Vfs`, then the
    /// views closed and the engine shut down cleanly.
    #[test]
    fn an_engine_starts_opens_views_and_shuts_down() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        assert!(!engine.peers().is_enabled(), "the profile turned P2P off");
        assert_eq!(engine.allotment(), &ResourceBudget::unlimited());
        let caps = FrontendCaps::linux_fuse(engine.locks_cluster());
        let whole = engine
            .open_view(ViewSpec::new("/"), caps.clone(), DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = |kind| OpCtx::new(kind, &caller);
        let sub = Blocking::run(|r| {
            whole.mkdir(&cx(OpKind::Mkdir), ROOT_INO, Name::new("sub"), 0o755, r)
        })
        .unwrap();
        let (file, _opened) = Blocking::run(|r| {
            whole.create(
                &cx(OpKind::Create),
                sub.attr.ino,
                Name::new("f"),
                0o644,
                OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap();
        let mut spec = ViewSpec::new("/sub");
        spec.confine_links = true;
        spec.labels.insert("pv".into(), "pv-1".into());
        spec.qos = ViewQos {
            max_inflight_ops: Some(8),
            max_staging_bytes: None,
        };
        let confined = engine.open_view(spec, caps, DeferredEvents::new()).unwrap();
        assert_ne!(whole.id(), confined.id());
        assert_eq!(
            confined.labels().get("pv").map(String::as_str),
            Some("pv-1")
        );
        let seen =
            Blocking::run(|r| confined.lookup(&cx(OpKind::Lookup), ROOT_INO, Name::new("f"), r))
                .unwrap();
        assert_eq!(seen.attr.ino, file.attr.ino);
        // The root's parent is not reachable through the subtree view.
        let up =
            Blocking::run(|r| confined.lookup(&cx(OpKind::Lookup), ROOT_INO, Name::new(".."), r))
                .unwrap();
        assert_eq!(up.attr.ino, ROOT_INO);
        let listed: Vec<_> = engine.views().into_iter().map(|v| v.root).collect();
        assert_eq!(listed, ["/", "/sub"]);
        assert!(engine
            .open_view(
                ViewSpec::new("/missing"),
                FrontendCaps::linux_fuse(false),
                DeferredEvents::new()
            )
            .is_err());
        assert!(!engine.close_view(&confined), "the root view is still open");
        assert!(engine.close_view(&whole), "the last view closed");
        engine.shutdown().expect("a clean shutdown");
        assert!(engine.is_shutting_down());
        assert!(
            engine.meta.is_closed(),
            "the clean shutdown flushes the replica (`Meta::close`)"
        );
        assert!(
            engine
                .open_view(
                    ViewSpec::new("/"),
                    FrontendCaps::linux_fuse(false),
                    DeferredEvents::new()
                )
                .is_err(),
            "no views once shutting down"
        );
        assert_eq!(engine.shutdown_error(), None);
    }

    /// A node that cannot get the lease (the lease is a peer's, and a local
    /// backend has no conditional overwrite) with a change of its own: its
    /// unmount ends, and says what is left and what to do. So does an upgrade
    /// in place, whose next image finds the change on the same disk.
    #[test]
    fn a_shutdown_that_leaves_changes_here_says_so() {
        use constellation_meta::MetaStore as _;
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let rt = runtime();
        create_fs(&rt, &backend);
        let start = |rt: &tokio::runtime::Runtime, state: &str| {
            Engine::start(
                config(rt, &backend, root.path().join(state)),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start")
        };
        let holder = start(&rt, "holder");
        let caps = FrontendCaps::linux_fuse(holder.locks_cluster());
        let view = holder
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = OpCtx::new(OpKind::Mkdir, &caller);
        Blocking::run(|r| view.mkdir(&cx, ROOT_INO, Name::new("d"), 0o755, r)).unwrap();

        let old_rt = runtime();
        let old = start(&old_rt, "node");
        let before = old.meta().before_the_core_for_tests();
        old.meta().mkdir(ROOT_INO, "mine", 0o755, 0, 0).unwrap();
        drop(before);
        let left = old.meta().unshipped().unwrap();
        assert!(left.journal > 0);
        old.shutdown_for_handover()
            .expect_err("the drain cannot ship without the lease");
        drop(old);
        // The old image's exit: its tasks let go of the store.
        old_rt.shutdown_timeout(Duration::from_secs(10));

        let node = start(&rt, "node");
        assert_eq!(
            node.meta().unshipped().unwrap(),
            left,
            "the next image has it"
        );
        let said = node.shutdown().expect_err("not clean").to_string();
        for part in [
            format!("{} change(s) are only on this node's disk", left.journal),
            format!("Keep the state directory {}", node.state_dir().display()),
            "start the node again".to_string(),
            // (The lease holder is named only once this node has read the lease, which it
            // may not have at so early a stop: `not_after_a_loss` has both forms.)
            "If another node was the main node".to_string(),
            "its machine lost power or crashed while this node ran, and it has been the main \
             node again since: don't start this node again; keep the directory and see the \
             docs, section \"After a power cut: which node to start first\". In every other \
             case start this node again."
                .to_string(),
        ] {
            assert!(said.contains(&part), "{said}");
        }
        assert_eq!(node.shutdown_error(), Some(said));
        assert_eq!(node.meta().unshipped().unwrap(), left);
        // The other nodes are told, by its record.
        let scan = constellation_store_s3::registry_scan(holder.store().inner().as_ref());
        let told = rt
            .block_on(scan)
            .unwrap()
            .unsent_of_others(holder.node_id());
        let changes = format!("with {} change(s) that only its disk had", left.journal);
        assert!(told.len() == 1 && told[0].contains(&changes), "{told:?}");
        holder.shutdown().expect("a clean shutdown");
    }

    #[test]
    fn the_unmount_text_names_the_lease_holder_it_knows() {
        let tail = "its machine lost power or crashed while this node ran, and it has been the \
                    main node again since: don't start this node again; keep the directory and \
                    see the docs, section \"After a power cut: which node to start first\". In \
                    every other case start this node again.";
        assert_eq!(
            not_after_a_loss(None),
            format!("If another node was the main node, {tail}")
        );
        assert_eq!(
            not_after_a_loss(Some(7)),
            format!(
                "If another node was the main node (as far as this node knows, node 7 holds the \
                 lease now), {tail}"
            )
        );
    }

    /// A node that stops with nothing to send but a change kept aside: its unmount
    /// is clean, and the other nodes are told.
    #[test]
    fn a_clean_shutdown_tells_of_the_kept_changes() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let start = |state: &str| {
            let config = config(&rt, &backend, root.path().join(state));
            Engine::start(config, HostServices::native(), offline()).expect("Engine::start")
        };
        for (state, kept) in [("nothing", 0), ("one", 1)] {
            let node = start(state);
            if kept > 0 {
                let rid = constellation_meta::Rid {
                    node: 99,
                    incarnation: 1,
                    seq: 1,
                };
                let made = constellation_meta::LogRecord::Create {
                    parent: ROOT_INO,
                    name: "gone".into(),
                    ino: 9_999,
                    mode: 0o644,
                    uid: 0,
                    gid: 0,
                    time_ns: 1,
                };
                let row = constellation_meta::BackupTx {
                    first: 1,
                    last: 2,
                    records: vec![made, constellation_meta::LogRecord::Completed { rid }],
                    origin: (0, 0),
                };
                node.meta().keep_aside_for_tests(1, row).unwrap();
            }
            node.shutdown().expect("a clean shutdown");
            let store = node.store().inner().clone();
            let scan = constellation_store_s3::registry_scan(store.as_ref());
            let told = rt.block_on(scan).unwrap().unsent_of_others(0).concat();
            assert_eq!(told.contains("with 1 kept change(s)"), kept > 0, "{told:?}");
            assert_eq!(told.is_empty(), kept == 0, "{told:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_for_the_log_ends_with_it_or_at_its_bound() {
        use std::cell::Cell;
        let waited = |ships_after: usize| async move {
            let tails = Cell::new(0);
            let began = tokio::time::Instant::now();
            wait_for_log(
                LOG_WAIT,
                || tails.get() < ships_after,
                || async { tails.set(tails.get() + 1) },
            )
            .await;
            (tails.get(), began.elapsed())
        };
        assert_eq!(waited(0).await, (0, Duration::ZERO), "nothing awaited");
        assert_eq!(waited(1).await, (1, Duration::ZERO), "in the log already");
        let (tails, took) = waited(4).await;
        assert_eq!(tails, 4);
        assert!(took < Duration::from_secs(1), "{took:?}");
        let (_, took) = waited(usize::MAX).await;
        assert_eq!(took, LOG_WAIT);
        // A log that cannot be read does not hold the unmount up either.
        let began = tokio::time::Instant::now();
        wait_for_log(LOG_WAIT, || true, std::future::pending).await;
        assert_eq!(began.elapsed(), LOG_WAIT);
    }

    /// An operation another node answered that the log never gets: the unmount
    /// waits its bound, then names it. Without one it does not wait.
    #[test]
    fn a_shutdown_waits_for_what_another_node_answered() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let start = |state: &str| {
            Engine::start(
                config(&rt, &backend, root.path().join(state)),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start")
        };
        let began = Instant::now();
        start("idle").shutdown().expect("clean");
        assert!(began.elapsed() < LOG_WAIT, "{:?}", began.elapsed());

        let node = start("node");
        let rid = constellation_meta::Rid {
            node: node.node_id(),
            incarnation: 1,
            seq: 1,
        };
        let ino = (7 << 40) | 1;
        let op = constellation_meta::MutateOp::Create {
            parent: ROOT_INO,
            name: "f".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        let records = [
            constellation_meta::LogRecord::Create {
                parent: ROOT_INO,
                name: "f".into(),
                ino,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            constellation_meta::LogRecord::Completed { rid },
        ];
        assert!(node
            .meta()
            .install_shadow(rid, 1 << 20, &op, &records)
            .unwrap()
            .installed());
        let began = Instant::now();
        let said = node.shutdown().expect_err("not in the log").to_string();
        assert!(began.elapsed() >= LOG_WAIT, "{:?}", began.elapsed());
        assert!(
            said.contains("1 change(s) that another node answered are not in S3 yet")
                && said.contains("Keep the state directory")
                && !said.contains("only on this node's disk"),
            "{said}"
        );
        assert_eq!(node.shutdown_error(), Some(said));
        assert_eq!(node.meta().unshipped().unwrap().awaiting_log, 1);
    }

    /// An operation that waits to be run again is run and shipped by the
    /// unmount: its next turn comes a moment later, and a node that is gone
    /// has none.
    #[test]
    fn a_shutdown_runs_what_waits_to_be_run_again() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let node = Engine::start(
            config(&rt, &backend, root.path().join("node")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        let rid = constellation_meta::Rid {
            node: node.node_id(),
            incarnation: 1,
            seq: 1,
        };
        let op = constellation_meta::MutateOp::Create {
            parent: ROOT_INO,
            name: "again".into(),
            ino: (7 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        node.meta()
            .queue_replay(rid, &op, &Default::default())
            .unwrap();
        node.shutdown().expect("nothing is left");
        assert!(node.meta().unshipped().unwrap().is_empty());
        let meta: &dyn constellation_meta::MetaStore = &**node.meta();
        assert!(meta.lookup(ROOT_INO, "again").unwrap().is_some());
    }

    /// The conflict copies in the root directory.
    fn conflict_copies(engine: &Engine) -> Vec<String> {
        let meta: &dyn constellation_meta::MetaStore = &**engine.meta();
        let Some(dir) = meta
            .lookup(ROOT_INO, constellation_meta::reintegrate::CONFLICT_DIR)
            .unwrap()
        else {
            return Vec::new();
        };
        let mut copies: Vec<String> = meta
            .readdir(dir.ino)
            .unwrap()
            .into_iter()
            .map(|e| e.name)
            .collect();
        copies.sort();
        copies
    }

    /// A successor image has the same disk, so the handover waits for nothing:
    /// what still has to be run or kept as a conflict copy is in its queue. It
    /// does each once, whether the entry came before the old image's drain or
    /// after its core had stopped.
    #[test]
    fn a_successor_image_makes_the_conflict_copies_left_to_it() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let rt = runtime();
        create_fs(&rt, &backend);
        let start = |rt: &tokio::runtime::Runtime, state: &str| {
            Engine::start(
                config(rt, &backend, root.path().join(state)),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start")
        };
        let old_rt = runtime();
        let old = start(&old_rt, "node");
        let refuse = |name: &str, seq: u64| {
            let rid = constellation_meta::Rid {
                node: old.node_id(),
                incarnation: 1,
                seq,
            };
            let op = constellation_meta::MutateOp::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino: (7 << 40) | seq,
                mode: 0o644,
                uid: 0,
                gid: 0,
            };
            let refusal = constellation_meta::Refusal {
                reason: "a test".into(),
                ts_unix: 7,
            };
            old.meta().queue_refused_replay(rid, &op, refusal).unwrap();
        };
        refuse("early", 1);
        let began = Instant::now();
        // (An error if the copy was not made yet: the CLI logs it and goes on.)
        let _ = old.shutdown_for_handover();
        assert!(began.elapsed() < LOG_WAIT, "{:?}", began.elapsed());
        refuse("late", 2);
        drop(old);
        old_rt.shutdown_timeout(Duration::from_secs(10));

        let node = start(&rt, "node");
        assert!(node.meta().unshipped().unwrap().replays > 0);
        node.shutdown().expect("nothing is left");
        assert_eq!(node.meta().unshipped().unwrap(), Default::default());
        let copies = conflict_copies(&node);
        assert_eq!(copies.len(), 2, "{copies:?}");
        assert!(copies[0].starts_with("early@") && copies[1].starts_with("late@"));
    }

    /// An entry that cannot run (it needs the lease, whose holder died): the
    /// unmount waits its bound, ends, and says what is left.
    #[test]
    fn a_shutdown_ends_with_an_operation_it_cannot_run() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let rt = runtime();
        create_fs(&rt, &backend);
        let start = |rt: &tokio::runtime::Runtime, state: &str| {
            Engine::start(
                config(rt, &backend, root.path().join(state)),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start")
        };
        let holder_rt = runtime();
        let holder = start(&holder_rt, "holder");
        let caps = FrontendCaps::linux_fuse(holder.locks_cluster());
        let view = holder
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = OpCtx::new(OpKind::Mkdir, &caller);
        Blocking::run(|r| view.mkdir(&cx, ROOT_INO, Name::new("d"), 0o755, r)).unwrap();
        // It dies: no shutdown, and its lease stays.
        drop((view, holder));
        holder_rt.shutdown_timeout(Duration::from_secs(10));

        let node = start(&rt, "node");
        let rid = constellation_meta::Rid {
            node: node.node_id(),
            incarnation: 1,
            seq: 1,
        };
        let op = constellation_meta::MutateOp::Create {
            parent: ROOT_INO,
            name: "again".into(),
            ino: (7 << 40) | 1,
            mode: 0o644,
            uid: 0,
            gid: 0,
        };
        node.meta()
            .queue_replay(rid, &op, &Default::default())
            .unwrap();
        let began = Instant::now();
        let said = node.shutdown().expect_err("it cannot run").to_string();
        let took = began.elapsed();
        assert!(took >= LOG_WAIT && took < 3 * LOG_WAIT, "{took:?}");
        assert!(
            said.contains("1 operation(s) to run again")
                && said.contains("Keep the state directory"),
            "{said}"
        );
        assert_eq!(node.meta().unshipped().unwrap().replays, 1);
    }

    /// What is held for other nodes counts, except for a successor image; so
    /// does what cannot be read.
    #[test]
    fn a_shutdown_counts_what_it_holds_for_other_nodes() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        constellation_meta::fail_store_reads_after_on_this_thread_for_tests(0, 1);
        let unread = engine
            .left_unshipped(true)
            .expect("an unreadable store counts as left")
            .what;
        assert!(unread.contains("cannot be read"), "{unread}");

        let row = constellation_meta::BackupTx {
            first: 1,
            last: 1,
            records: vec![constellation_meta::LogRecord::Completed {
                rid: constellation_meta::Rid {
                    node: 9,
                    incarnation: 1,
                    seq: 1,
                },
            }],
            origin: (0, 0),
        };
        engine.meta().member_copy_put(1 << 40, 9, &[row]).unwrap();
        // The end of a placed grant is not said: that grant ends by itself. The
        // end of a sticky one is, unless the node that had it was there when this
        // one last looked: it does not wait for that then.
        use constellation_meta::{LogRecord, SubtreeGrant, SubtreeKind};
        for (gen, kind) in [(7, SubtreeKind::Placed), (8, SubtreeKind::Sticky)] {
            let dir = gen;
            engine
                .meta()
                .apply_records(&[LogRecord::DelegateNode {
                    node: 9,
                    gen,
                    dirs: vec![SubtreeGrant { dir, kind }],
                }])
                .unwrap();
            let end = constellation_meta::DelegateTx {
                idx: 1,
                rid: None,
                records: vec![LogRecord::StreamReleased {
                    node: 9,
                    gen,
                    through: 1,
                }],
                deps: Default::default(),
            };
            engine.meta().deleg_backup_append(gen, 0, &[end]).unwrap();
            let said = engine.left_unshipped(true).unwrap().what;
            assert!(
                said.contains("1 transaction(s) held here for other nodes"),
                "{kind:?}: {said}"
            );
            assert_eq!(
                said.contains("the end of a sticky delegation of node 9 is not in S3"),
                kind == SubtreeKind::Sticky,
                "{kind:?}: {said}"
            );
        }
        let names_the_end = || {
            let said = engine.left_unshipped(true).unwrap().what;
            said.contains("the end of a sticky delegation of node 9")
        };
        // (It waits for the change in any case.)
        assert!(engine.awaits_log([9].into()));
        assert!(!names_the_end(), "it is away only since that look");
        assert!(engine.awaits_log([7].into()));
        assert!(names_the_end());
        let successor = engine
            .left_unshipped(false)
            .map_or(String::new(), |l| l.what);
        assert!(
            !successor.contains("held here"),
            "it keeps them: {successor}"
        );
        let said = engine.shutdown().expect_err("the last copy").to_string();
        assert!(
            said.contains("1 transaction(s) held here for other nodes are not in S3 yet")
                && said.contains("Keep the state directory"),
            "{said}"
        );
    }

    /// A delegation that could not be handed back is named; not to a successor
    /// image, which goes on with it, and not a designation, which is to stay.
    #[test]
    fn a_shutdown_names_the_delegations_it_keeps() {
        use constellation_meta::{LogRecord, MetaStore, SubtreeGrant, SubtreeKind};
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        let grants = [
            ("mine", SubtreeKind::Placed),
            ("offline", SubtreeKind::Designated),
        ];
        for (gen, (name, kind)) in (1u64..).zip(grants) {
            let dir = engine.meta().mkdir(ROOT_INO, name, 0o755, 0, 0).unwrap();
            let grant = LogRecord::DelegateNode {
                node: engine.node_id(),
                gen,
                dirs: vec![SubtreeGrant { dir: dir.ino, kind }],
            };
            engine.meta().apply_records(&[grant]).unwrap();
        }
        let kept = engine.delegations_kept().expect("nothing named");
        assert!(kept.contains("the delegation of /mine could"), "{kept}");
        // (Given back, but the log has no end of it.)
        engine.meta().mark_released_whole(1).unwrap();
        assert_eq!(engine.delegations_kept(), Some(kept.clone()));
        assert!(engine.left_unshipped(true).unwrap().what.contains(&kept));
        // (Nothing at all is left once the log has the rest.)
        let successor = engine.left_unshipped(false);
        assert!(successor.is_none_or(|left| !left.what.contains(&kept)));
        let _ = engine.shutdown();
    }

    /// Nobody can take a hand-back: a placed grant ends by itself, so nothing is
    /// said of it, listed or released. A sticky one holds the others up until this
    /// node is back: it is named either way.
    #[test]
    fn a_shutdown_without_a_log_names_the_sticky_delegations_only() {
        use constellation_meta::{LogRecord, MetaStore, SubtreeGrant, SubtreeKind};
        for (kind, named) in [(SubtreeKind::Placed, false), (SubtreeKind::Sticky, true)] {
            let root = tempfile::tempdir().unwrap();
            let backend = format!("file://{}/backend", root.path().display());
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            create_fs(&rt, &backend);
            let engine = Engine::start(
                config(&rt, &backend, root.path().join("state")),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start");
            engine.no_log_at_exit.store(true, Ordering::SeqCst);
            let (node, gen) = (engine.node_id(), 1);
            let dir = engine.meta().mkdir(ROOT_INO, "d", 0o755, 0, 0).unwrap().ino;
            let dirs = vec![SubtreeGrant { dir, kind }];
            engine
                .meta()
                .apply_records(&[LogRecord::DelegateNode { node, gen, dirs }])
                .unwrap();
            let said = |engine: &Engine| {
                let left = engine.left_unshipped(true);
                left.is_some_and(|l| l.what.contains("cannot write in /d until"))
            };
            assert_eq!(said(&engine), named, "{kind:?}, still listed");
            let row = LogRecord::SubtreeReleased {
                node,
                gen,
                dir,
                at: 0,
            };
            engine
                .meta()
                .delegate_release(&[row], gen, Default::default())
                .unwrap();
            assert!(engine.meta().delegation_table().get(dir).is_none());
            assert_eq!(said(&engine), named, "{kind:?}, released");
            assert!(!engine
                .left_unshipped(false)
                .is_some_and(|l| l.what.contains("cannot write")));
            let _ = engine.shutdown();
        }
    }

    /// Everything is uploaded and shipped, and the lease cannot be released: the
    /// shutdown succeeds, and says why its last step failed.
    #[test]
    fn a_shutdown_whose_lease_release_fails_says_so_and_succeeds() {
        use std::os::unix::fs::PermissionsExt;
        fn dirs_with_a_lease(dir: &std::path::Path, found: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    dirs_with_a_lease(&path, found);
                } else if path.to_string_lossy().contains("lease") {
                    found.push(dir.to_path_buf());
                }
            }
        }
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Arc::new(
            Engine::start(
                config(&rt, &backend, root.path().join("state")),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start"),
        );
        let caps = FrontendCaps::linux_fuse(engine.locks_cluster());
        let view = engine
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        Blocking::run(|r| {
            let (cx, name) = (OpCtx::new(OpKind::Mkdir, &caller), Name::new("d"));
            view.mkdir(&cx, ROOT_INO, name, 0o755, r)
        })
        .unwrap();
        let mut dirs = Vec::new();
        dirs_with_a_lease(&root.path().join("backend"), &mut dirs);
        assert!(!dirs.is_empty(), "setup: this node took the lease");
        let set = |mode| {
            for dir in &dirs {
                std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        };
        set(0o555);
        let shut = engine.shutdown();
        set(0o755);
        shut.expect("nothing is left unshipped");
        assert_eq!(engine.shutdown_error(), None);
        let why = engine.shutdown_warning().expect("the release failed");
        assert!(why.contains("the lease release failed"), "{why}");
    }

    /// An engine whose view `/` has a file `/f` that a failed last close left:
    /// a chunk it needs is gone for good.
    fn with_a_file_left(
        root: &std::path::Path,
    ) -> (tokio::runtime::Runtime, Arc<Engine>, Arc<View>) {
        let backend = format!("file://{}/backend", root.display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Arc::new(
            Engine::start(
                config(&rt, &backend, root.join("state")),
                HostServices::native(),
                offline(),
            )
            .expect("Engine::start"),
        );
        let caps = FrontendCaps::linux_fuse(engine.locks_cluster());
        let view = engine
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = |kind| OpCtx::new(kind, &caller);
        let flags = OpenFlags::WRITE;
        let (file, opened) = Blocking::run(|r| {
            let (cx, name) = (cx(OpKind::Create), Name::new("f"));
            view.create(&cx, ROOT_INO, name, 0o644, flags, OpenOwner::NONE, r)
        })
        .unwrap();
        let (ino, fh) = (file.attr.ino, opened.fh);
        let write = |data: &[u8]| {
            let (cx, data) = (cx(OpKind::Write), WriteData::Borrowed(data));
            Blocking::run(|r| view.write(&cx, ino, fh, 0, data, flags, r)).unwrap();
            Blocking::run(|r| view.flush(&cx, ino, fh, LockOwner(0), r))
        };
        // (Or a background upload that has listed the chunk already could send it
        // again after it is lost.)
        engine.upload.hold.set(true);
        write(&[1; 5000]).unwrap();
        let manifest = constellation_meta::MetaStore::manifest(&*engine.meta, ino)
            .unwrap()
            .unwrap();
        let manifest = constellation_fs_core::manifest::Manifest::decode(&manifest).unwrap();
        let constellation_fs_core::manifest::ChunkInfo::Inline(chunks) = &manifest.chunks else {
            panic!("a spilled manifest");
        };
        // Uploaded, then lost: from the cache and from the store.
        rt.block_on(crate::upload::upload_dirty_chunks(
            &engine.cache,
            &engine.meta,
            &engine.store,
            engine.compression,
            &engine.upload,
            None,
            None,
        ))
        .unwrap();
        let hash = chunks[&0];
        engine.cache.remove(&hash).unwrap();
        lose_object(&root.join("backend"), &hash.to_hex().to_string());
        engine.upload.hold.set(false);

        write(b"new").expect_err("published without its base");
        Blocking::run(|r| view.release(&cx(OpKind::Release), ino, fh, flags, None, r))
            .expect_err("the last close");
        (rt, engine, view)
    }

    fn control(engine: &Arc<Engine>, view: &View) -> Arc<crate::control::EngineControl> {
        crate::control::EngineControl::new(
            engine.clone(),
            Arc::new(crate::control::snapsched_tests::NoViews),
            crate::log_buffer::LogBuffer::default(),
            view.prefetch_stats(),
            "test",
        )
    }

    /// The shutdown is no clean one, and says what is lost.
    fn assert_the_shutdown_names_the_file(engine: &Engine) {
        let failed = engine.shutdown().expect_err("a clean unmount");
        let said = engine.shutdown_error().expect("no reason kept");
        assert_eq!(said, format!("{failed:#}"));
        assert!(said.contains("the writes of 1 file(s): /f ("), "{said}");
        assert!(said.contains("are lost with this process"), "{said}");
    }

    /// `status` names a file with writes that a close could not publish, and calls them
    /// pending, until they are out.
    #[test]
    fn status_names_the_files_whose_writes_could_not_be_published() {
        use constellation_meta::MetaStore;
        let root = tempfile::tempdir().unwrap();
        let before = constellation_fs_core::types::now_ns() / 1_000_000_000;
        let (_rt, engine, view) = with_a_file_left(root.path());
        let control = control(&engine, &view);
        let status = control.node_status();
        let line = "1 file(s) whose writes could not be published";
        assert!(status.pending.contains(line), "{}", status.pending);
        assert_eq!(status.unshipped.unwrap().unpublished, 1);
        let [file] = &status.unpublished[..] else {
            panic!("{:?}", status.unpublished);
        };
        assert_eq!((&*file.path, file.size), ("/f", 5000));
        assert!(!file.error.is_empty());
        assert!((before..before + 600).contains(&file.since_unix_s));

        // A new version of the whole file needs nothing that is lost.
        let caller = Caller::root();
        let (flags, ino) = (OpenFlags::WRITE, {
            let file = engine.meta().lookup(ROOT_INO, "f").unwrap();
            file.unwrap().ino
        });
        let cx = |kind| OpCtx::new(kind, &caller);
        let whole = WriteData::Borrowed(&[2; 5000]);
        let write = cx(OpKind::Write);
        Blocking::run(|r| view.write(&write, ino, constellation_vfs::Fh(0), 0, whole, flags, r))
            .unwrap();
        Blocking::run(|r| {
            view.flush(
                &cx(OpKind::Flush),
                ino,
                constellation_vfs::Fh(0),
                constellation_vfs::LockOwner(0),
                r,
            )
        })
        .unwrap();
        let status = control.node_status();
        assert!(!status.pending.contains("published"), "{}", status.pending);
        assert_eq!(status.unpublished, []);
        let _ = engine.shutdown();
    }

    /// A `leave` is refused with the file's name unless forced, and the shutdown
    /// of the node that has left names it.
    #[test]
    fn a_leave_and_an_unmount_name_the_files_whose_writes_are_lost() {
        let root = tempfile::tempdir().unwrap();
        let (_rt, engine, view) = with_a_file_left(root.path());
        for which in [None, Some(view.id())] {
            let left = engine.publish_left(which, shutdown_stall_limit(), false);
            assert!(
                matches!(&left[..], [f] if f.starts_with("/f (")),
                "{left:?}"
            );
        }
        let control = control(&engine, &view);
        let refused = control.leave(None, false).unwrap_err();
        assert!(refused.contains("1 file(s): /f ("), "{refused}");
        assert_eq!(
            engine.lost_with_views().get(&view.id()),
            None,
            "not lost yet"
        );
        control.leave(None, true).expect("a forced leave");
        assert!(engine.close_view(&view));
        let said = engine.lost_with_views().remove(&view.id());
        let said = said.expect("lost in silence");
        assert!(said.contains("1 file(s): /f ("), "{said}");
        assert_the_shutdown_names_the_file(&engine);
    }

    /// A host whose one view is mounted at `/mnt`.
    struct OneView(Arc<Engine>, Arc<View>, Mutex<Going>);

    /// Whether the view of [`OneView`] stays.
    #[derive(Clone, Copy, PartialEq)]
    enum Going {
        No,
        Closing,
        HandedOver,
    }

    impl ControlHost for OneView {
        fn views(&self) -> Vec<HostView> {
            vec![HostView {
                id: self.1.id(),
                subtree: "/".into(),
                mountpoint: "/mnt".into(),
                since: Instant::now(),
                labels: Default::default(),
                qos: Default::default(),
                confine_links: false,
                fuse: None,
                view: Some(self.1.clone()),
            }]
        }
        fn closing(&self) -> std::collections::BTreeSet<u64> {
            let closing = *self.2.lock().unwrap() == Going::Closing;
            closing.then(|| self.1.id()).into_iter().collect()
        }
        fn mount(
            &self,
            _: &api::ViewMountParams,
            _: Option<OwnedFd>,
        ) -> Result<api::ViewInfo, ControlError> {
            unreachable!()
        }
        fn unmount(&self, _: &api::ViewUnmountParams) -> Result<String, ControlError> {
            self.0.close_view(&self.1);
            Ok("unmounted".into())
        }
        fn detach_all(&self) {}
        fn handover_status(&self) -> api::HandoverStatus {
            api::HandoverStatus {
                upgrading: *self.2.lock().unwrap() == Going::HandedOver,
                ..Default::default()
            }
        }
        fn handoff(
            &self,
            _: &api::HandoffParams,
            _: Option<OwnedFd>,
            _: Option<&constellation_control::authz::ServiceMatch>,
        ) -> Result<api::HandoffReport, ControlError> {
            unreachable!()
        }
    }

    /// `view.unmount` is refused before anything is unmounted, with the file's
    /// name, unless it is forced. A check only looks.
    #[test]
    fn an_unmount_that_would_lose_writes_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let (_rt, engine, view) = with_a_file_left(root.path());
        let host = OneView(engine.clone(), view.clone(), Mutex::new(Going::No));
        let host = Arc::new(host);
        let control = crate::control::EngineControl::new(
            engine.clone(),
            host.clone(),
            crate::log_buffer::LogBuffer::default(),
            view.prefetch_stats(),
            "test",
        );
        let unmount = |check, force| {
            control.unmount_view(&api::ViewUnmountParams {
                mountpoint: "/mnt".into(),
                id: None,
                check,
                force,
            })
        };
        for (check, force) in [(false, false), (true, false), (true, true)] {
            let refused = unmount(check, force).unwrap_err();
            assert_eq!(refused.details, None, "taken for unmounted, but lost");
            let said = refused.to_string();
            assert!(
                said.contains("/mnt stays mounted") && said.contains("1 file(s): /f ("),
                "{said}"
            );
            assert_eq!(engine.views().len(), 1, "unmounted all the same");
        }
        // A check does not answer for a view that is not (or no longer) there.
        let not_there = |mountpoint: &str| {
            let checked = control.unmount_view(&api::ViewUnmountParams {
                mountpoint: mountpoint.into(),
                check: true,
                ..Default::default()
            });
            checked.unwrap_err().kind
        };
        use constellation_control::proto::ErrorKind;
        assert_eq!(not_there("/elsewhere"), ErrorKind::NotFound);
        for (going, answer) in [
            (Going::Closing, ErrorKind::NotFound),
            (Going::HandedOver, ErrorKind::Unavailable),
            (Going::No, ErrorKind::Conflict),
        ] {
            *host.2.lock().unwrap() = going;
            assert_eq!(not_there("/mnt"), answer);
        }
        let unmounted = unmount(false, true).expect("a forced unmount");
        assert!(engine.views().is_empty(), "still mounted");
        // Nothing is left: a check says so, and still only looks.
        let looked = unmount(true, false).expect("nothing to lose");
        assert_ne!(looked, unmounted, "a check unmounts");
    }

    /// What goes through every kept write of a view.
    #[derive(Clone, Copy, Debug)]
    enum Sweep {
        /// `umount --check`.
        Check,
        Unmount,
        /// The machine goes to sleep.
        Suspend,
    }

    /// The writes that a failed close left can be published again by now (`/f`), and a
    /// page of a mapping was written back with no call to wait for it (`/g`). Both
    /// files have a newer version: that one stays, and the kept writes go beside it.
    #[test]
    fn a_check_before_an_unmount_or_a_suspend_leaves_a_newer_version_alone() {
        use constellation_fs_core::manifest::{ChunkInfo, Manifest};
        use constellation_meta::{MetaStore, CONFLICT_DIR};
        let mut wrong = Vec::new();
        for sweep in [Sweep::Check, Sweep::Unmount, Sweep::Suspend] {
            let root = tempfile::tempdir().unwrap();
            let (_rt, engine, view) = with_a_file_left(root.path());
            let caps = FrontendCaps::linux_fuse(false);
            let other = engine
                .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
                .unwrap();
            let caller = Caller::root();
            let cx = |kind| OpCtx::new(kind, &caller);
            let (fh, flags) = (constellation_vfs::Fh(0), OpenFlags::WRITE);
            let save = |ino, data: &[u8]| {
                let (write, data) = (cx(OpKind::Write), WriteData::Borrowed(data));
                Blocking::run(|r| other.write(&write, ino, fh, 0, data, flags, r)).unwrap();
                Blocking::run(|r| other.flush(&cx(OpKind::Flush), ino, fh, LockOwner(0), r))
                    .unwrap();
            };
            let f = engine.meta().lookup(ROOT_INO, "f").unwrap().unwrap().ino;
            let g = engine.meta.create(ROOT_INO, "g", 0o644, 0, 0).unwrap().ino;
            save(g, &[3; 5000]);

            let chunk = [1; 5000];
            let hash = engine.store.hash(&chunk);
            let old = Manifest::decode(&engine.meta.manifest(f).unwrap().unwrap()).unwrap();
            let ChunkInfo::Inline(chunks) = &old.chunks else {
                panic!("a spilled manifest");
            };
            assert_eq!(chunks[&0], hash, "setup: another chunk is missing");
            let dirty = constellation_fs_core::cache::ChunkState::Dirty;
            engine.cache.insert(&hash, &chunk, dirty).unwrap();
            assert_eq!(engine.failed_count(), 1, "setup: nothing is left");
            let page = cx(OpKind::Write).with_page_writeback(true);
            let data = WriteData::Borrowed(b"a page");
            Blocking::run(|r| view.write(&page, g, fh, 100, data, flags, r)).unwrap();
            assert_eq!(view.unpublished_files().len(), 2, "setup: not kept");

            save(f, &[2; 6000]);
            save(g, &[4; 6000]);
            let now = || [f, g].map(|ino| engine.meta.manifest(ino).unwrap());
            let newer = now();

            if let Sweep::Suspend = sweep {
                let deadline = Instant::now() + Duration::from_secs(15);
                let lifecycle = engine.lifecycle();
                lifecycle.apply(constellation_platform::LifecycleEvent::Suspending { deadline });
                let report = lifecycle.status().last_suspend.expect("a suspend report");
                // (A file that gave way does not keep the machine awake.)
                assert!(report.within_deadline && report.flushed, "{report:?}");
            } else {
                let host = OneView(engine.clone(), view.clone(), Mutex::new(Going::No));
                let control = crate::control::EngineControl::new(
                    engine.clone(),
                    Arc::new(host),
                    crate::log_buffer::LogBuffer::default(),
                    view.prefetch_stats(),
                    "test",
                );
                let _ = control.unmount_view(&api::ViewUnmountParams {
                    mountpoint: "/mnt".into(),
                    check: matches!(sweep, Sweep::Check),
                    ..Default::default()
                });
            }
            let now = now();
            // A copy is queued, or made by now.
            let queued = engine.meta.pending_replays().unwrap();
            let dir = engine.meta.lookup(ROOT_INO, CONFLICT_DIR).unwrap();
            let made = dir.map_or(Vec::new(), |dir| engine.meta.readdir(dir.ino).unwrap());
            for (i, name) in ["f", "g"].into_iter().enumerate() {
                if now[i] != newer[i] {
                    wrong.push(format!("{sweep:?}: the kept writes are over /{name}"));
                }
                let is_queued = queued.iter().any(|q| {
                    matches!(&q.op, constellation_meta::MutateOp::Publish { name: n, .. } if n == name)
                });
                if !is_queued && !made.iter().any(|entry| entry.name.starts_with(name)) {
                    wrong.push(format!("{sweep:?}: no conflict copy of /{name}"));
                }
            }
            let _ = engine.shutdown();
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// Another node's save is applied here: what a failed close left of the file goes
    /// beside it, though nothing tries it again.
    #[test]
    fn a_kept_write_gives_way_when_another_nodes_save_is_applied() {
        use constellation_meta::{LogRecord, MetaStore};
        let root = tempfile::tempdir().unwrap();
        let (_rt, engine, _view) = with_a_file_left(root.path());
        assert_eq!(engine.failed_count(), 1, "setup: nothing is left");
        let f = engine.meta.lookup(ROOT_INO, "f").unwrap().unwrap();
        // (The copy needs the chunk that the close could not read.)
        let chunk = [1; 5000];
        let dirty = constellation_fs_core::cache::ChunkState::Dirty;
        (engine.cache)
            .insert(&engine.store.hash(&chunk), &chunk, dirty)
            .unwrap();
        let newer = constellation_fs_core::manifest::Manifest::empty(4096).encode();
        engine.meta.set_manifest(f.ino, &newer, 0).unwrap();
        let now = constellation_meta::hlc::now_ns();
        // (As the replica says it once it has applied the other node's record.)
        engine
            .meta
            .note_foreign_applied(&[LogRecord::WriteManifest {
                ino: f.ino,
                base_manifest: None,
                manifest: newer,
                size: 0,
                time_ns: now,
                mtime_ns: now,
            }]);
        let started = Instant::now();
        while engine.failed_count() > 0 {
            assert!(started.elapsed() < Duration::from_secs(20), "still kept");
            std::thread::sleep(Duration::from_millis(10));
        }
        let _ = engine.shutdown();
    }

    /// What a closed view has lost is past: no `leave` is refused for it.
    #[test]
    fn a_loss_of_a_closed_view_does_not_refuse_a_leave() {
        let root = tempfile::tempdir().unwrap();
        let (_rt, engine, view) = with_a_file_left(root.path());
        let caps = FrontendCaps::linux_fuse(false);
        let other = engine
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        assert!(!engine.close_view(&view));
        assert_eq!(engine.lost_with_views().get(&other.id()), None);
        let control = control(&engine, &other);
        control
            .leave(None, false)
            .expect("a leave with nothing left");
        assert!(engine.close_view(&other));
        assert_the_shutdown_names_the_file(&engine);
    }

    /// An ephemeral clone is removed with its view: nothing of it is lost.
    #[test]
    fn a_file_left_in_an_ephemeral_clone_refuses_nothing() {
        let root = tempfile::tempdir().unwrap();
        let (_rt, engine, view) = with_a_file_left(root.path());
        let clone = Some("/clone".to_string());
        let id = view.id();
        engine
            .views
            .lock()
            .unwrap()
            .get_mut(&id)
            .unwrap()
            .ephemeral_clone = clone;
        assert_eq!(
            engine.publish_left(None, shutdown_stall_limit(), false),
            Vec::<String>::new()
        );
        let control = control(&engine, &view);
        control
            .leave(None, false)
            .expect("a leave with nothing left");
        assert!(engine.close_view(&view));
        assert_eq!(engine.lost_with_views().get(&id), None);
        engine.shutdown().expect("a clean shutdown");
    }

    #[test]
    fn the_first_few_files_are_named_and_all_counted() {
        let files: Vec<String> = (0..7).map(|n| format!("/f{n}")).collect();
        assert_eq!(some_files(&files[..2]), "2 file(s): /f0, /f1");
        assert_eq!(
            some_files(&files),
            "7 file(s): /f0, /f1, /f2, /f3, /f4, ..."
        );
    }

    /// Remove every file under `dir` whose path names `hash`.
    fn lose_object(dir: &std::path::Path, hash: &str) {
        fn walk(dir: &std::path::Path, hash: &str, lost: &mut u32) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, hash, lost);
                } else if path.to_string_lossy().replace('/', "").contains(hash) {
                    std::fs::remove_file(&path).unwrap();
                    *lost += 1;
                }
            }
        }
        let mut lost = 0;
        walk(dir, hash, &mut lost);
        assert!(lost > 0, "setup: the chunk is not in the store");
    }

    /// Plan 40 §4.9: a view whose frontend is gone (the kernel aborted the
    /// connection, the mount ended) gets no `RELEASEDIR` for the
    /// directories it had open. `close_view` lets go of their listing pins
    /// in the node-wide `Listing` then, not whenever the last `Arc<View>`
    /// dies: other views' pages of those directories stop being pinned.
    #[test]
    fn close_view_lets_go_of_the_views_open_directory_streams() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let engine = Engine::start(
            config(&rt, &backend, root.path().join("state")),
            HostServices::native(),
            offline(),
        )
        .expect("Engine::start");
        let caps = FrontendCaps::linux_fuse(engine.locks_cluster());
        let view = engine
            .open_view(ViewSpec::new("/"), caps.clone(), DeferredEvents::new())
            .unwrap();
        let other = engine
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = |kind| OpCtx::new(kind, &caller);
        let d =
            Blocking::run(|r| view.mkdir(&cx(OpKind::Mkdir), ROOT_INO, Name::new("d"), 0o755, r))
                .unwrap()
                .attr
                .ino;
        for i in 0..20 {
            let name = format!("f{i:02}");
            Blocking::run(|r| {
                view.create(
                    &cx(OpKind::Create),
                    d,
                    Name::new(&name),
                    0o644,
                    OpenFlags::READ,
                    OpenOwner::NONE,
                    r,
                )
            })
            .unwrap();
        }
        let fh = Blocking::run(|r| view.opendir(&cx(OpKind::Opendir), d, r)).unwrap();
        let page = |v: &View, fh: constellation_vfs::Fh| {
            let (sink, wait) = constellation_vfs::CollectDir::pair(8);
            v.readdir(&cx(OpKind::Readdir), d, fh, 0, false, sink);
            wait.wait().unwrap()
        };
        assert!(page(&view, fh).len() > 2);
        // Another view's listing of the directory is pinned by the open
        // stream too.
        page(&other, constellation_vfs::Fh(0));
        let stats = engine.listing.stats();
        assert_eq!(stats.open_streams, 1, "{stats:?}");
        assert!(stats.pinned_bytes > 0, "{stats:?}");
        // The frontend is gone; `view` itself is still referenced.
        engine.close_view(&view);
        let stats = engine.listing.stats();
        assert_eq!(stats.open_streams, 0, "{stats:?}");
        assert_eq!(stats.pinned_dirs, 0, "{stats:?}");
        assert_eq!(stats.pinned_bytes + stats.exempt_bytes, 0, "{stats:?}");
        // A late `RELEASEDIR` on the id is nothing.
        Blocking::run(|r| view.releasedir(&cx(OpKind::Releasedir), d, fh, r)).unwrap();
        assert_eq!(engine.listing.stats().open_streams, 0);
        drop(view);
        assert!(engine.close_view(&other));
        engine.shutdown().expect("a clean shutdown");
    }

    /// Two P2P engines on one backend, `a` with a pooled connection to
    /// `b`; `b` hands its identity over with `how`. Returns how long
    /// `a`'s pooled connection to `b` stayed open from the start of `how`,
    /// and why it closed (`None`: it still was after 3 s).
    ///
    /// The connection is watched itself, not polled through the pool: the
    /// request that finds it closed re-dials `b` (which refuses inbound
    /// from now on) and holds the pool's gate for that dial until its own
    /// 500 ms timeout, so a poll of `connection_alive` waited that out
    /// and read ~500 ms on a loaded host when the close had arrived in
    /// a few. The close reason also tells the goodbye (`handed over`)
    /// from the connection idling out.
    fn closed_after_handover(how: fn(&Engine)) -> Option<(Duration, String)> {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let (rt_a, rt_b) = (runtime(), runtime());
        create_fs(&rt_a, &backend);
        let start = |rt: &tokio::runtime::Runtime, state: &str| {
            // Each node its own key (the host's secret store is the default
            // key's home, and one process's engines would share it).
            let host = HostServices {
                secrets: Arc::new(constellation_platform::FileSecretStore::new(
                    root.path().join(format!("{state}-secrets")),
                )),
                ..HostServices::native()
            };
            Engine::start(
                config(rt, &backend, root.path().join(state)),
                host,
                EngineProfile::desktop(),
            )
            .expect("Engine::start")
        };
        let a = start(&rt_a, "state-a");
        let b = start(&rt_b, "state-b");
        // The registry poll (5 s in the daemon), at once.
        for engine in [&b, &a] {
            engine.runtime().block_on(crate::p2p::refresh_peers(
                engine.peers(),
                engine.store().inner().clone(),
                None,
            ));
        }
        let b_id = b.node_id();
        let ping = constellation_net::Payload::Ping {
            node_id: a.node_id(),
        };
        // A connection that a's own pool dropped before the handover (a
        // probe that found it unresponsive on a starved host) is no
        // evidence about the handover: take the pooled one again, up to a
        // few times, until the one watched is open when `how` starts.
        let mut watch = None;
        for _ in 0..5 {
            // Not `ping_node`: its 500 ms `REQUEST_TIMEOUT` has to cover
            // the first QUIC handshake, which a loaded host can outrun;
            // this only sets the connection up.
            let pong = rt_a.block_on(a.peers().request_to_node_timeout(
                b_id,
                &ping,
                Duration::from_secs(20),
            ));
            assert!(
                matches!(pong, Ok(constellation_net::Payload::Pong { .. })),
                "a reaches b over P2P: {pong:?}"
            );
            let mut candidate = Box::pin(
                rt_a.block_on(a.peers().watch_pooled_connection(b_id))
                    .expect("a pooled its connection to b"),
            );
            let already_closed = rt_a
                .block_on(async { tokio::time::timeout(Duration::ZERO, candidate.as_mut()).await })
                .is_ok();
            if !already_closed {
                watch = Some(candidate);
                break;
            }
        }
        let watch = watch.expect("a kept a pooled connection to b open for the handover");

        let handed_over = Instant::now();
        // `elapsed()` runs when the connection closes, on a's runtime, so
        // the time is the close's, not when this thread next got a CPU.
        let closed = rt_a.spawn(async move { (handed_over.elapsed(), watch.await) });
        how(&b);
        let closed = rt_a
            .block_on(async { tokio::time::timeout(Duration::from_secs(3), closed).await })
            .ok()
            .map(|joined| joined.unwrap());
        a.shutdown().expect("a shuts down");
        closed
    }

    /// What the two handover tests below prove: a goodbye, not a timeout.
    /// `a`'s connection to `b` is closed by `b`'s close frame (reason
    /// `handed over`, which only [`Engine::close_p2p_for_successor`]
    /// sends), and well before the QUIC path idle timeout (5 s) that would
    /// close it without one. A quarter of the idle timeout is far above
    /// the milliseconds a close takes and far below the 5 s it does not,
    /// so a loaded host cannot trip it. The reason is the exact proof; the
    /// time only guards against a goodbye that arrives late.
    fn assert_closed_by_goodbye(closed: Option<(Duration, String)>, what: &str) {
        const PATH_IDLE: Duration = Duration::from_secs(5);
        let (took, reason) = closed.unwrap_or_else(|| {
            panic!("a's pooled connection to b was still open 3 s after the {what}")
        });
        assert!(
            reason.contains("handed over"),
            "a's pooled connection to b closed {took:?} after the {what}, but not by the \
             goodbye: {reason}"
        );
        assert!(
            took < PATH_IDLE / 4,
            "a's pooled connection to b closed {took:?} after the {what}"
        );
    }

    /// The upgrade's drain ends with a goodbye on P2P: the peer's pooled
    /// connection to the old image is closed by a close frame, now, not
    /// dropped by its 2 s restart probe once the successor dials in (a
    /// delegate's first renewal after the `exec` waited that out). Without
    /// the close it stays open for the QUIC idle timeout.
    #[test]
    fn a_handover_drain_closes_the_peers_connections_at_once() {
        let closed = closed_after_handover(|engine| {
            engine.shutdown_for_handover().expect("the drain");
        });
        assert_closed_by_goodbye(closed, "handover");
    }

    /// The same for the local handoff (37-k5a), whose process exits
    /// right after: the exit's silence would leave every peer probing.
    #[test]
    fn a_local_handoff_stop_closes_the_peers_connections_at_once() {
        let closed = closed_after_handover(|engine| {
            engine.stop_for_local_handoff().expect("the handoff stop");
        });
        assert_closed_by_goodbye(closed, "handoff");
    }

    /// A strict read (`--cto strict`) of a replica that never reaches what
    /// it is owed, blocked in its wait while `end` runs on the engine: how
    /// the read ended and how long it took. The wait span is far longer
    /// than the bound the callers assert, so only the node's abort flag
    /// ends it early.
    fn strict_wait_ended_by(
        end: fn(&Engine),
    ) -> (Result<bool, constellation_types::Code>, Duration) {
        use constellation_meta::{Position, ReadKey};
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let mut cfg = config(&rt, &backend, root.path().join("state"));
        cfg.cto_strict = true;
        let engine = Engine::start(cfg, HostServices::native(), offline()).expect("Engine::start");
        let caps = FrontendCaps::linux_fuse(engine.locks_cluster());
        let view = engine
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let caller = Caller::root();
        let cx = |kind| OpCtx::new(kind, &caller);
        let (file, _opened) = Blocking::run(|r| {
            view.create(
                &cx(OpKind::Create),
                ROOT_INO,
                Name::new("f"),
                0o644,
                OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap();
        let ino = file.attr.ino;
        let polled = std::time::Instant::now();
        while !engine.lease().reads_locally() {
            assert!(
                polled.elapsed() < Duration::from_secs(60),
                "this node never became the sequencer"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        // A position the replica never applies: every strict wait runs to
        // the span unless something ends it.
        engine.meta().session().raise_observed(Position {
            seq: 1 << 40,
            ..Position::ZERO
        });
        engine.meta().session().set_budget_ms(50);
        engine.meta().set_strict_wait_span(Duration::from_secs(120));
        let started = std::time::Instant::now();
        let got = std::thread::scope(|scope| {
            let read = scope.spawn(|| view.strict_read(ino, false, None, &[ReadKey::Ino(ino)]));
            std::thread::sleep(Duration::from_millis(500));
            assert!(!read.is_finished(), "the read did not wait");
            end(&engine);
            read.join().unwrap()
        });
        let took = started.elapsed();
        drop(view);
        drop(engine);
        rt.shutdown_timeout(Duration::from_secs(5));
        (got, took)
    }

    /// The handoff stop ends a strict wait in flight with `EIO` at once:
    /// the replica takes no new log from there (the abort flag, set after
    /// the peers' connections are closed).
    #[test]
    fn a_local_handoff_stop_ends_a_strict_wait() {
        let (got, took) = strict_wait_ended_by(|engine| {
            engine.stop_for_local_handoff().expect("the handoff stop");
        });
        assert_eq!(got, Err(constellation_types::Code::Io));
        assert!(took < Duration::from_secs(60), "ended after {took:?}");
    }

    /// The drain's answered `Control::Shutdown` ends a strict wait in
    /// flight with `EIO` at once: the core applies nothing more.
    #[test]
    fn a_shutdown_drain_ends_a_strict_wait() {
        let (got, took) = strict_wait_ended_by(|engine| {
            engine.shutdown().expect("the drain");
        });
        assert_eq!(got, Err(constellation_types::Code::Io));
        assert!(took < Duration::from_secs(60), "ended after {took:?}");
    }

    /// Plan 37 §8 (37-k5a): `stop_for_local_handoff` drains nothing, and a
    /// successor on the same state dir picks everything up. A write-back
    /// writer leaves chunks it cannot upload (the bucket's chunk prefix is
    /// read-only here) and an open file whose handle travels; the old
    /// engine stops with uploads pending and the journal unshipped, its
    /// runtime is torn down (the process exit), and a second engine on the
    /// same state dir resumes the view, keeps writing through the handed
    /// handle, and — the bucket writable again — ships it all. A third
    /// node, on a state dir of its own, then reads every byte from the
    /// bucket: nothing was lost, nothing written twice, and the lease
    /// stayed this node's at its epoch.
    #[test]
    fn a_local_handoff_stop_leaves_everything_to_the_successor() {
        use constellation_vfs::{Durability, LockOwner, WriteData};
        use std::os::unix::fs::PermissionsExt;
        let root_user = HostServices::native().process.effective_ids().0 == 0;
        let root = tempfile::tempdir().unwrap();
        let backend_dir = root.path().join("backend");
        let backend = format!("file://{}", backend_dir.display());
        let state = root.path().join("state");
        let caller = Caller::root();
        let cx = |kind| OpCtx::new(kind, &caller);
        let start = |rt: &tokio::runtime::Runtime, state: PathBuf| {
            let mut cfg = config(rt, &backend, state);
            cfg.initial_write_mode = writeback::WriteMode::Back;
            Engine::start(cfg, HostServices::native(), offline()).expect("Engine::start")
        };
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        };
        let block = |n: u64| vec![(n % 251) as u8; 256 * 1024];
        let write = |view: &View, ino, fh, n: u64| {
            Blocking::run(|r| {
                view.write(
                    &cx(OpKind::Write),
                    ino,
                    fh,
                    n * 256 * 1024,
                    WriteData::Borrowed(&block(n)),
                    OpenFlags::WRITE,
                    r,
                )
            })
            .unwrap()
        };

        let rt1 = runtime();
        create_fs(&rt1, &backend);
        let old = start(&rt1, state.clone());
        let caps = FrontendCaps::linux_fuse(false);
        let view = old
            .open_view(ViewSpec::new("/"), caps.clone(), DeferredEvents::new())
            .unwrap();
        let node_id = old.node_id();
        // The sync rounds are paused from here on, so the journal is
        // unshipped when the stop comes whatever the machine's load: a
        // round that raced the test's own steps used to ship the closed
        // file's records first (the stop then found nothing to leave).
        // A round counted at the pause started after it, so none is still
        // in flight with the journal in hand.
        old.upload().hold.pause_rounds(true);
        let _ = old.sync_tx.send(crate::sync::SyncRequest::Nudge);
        let paused_since = std::time::Instant::now();
        while old.upload().hold.rounds_skipped() == 0 {
            assert!(
                paused_since.elapsed() < Duration::from_secs(60),
                "no sync round met the pause"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        // The bucket refuses new chunks from here on (packs too).
        let refuse = |mode: u32| {
            for dir in ["chunks", "packs"] {
                let dir = backend_dir.join(dir);
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        };
        // A file kept open, its handle handed over: written and `fsync`ed
        // while the bucket still takes chunks (the detach's barrier
        // publishes a write session write-through, so one left open over
        // a refusing bucket would fail the detach — the prepare's
        // rollback, not this test).
        let (open, handle) = Blocking::run(|r| {
            view.create(
                &cx(OpKind::Create),
                ROOT_INO,
                Name::new("open"),
                0o644,
                OpenFlags::READ | OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap();
        for n in 0..6 {
            write(&view, open.attr.ino, handle.fh, n);
        }
        Blocking::run(|r| {
            view.fsync(
                &cx(OpKind::Fsync),
                open.attr.ino,
                handle.fh,
                Durability::Configured,
                r,
            )
        })
        .unwrap();
        refuse(0o555);
        // Then a closed file whose chunks only this node has (`back`).
        let (closed, opened) = Blocking::run(|r| {
            view.create(
                &cx(OpKind::Create),
                ROOT_INO,
                Name::new("closed"),
                0o644,
                OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
        .unwrap();
        for n in 0..8 {
            write(&view, closed.attr.ino, opened.fh, n);
        }
        Blocking::run(|r| {
            view.flush(
                &cx(OpKind::Flush),
                closed.attr.ino,
                opened.fh,
                LockOwner(0),
                r,
            )
        })
        .unwrap();
        Blocking::run(|r| {
            view.release(
                &cx(OpKind::Release),
                closed.attr.ino,
                opened.fh,
                OpenFlags::WRITE,
                None,
                r,
            )
        })
        .unwrap();
        // The detach's barrier and export (`SessionControl::detach`).
        Blocking::run(|r| view.sync_view(&cx(OpKind::SyncView), r)).unwrap();
        let handoff = old.export_view(&view).unwrap();
        old.close_view_for_handover(&view);
        let held = old.lease().status();
        assert!(held.held && held.holder == node_id, "{held:?}");
        let epoch = held.epoch;
        old.stop_for_local_handoff().expect("the local stop");
        // What the old process's exit releases: the store's lock, held by
        // `Meta` until the last of the engine's threads lets go of it.
        let old_store = Arc::downgrade(old.meta());
        let pending = old.meta().pending_upload_count().unwrap();
        let backlog = constellation_meta::MetaStore::journal_len(&**old.meta()).unwrap();
        if root_user {
            eprintln!("root ignores the read-only prefix: pending {pending}, backlog {backlog}");
        } else {
            eprintln!("left for the successor: {pending} upload(s), {backlog} record(s)");
            assert!(pending > 0, "the stop uploaded nothing");
            assert!(backlog > 0, "the stop shipped nothing");
        }
        // The exit: nothing of the old process runs past this point.
        drop(view);
        drop(old);
        rt1.shutdown_timeout(Duration::from_secs(5));
        // The engine's own threads (the authority driver's) let go of the
        // store once the runtime is gone, a moment after `shutdown_timeout`
        // returns; a process exit has no such gap, so wait for the release
        // that the exit makes certain, else the successor meets the lock.
        let released = std::time::Instant::now();
        while old_store.strong_count() > 0 {
            assert!(
                released.elapsed() < Duration::from_secs(60),
                "the old engine's threads still hold the store"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        // `strong_count() == 0` is when `Meta`'s destructor starts, not when
        // it ends: the database's drop waits for its worker threads before
        // it lets go of the lock file. Wait for the lock itself, as a
        // successor process meets it.
        let released = std::time::Instant::now();
        while !store_locks_are_free(&state) {
            assert!(
                released.elapsed() < Duration::from_secs(60),
                "the old store's lock file is still held"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        refuse(0o755);

        let rt2 = runtime();
        let new = start(&rt2, state.clone());
        // The same identity (the state dir's), re-adopting its lease.
        assert_eq!(new.node_id(), node_id);
        let view = new
            .open_view_resumed(
                handoff.spec,
                handoff.handles,
                caps.clone(),
                DeferredEvents::new(),
            )
            .unwrap();
        for n in 6..12 {
            write(&view, open.attr.ino, handle.fh, n);
        }
        Blocking::run(|r| {
            view.fsync(
                &cx(OpKind::Fsync),
                open.attr.ino,
                handle.fh,
                Durability::Configured,
                r,
            )
        })
        .expect("an fsync through the handed-over handle");
        let lease = new.lease().status();
        assert!(lease.held && !lease.lost, "{lease:?}");
        assert_eq!(lease.epoch, epoch, "the lease re-adopted at its epoch");
        Blocking::run(|r| {
            view.release(
                &cx(OpKind::Release),
                open.attr.ino,
                handle.fh,
                OpenFlags::READ | OpenFlags::WRITE,
                None,
                r,
            )
        })
        .unwrap();
        assert!(new.close_view(&view));
        new.shutdown().expect("the successor drains everything");
        assert_eq!(new.meta().pending_upload_count().unwrap(), 0);
        assert_eq!(
            constellation_meta::MetaStore::journal_len(&**new.meta()).unwrap(),
            0
        );
        drop(view);
        drop(new);
        rt2.shutdown_timeout(Duration::from_secs(5));

        // Another node, from the bucket alone.
        let rt3 = runtime();
        let other = start(&rt3, root.path().join("other"));
        let view = other
            .open_view(ViewSpec::new("/"), caps, DeferredEvents::new())
            .unwrap();
        let read = |name: &str, blocks: u64| {
            let entry =
                Blocking::run(|r| view.lookup(&cx(OpKind::Lookup), ROOT_INO, Name::new(name), r))
                    .unwrap();
            assert_eq!(entry.attr.size, blocks * 256 * 1024, "{name}");
            let opened = Blocking::run(|r| {
                view.open(
                    &cx(OpKind::Open),
                    entry.attr.ino,
                    OpenFlags::READ,
                    OpenOwner::NONE,
                    r,
                )
            })
            .unwrap();
            for n in 0..blocks {
                let data = Blocking::run(|r| {
                    view.read(
                        &cx(OpKind::Read),
                        entry.attr.ino,
                        opened.fh,
                        n * 256 * 1024,
                        256 * 1024,
                        r,
                    )
                })
                .unwrap();
                assert_eq!(
                    data.contiguous().unwrap().as_ref(),
                    &block(n)[..],
                    "{name} block {n}"
                );
            }
        };
        read("closed", 8);
        read("open", 12);
        assert!(other.close_view(&view));
        other.shutdown().unwrap();
    }

    /// An `EngineHost` starts its engines on its runtime within their
    /// share: the first one's cache is capped by the host's budget.
    #[test]
    fn an_engine_host_starts_engines_within_their_share() {
        let root = tempfile::tempdir().unwrap();
        let backend = format!("file://{}/backend", root.path().display());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        create_fs(&rt, &backend);
        let host = EngineHost::start(
            rt.handle().clone(),
            ResourceBudget {
                memory_bytes: 1 << 30,
                cache_bytes: 16 * 1024 * 1024,
                staging_bytes: 1024 * 1024,
            },
        );
        let mut cfg = config(&rt, &backend, root.path().join("state"));
        cfg.runtime = None;
        let id = FsId::new("myfs");
        let engine = host
            .add_engine(id.clone(), cfg, HostServices::native(), offline())
            .expect("add_engine");
        assert_eq!(
            engine.cache().usage().budget,
            16 * 1024 * 1024,
            "capped by the share"
        );
        assert_eq!(engine.staging_budget().budget(), 1024 * 1024);
        assert!(host.engine(&id).is_some());
        let again = config(&rt, &backend, root.path().join("state2"));
        assert!(
            host.add_engine(id.clone(), again, HostServices::native(), offline())
                .is_err(),
            "one engine per id"
        );
        // The next engine would get half.
        assert_eq!(host.allotment_for(&offline()).cache_bytes, 8 * 1024 * 1024);
        let removed = host.remove_engine(&id).unwrap();
        removed.shutdown().unwrap();
        assert!(host.engines().is_empty());
    }

    /// ADR-92: a launder reaches the frontend the deferred events forward
    /// to (the invalidation thread's sink is this wrapper). Before one is set, the
    /// kernel of a new mount holds no pages; that of a resumed one may.
    #[test]
    fn deferred_events_forward_a_launder_to_their_frontend() {
        use constellation_vfs::{Invalidation, LaunderPurpose, Laundered};
        struct Sink(Laundered);
        impl FrontendEvents for Sink {
            fn invalidate(&self, _batch: &[Invalidation]) {}

            fn launder(&self, _ino: constellation_vfs::Ino, _purpose: LaunderPurpose) -> Laundered {
                self.0
            }
        }
        for purpose in [LaunderPurpose::Release, LaunderPurpose::Clear] {
            let (new, resumed) = (DeferredEvents::new(), DeferredEvents::resumed());
            assert_eq!(new.launder(7, purpose), Laundered::Delivered);
            assert_eq!(resumed.launder(7, purpose), Laundered::NotDelivered);
            for (events, answer) in [
                (new, Laundered::NotDelivered),
                (resumed, Laundered::Delivered),
            ] {
                events.set(Arc::new(Sink(answer)));
                assert_eq!(events.launder(7, purpose), answer);
            }
        }
    }
}
