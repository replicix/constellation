//! The engine's control service (plan 31 §9.7, C5): every method of the
//! control protocol's table ([`constellation_control::METHODS`]) bound to
//! an [`Engine`], served by whatever host runs it.
//!
//! ## Engine here, host there
//!
//! [`EngineControl`] is the one object behind the table — the daemon
//! serves it over its unix socket and the web adapter, a test or an
//! embedding host calls it in-process through the same [`Router`]. It lives
//! in the engine, not in the CLI, because every host of an engine (the
//! desktop daemon today; plan 37's CSI engine pod, plan 36's Android
//! service) needs the same 73 methods with the same semantics, and
//! everything they touch — the metadata replica, the sync task, the
//! snapshot manager, the registry, the op watchdog — is the engine's.
//!
//! What only a host can do comes through [`ControlHost`]: the kernel mounts
//! (`view.mount`/`view.unmount` and the mount list every status carries),
//! the session handover (`node.handoff`), and detaching every view after
//! a self-`leave`. The daemon implements it over its FUSE sessions; a test
//! implements it with bare [`View`]s. (Host lifecycle events are the
//! engine's own: `node.lifecycle` pushes into the host services' manual
//! lifecycle source, which the engine subscribes to — [`lifecycle`].)
//!
//! ## The 37 old methods keep their semantics
//!
//! [`service`] holds the retired `StatusSource`'s bodies, moved from the
//! daemon unchanged: the same report, the same refusal strings (now the
//! `message` of a `Failed` [`ControlError`]), the same waits on the sync
//! task. They are synchronous (they park on the engine's runtime), so the
//! router runs each on a blocking thread ([`blocking`]).
//!
//! ## What C5 adds
//!
//! - `browse.stat/read/write/mkdir/rename/delete/xattr` through
//!   [`ControlVfs`], a `Vfs` client of a view this service opens for itself
//!   (the whole filesystem), as the calling principal.
//! - `fs.*`: the filesystem [`Manager`](crate::manager::Manager) — the
//!   registry and `create`/`import`/`export`/`passwd`/`doctor` — the CLI
//!   calls in-process ([`fs`]).
//! - `view.stats` (a view's `statfs` and recursive size/count), `view.list`
//!   label filters, `peers.list`, `node.ops` (the watchdog's registry).
//! - `stats.subscribe` (periodic samples of `/metrics`'s gauges) and
//!   `events.subscribe` (view, lease and peer transitions, observed by a
//!   watcher started with the first subscriber).
//! - `node.lifecycle` (plan 31 C8): a host lifecycle event, applied by the
//!   engine before the answer ([`lifecycle`]).
//!
//! Plan 32's `snapshot.policy.*` methods live in [`snapsched`].

mod browse;
mod fs;
mod lifecycle;
mod ops;
mod service;
pub mod settled;
pub mod snapsched;
mod snapspace;
mod streams;

#[cfg(test)]
mod ack_tests;
#[cfg(test)]
mod drop_held_tests;
#[cfg(test)]
mod kept_aside_tests;
#[cfg(test)]
mod parity_tests;
#[cfg(test)]
mod ping_tests;
#[cfg(test)]
mod settled_tests;
#[cfg(test)]
pub(crate) mod snapsched_tests;
#[cfg(test)]
mod snapshot_tests;
#[cfg(test)]
mod snapspace_tests;

pub use browse::ControlVfs;

use crate::view::View;
use crate::Engine;
use constellation_control::fd::OwnedFd;
use constellation_control::methods::*;
use constellation_control::proto::types as api;
use constellation_control::proto::types::{
    Ack, CacheEntryListing, CachePruneResult, DelegationListing, DesignationListing,
    DirectoryListing, FileStat, FsckReport, GcReport, HandoffParams, HandoffReport, HandoverStatus,
    PeerListing, PinListing, Pong, PruneRootListing, QuotaStatus, RefHashes, SnapshotCreated,
    SnapshotHeld, SnapshotListing, ViewInfo, ViewListing, ViewMountParams, ViewStatsReport,
};
use constellation_control::proto::{ControlError, JsonValue};
use constellation_control::{CallCtx, Principal, Router};
use constellation_vfs::Caller;
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// One view a host serves, as `view.list`, `view.stats` and `node.status`
/// see it.
#[derive(Clone)]
pub struct HostView {
    pub id: u64,
    /// The subtree or selector as mounted (`/`, `/data`, `/data@snap`).
    pub subtree: String,
    pub mountpoint: PathBuf,
    pub since: Instant,
    pub labels: BTreeMap<String, String>,
    pub qos: api::ViewQos,
    pub confine_links: bool,
    /// Plan 38 §5: what the view's FUSE session reports about its
    /// transport — the negotiated `transport`, `uring_queue_depth`,
    /// `zero_copy_reads` and `last_fallback`, in the protocol's shape
    /// because this crate names no frontend types. `None` for a view with
    /// no FUSE session behind it (a control-only embedder, the engine's
    /// fixtures). The engine fills in what is its own — the mount's id and
    /// mountpoint — whatever the host put there, and `passthrough` when the
    /// host left it at its default: a Linux FUSE host reports its
    /// session's (what the kernel agreed and how many handles it serves
    /// from a backing file, plan 38 Z3b), which only the session knows;
    /// another gets the view's own ([`View::passthrough_status`]).
    pub fuse: Option<api::FuseMountStatus>,
    /// The engine view behind it (`view.stats` asks it).
    pub view: Option<Arc<View>>,
}

/// Which of `views`, by id and mountpoint, is to be unmounted
/// ([`api::ViewUnmountParams::id`]).
pub fn the_view_meant<'a>(
    asked: &api::ViewUnmountParams,
    views: impl IntoIterator<Item = (u64, &'a std::path::Path)>,
    closing: &std::collections::BTreeSet<u64>,
) -> Option<u64> {
    let mut there = views
        .into_iter()
        .filter(|(_, mountpoint)| *mountpoint == asked.mountpoint)
        .map(|(id, _)| id);
    match asked.id {
        Some(asked) => there.find(|id| *id == asked),
        None => there.max_by_key(|id| (!closing.contains(id), *id)),
    }
}

/// What only the host of an engine can do (see the module docs). Every
/// method may block (a FUSE unmount joins its session thread); the router
/// calls them on blocking threads.
pub trait ControlHost: Send + Sync + 'static {
    /// The views the host serves.
    fn views(&self) -> Vec<HostView>;

    /// Of the views, those unmounted that have not ended yet
    /// ([`api::ViewInfo::closing`]).
    fn closing(&self) -> std::collections::BTreeSet<u64> {
        Default::default()
    }

    /// `view.mount`: `fd` is the request's descriptor for
    /// `MountSource::PreopenedFd` (the router has checked it is there).
    fn mount(
        &self,
        params: &ViewMountParams,
        fd: Option<OwnedFd>,
    ) -> Result<ViewInfo, ControlError>;

    /// `view.unmount`: the summary line the CLI prints.
    fn unmount(&self, view: &api::ViewUnmountParams) -> Result<String, ControlError>;

    /// Whether the host shuts down once its last view is gone
    /// ([`api::ViewListing::exits_when_empty`]).
    fn exits_when_empty(&self) -> bool {
        false
    }

    /// Detach every view (after a self-`leave` has been answered).
    fn detach_all(&self);

    /// Where an in-place upgrade stands.
    fn handover_status(&self) -> HandoverStatus;

    /// The store a handoff hands this engine's `fs.unlock` credentials over
    /// from (`constellation serve --await-unlock`; plan 37 §9), when it is
    /// not the engine's own static source: an engine on its environment's
    /// keys keeps only an unlocked E2E passphrase there. `fs.unlock` keeps
    /// it current.
    fn handoff_secrets(&self) -> Option<constellation_platform::EphemeralSecretStore> {
        None
    }

    /// Plan 38 §5: the process-wide FUSE counters —
    /// [`api::FuseStatus::transport_fallbacks`] and
    /// [`api::FuseStatus::zero_copy_reads_total`]; `mounts` is ignored
    /// (the engine builds it from [`Self::views`]). A host with no FUSE
    /// frontend has nothing to count.
    fn fuse_counters(&self) -> api::FuseStatus {
        api::FuseStatus::default()
    }

    /// `node.handoff`. `service`: the `kind = "service"` grant the caller
    /// matched ([`constellation_control::CallCtx::service`]).
    fn handoff(
        &self,
        params: &HandoffParams,
        fd: Option<OwnedFd>,
        service: Option<&constellation_control::authz::ServiceMatch>,
    ) -> Result<HandoffReport, ControlError>;
}

/// The engine's control service. See the module docs.
pub struct EngineControl {
    pub(crate) looks: service::Looks,
    pub(crate) engine: Arc<Engine>,
    pub(crate) host: Arc<dyn ControlHost>,
    pub(crate) version: String,
    pub(crate) log_buffer: crate::log_buffer::LogBuffer,
    // The engine's handles, as the old `DaemonStatus` held them (the moved
    // bodies in `service` address them by these names).
    pub(crate) meta: Arc<constellation_meta::Meta>,
    pub(crate) cache: Arc<constellation_fs_core::cache::DiskCache>,
    pub(crate) staging_budget: Arc<crate::staging::StagingBudget>,
    pub(crate) core: Arc<Mutex<crate::authority_driver::CoreStatus>>,
    pub(crate) lease: Arc<crate::lease::LeaseView>,
    pub(crate) fs_uuid: String,
    pub(crate) backend: String,
    pub(crate) node_id: u64,
    pub(crate) started: Instant,
    pub(crate) peers: constellation_net::Peers,
    pub(crate) pins: Arc<crate::pin::PinManager>,
    pub(crate) designations: Arc<crate::designation::DesignationManager>,
    pub(crate) epochs: Arc<crate::epoch::EpochManager>,
    pub(crate) reintegration: Arc<crate::reintegrate::ReintegrationState>,
    pub(crate) sync_tx: tokio::sync::mpsc::UnboundedSender<crate::sync::SyncRequest>,
    pub(crate) store: Arc<dyn object_store::ObjectStore>,
    pub(crate) departed: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) unsent_nodes: crate::unsent::UnsentNodes,
    pub(crate) rt: tokio::runtime::Handle,
    pub(crate) coop: Arc<crate::coop::Coop>,
    pub(crate) prefetch_stats: Arc<crate::prefetch::PrefetchStats>,
    pub(crate) write_mode: Arc<crate::writeback::WriteModeState>,
    pub(crate) upload: Arc<crate::upload::UploadRuntime>,
    pub(crate) snapshots: Arc<crate::snapshot::SnapshotManager>,
    pub(crate) forward: Arc<crate::forward::ForwardState>,
    pub(crate) placement: Arc<crate::placement::Placement>,
    pub(crate) atime: Arc<crate::atime::AtimeAccumulator>,
    pub(crate) prune_stats: Arc<crate::prune::PruneStats>,
    pub(crate) snapsched_stats: Arc<crate::snapsched::SnapSchedStats>,
    pub(crate) lease_mode: replicix_objcas::LeaseMode,
    pub(crate) read_only_member: bool,
    pub(crate) last_sync_ms: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) state_dir: PathBuf,
    pub(crate) compression: replicix_chunkfmt::CompressionSetting,
    /// The whole-filesystem view `browse.*` goes through, opened on first
    /// use and kept for the engine's life.
    browse: Mutex<Option<Arc<View>>>,
    /// The filesystem manager behind `fs.*` (the registry and the
    /// filesystems it names), on this engine's host services.
    pub(crate) manager: crate::manager::Manager,
    /// `fs.unlock`'s credentials, by the name (or uuid) they were given for.
    pub(crate) unlocked: Mutex<HashMap<String, Arc<constellation_platform::CredentialSource>>>,
    /// `fs.unlock` arrival order: each call takes a ticket (`.0`) when it
    /// arrives and, after its trial read, applies only if no later arrival
    /// has applied already (`.1`), so the last push wins however the
    /// trial reads interleave.
    pub(crate) unlock_order: (std::sync::atomic::AtomicU64, Mutex<u64>),
    pub(crate) events: streams::EventBus,
}

impl EngineControl {
    /// The service for `engine`, hosted by `host`. `prefetch_stats` are the
    /// view whose readahead `status` reports (the first mounted one, as
    /// before); `version` is what `status` reports as the binary's.
    pub fn new(
        engine: Arc<Engine>,
        host: Arc<dyn ControlHost>,
        log_buffer: crate::log_buffer::LogBuffer,
        prefetch_stats: Arc<crate::prefetch::PrefetchStats>,
        version: impl Into<String>,
    ) -> Arc<EngineControl> {
        let e = &engine;
        Arc::new(EngineControl {
            looks: Default::default(),
            meta: e.meta().clone(),
            cache: e.cache().clone(),
            staging_budget: e.staging_budget().clone(),
            core: e.core_status().clone(),
            lease: e.lease().clone(),
            fs_uuid: e.fsmeta().uuid.to_string(),
            backend: e.backend_url().to_string(),
            node_id: e.node_id(),
            started: e.started(),
            peers: e.peers().clone(),
            pins: e.pins().clone(),
            designations: e.designations().clone(),
            epochs: e.epochs().clone(),
            reintegration: e.reintegration().clone(),
            sync_tx: e.sync_tx().clone(),
            store: e.store().inner().clone(),
            departed: e.departed().clone(),
            unsent_nodes: e.unsent_nodes().clone(),
            rt: e.runtime().clone(),
            coop: e.coop().clone(),
            prefetch_stats,
            write_mode: e.write_mode().clone(),
            upload: e.upload().clone(),
            snapshots: e.snapshots().clone(),
            forward: e.forward().clone(),
            placement: e.placement().clone(),
            atime: e.atime().clone(),
            prune_stats: e.prune_stats().clone(),
            snapsched_stats: e.snapsched_stats().clone(),
            lease_mode: e.lease_mode(),
            read_only_member: e.read_only_member(),
            last_sync_ms: e.last_sync_ms().clone(),
            state_dir: e.state_dir().to_path_buf(),
            compression: e.compression(),
            manager: crate::manager::Manager::new(e.host().clone()).with_meta_wait(fs::META_WAIT),
            engine,
            host,
            version: version.into(),
            log_buffer,
            browse: Mutex::new(None),
            unlocked: Mutex::new(HashMap::new()),
            unlock_order: Default::default(),
            events: streams::EventBus::new(),
        })
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    /// Publish a daemon event to `events.subscribe`rs (a host's own
    /// transitions; the watcher adds the ones it observes).
    pub fn publish(&self, topic: &str, data: serde_json::Value) {
        self.events.publish(topic, data);
    }

    /// The host's views in the report's shape: `node.status`'s `mounts[]`
    /// and its `fuse` section (plan 38 §5: the host's per-session transport
    /// state with the view's own passthrough status, and the host's
    /// process-wide counters), from **one** `views()` snapshot, so a mount
    /// added or removed between two calls cannot appear in one list and
    /// not the other.
    pub(crate) fn mounts_and_fuse(&self) -> (Vec<api::MountInfo>, api::FuseStatus) {
        let mut views = self.host.views();
        views.sort_by_key(|v| v.id);
        let infos = views
            .iter()
            .map(|v| api::MountInfo {
                id: v.id,
                subtree: v.subtree.clone(),
                mountpoint: v.mountpoint.display().to_string(),
                mounted_ms_ago: v.since.elapsed().as_millis() as u64,
                transport: v.fuse.as_ref().map(|f| f.transport.clone()),
            })
            .collect();
        let mounts = views
            .into_iter()
            .filter_map(|v| {
                let mut fuse = v.fuse?;
                fuse.id = v.id;
                fuse.mountpoint = v.mountpoint.display().to_string();
                if let Some(view) = &v.view {
                    fuse.unlinked_refs = view.unlinked_refs_len() as u64;
                }
                match &v.view {
                    Some(view) if fuse.passthrough == api::FusePassthroughStatus::default() => {
                        let p = view.passthrough_status();
                        fuse.passthrough = api::FusePassthroughStatus {
                            enabled: p.enabled,
                            opens: p.opens,
                            unavailable_reason: p.unavailable_reason.map(str::to_string),
                            refused_opens: 0,
                            opens_total: 0,
                        };
                    }
                    _ => {}
                }
                Some(fuse)
            })
            .collect();
        (
            infos,
            api::FuseStatus {
                mounts,
                ..self.host.fuse_counters()
            },
        )
    }

    /// A `ControlVfs` over the service's own whole-filesystem view, as
    /// `principal`.
    fn browser(&self, principal: &Principal) -> Result<ControlVfs, ControlError> {
        Ok(ControlVfs::new(
            self.browse_view()?,
            self.caller_of(principal),
        ))
    }

    /// The service's own whole-filesystem view, opened on first use.
    fn browse_view(&self) -> Result<Arc<View>, ControlError> {
        let mut slot = self.browse.lock().unwrap();
        if let Some(view) = &*slot {
            return Ok(view.clone());
        }
        let caps = constellation_vfs::FrontendCaps {
            // Nothing caches on the far side of a control call.
            push_inval: constellation_vfs::PushInval::None,
            cluster_locks: false,
            max_io: 1024 * 1024,
            ..constellation_vfs::FrontendCaps::linux_fuse(false)
        };
        let view = self
            .engine
            .open_view(
                crate::ViewSpec::new("/"),
                caps,
                crate::DeferredEvents::new(),
            )
            .map_err(|e| ControlError::unavailable(format!("{e:#}")))?;
        *slot = Some(view.clone());
        Ok(view)
    }

    /// `quota.set{subtree}` (plan 37 §5): the cap on one directory's
    /// subtree, stored on the directory (`View::set_subtree_quota`). `"/"`
    /// (or no subtree at all) is the filesystem-wide cap.
    pub(crate) fn set_subtree_quota(
        &self,
        subtree: &str,
        max_bytes: Option<u64>,
    ) -> Result<QuotaStatus, ControlError> {
        let view = self.browse_view()?;
        let ino = self.subtree_ino(subtree)?;
        view.set_subtree_quota(ino, max_bytes).map_err(|code| {
            ControlError::from(code).with_details(serde_json::json!({ "path": subtree }))
        })?;
        // Every view mounted at this directory caches its cap.
        self.engine.invalidate_quota_caches();
        // No usage walk: a cap change costs the same on an empty volume
        // and on one holding ten million files (`SetQuotaParams`).
        Ok(QuotaStatus {
            max_bytes,
            used_bytes: 0,
        })
    }

    /// `quota.get{subtree}`: the stored cap and, unless `cap_only`, the
    /// logical bytes under it — a walk of the whole subtree
    /// (`MetaStore::recursive_size`), so O(entries).
    pub(crate) fn subtree_quota_status(
        &self,
        subtree: &str,
        cap_only: bool,
    ) -> Result<QuotaStatus, ControlError> {
        let view = self.browse_view()?;
        let ino = self.subtree_ino(subtree)?;
        let max_bytes = view.subtree_quota(ino).map_err(ControlError::from)?;
        let used_bytes = if cap_only {
            0
        } else {
            self.meta
                .recursive_size(ino)
                .map_err(|e| ControlError::from(e.code()))?
                .0
        };
        Ok(QuotaStatus {
            max_bytes,
            used_bytes,
        })
    }

    /// A subtree path → its directory inode; `NotFound` when absent.
    fn subtree_ino(
        &self,
        subtree: &str,
    ) -> Result<constellation_fs_core::types::Ino, ControlError> {
        let path = crate::snapshot::normalize_path(subtree);
        let ino = self
            .meta
            .resolve_path(&path)
            .map_err(|e| ControlError::from(e.code()))?
            .ok_or_else(|| ControlError::not_found(format!("no such directory: {path}")))?;
        Ok(ino)
    }

    /// The `Caller` a control principal acts as: a unix peer as itself;
    /// anyone else (in-process, the web adapter) as the daemon's own user.
    fn caller_of(&self, principal: &Principal) -> Caller {
        match principal {
            Principal::Unix { uid, gids, pid } => {
                let gid = gids.first().copied().unwrap_or(*uid);
                let mut caller = Caller::with_groups(*uid, gid, gids);
                caller.pid = *pid;
                caller
            }
            _ => {
                let (uid, gid) = self.engine.host().process.effective_ids();
                Caller::with_groups(uid, gid, &[gid])
            }
        }
    }

    fn view_named(
        &self,
        id: Option<u64>,
        mountpoint: Option<&Path>,
    ) -> Result<HostView, ControlError> {
        if id.is_some() == mountpoint.is_some() {
            return Err(ControlError::invalid(
                "name the view by exactly one of id and mountpoint",
            ));
        }
        self.host
            .views()
            .into_iter()
            .find(|v| Some(v.id) == id || Some(v.mountpoint.as_path()) == mountpoint)
            .ok_or_else(|| ControlError::not_found("no such view"))
    }
}

/// A peer's addresses as strings.
pub(crate) fn peer_addr_strings(addr: &constellation_net::EndpointAddr) -> Vec<String> {
    addr.addrs.iter().map(|a| a.to_string()).collect()
}

/// `/a//b/` → `/a/b`; empty → `/`.
pub(crate) fn normalize_control_path(path: &str) -> String {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    if parts.is_empty() {
        "/".into()
    } else {
        format!("/{}", parts.join("/"))
    }
}

/// The request watchdog's view (`constellation_vfs::watch`), as `status`
/// reports it (`fuse_requests`).
pub fn fuse_requests_status(
    s: &constellation_vfs::watch::WatchSnapshot,
) -> api::FuseRequestsStatus {
    api::FuseRequestsStatus {
        in_flight: s.in_flight,
        stalled: s.stalled,
        stalled_total: s.stalled_total,
        stalled_completed: s.stalled_completed,
        oldest_s: s.oldest_s,
        slowest_ms: s.slowest_ms,
        stall_threshold_s: s.stall_threshold_s,
        stalled_requests: s
            .stalled_ops
            .iter()
            .map(|op| api::StalledFuseRequest {
                op: op.op.to_string(),
                ino: op.ino,
                age_s: op.age_s,
                stage: op.stage.to_string(),
                tid: op.tid as u32,
                blocking: op.blocking,
            })
            .collect(),
    }
}

/// The old refusals were strings; they arrive as a `Failed` error whose
/// message is that string.
///
/// An unknown outcome is no failure: the change may be there. `Unavailable`
/// tells a caller to ask again (the CSI driver's sidecar does), and the retry
/// waits for the row the first attempt left.
fn failed(message: String) -> ControlError {
    if crate::control_ack::is_unknown(&message) {
        return ControlError::unavailable(message);
    }
    ControlError::failed(message)
}

/// `quota.*`'s `subtree`: `None` (and `"/"`) is the filesystem-wide cap,
/// anything else names a directory's own.
fn whole_fs_or(subtree: Option<&str>) -> Option<&str> {
    subtree.filter(|s| !s.trim_matches('/').is_empty())
}

/// Run `f` on a blocking thread (the moved bodies park on the runtime).
pub(crate) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, ControlError> + Send + 'static,
) -> Result<T, ControlError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| ControlError::failed(format!("the handler failed: {e}")))?
}

/// What a blocking handler receives besides its params.
pub(crate) struct Call {
    principal: Principal,
    /// The role that admitted the caller: a handler whose *arguments*
    /// need more than the method's minimum role checks it itself
    /// (`snapshot.hold`'s `force`).
    role: constellation_control::authz::Role,
    /// [`constellation_control::CallCtx::service`].
    service: Option<constellation_control::authz::ServiceMatch>,
    fd: Option<OwnedFd>,
}

type Body<M> =
    fn(&EngineControl, Call, <M as Method>::Params) -> Result<<M as Method>::Result, ControlError>;

/// Register `M` as a blocking body over `svc`: the control server runs it
/// on a blocking-pool thread straight from its own thread, so it is
/// answered whatever the engine runtime's workers are doing.
fn unary<M: Method>(router: &mut Router, svc: &Arc<EngineControl>, body: Body<M>) {
    let svc = svc.clone();
    router.register_blocking::<M, _>(move |mut ctx: CallCtx, params| {
        let call = Call {
            principal: ctx.principal.clone(),
            role: ctx.role,
            service: ctx.service.take(),
            fd: ctx.take_fd(),
        };
        body(&svc, call, params)
    });
}

fn ack(r: Result<String, String>) -> Result<Ack, ControlError> {
    r.map(Ack::new).map_err(failed)
}

/// How long the shared runtime may have run nothing before the daemon's
/// `node.ping` fails. `node.ping` is answered off the runtime (a handshake
/// and a ping must not wait for a worker), so on its own it would pass for
/// a runtime that is wedged for good; the engine pod's liveness probe,
/// `daemon_socket_is_live` and `Identity.Probe` ask it to show the runtime
/// is serving. Long enough that a store stall (the authority driver's
/// synchronous priority write blocks its worker for a whole stall) or a
/// transient hog does not fail a kubelet liveness probe, short enough that
/// a runtime that never comes back gets its pod restarted, and a `mount`
/// does not attach to it.
pub const PING_FAILS_AFTER: Duration = Duration::from_secs(30);

/// Register `node.ping`: answered on the blocking pool, but failing
/// (`Failed`, which every prober treats as not alive, never as "nobody
/// listens") once `stalled()`, how long the shared runtime has run nothing,
/// exceeds `fails_after`.
pub fn register_ping(
    r: &mut Router,
    stalled: impl Fn() -> Duration + Send + Sync + 'static,
    fails_after: Duration,
) {
    r.register_blocking::<NodePing, _>(move |_c, _p| {
        let stalled = stalled();
        if stalled > fails_after {
            return Err(ControlError::failed(format!(
                "the engine's runtime has run nothing for {}s (more than {}s): wedged",
                stalled.as_secs(),
                fails_after.as_secs()
            )));
        }
        Ok(Pong {})
    });
}

/// A router serving `svc` for every method in the table.
pub fn router(svc: &Arc<EngineControl>) -> Router {
    let mut r = Router::new();
    register(&mut r, svc);
    r
}

/// Register every method of the table on `router`, served by `svc`.
pub fn register(r: &mut Router, svc: &Arc<EngineControl>) {
    // ---- node ----
    let engine = svc.engine.clone();
    register_ping(r, move || engine.runtime_stalled(), PING_FAILS_AFTER);
    unary::<NodeStatus>(r, svc, |s, _, _| Ok(s.node_status()));
    unary::<NodeUnshipped>(r, svc, |s, _, _| s.unshipped());
    unary::<NodeKeptAside>(r, svc, |s, _, _| s.kept_aside());
    streams::register_kept_aside_export(r, svc);
    streams::register_kept_aside_save(r, svc);
    unary::<NodeKeptAsideSettle>(r, svc, |s, _, p| s.settle_kept_aside(&p));
    unary::<NodeReintegrate>(r, svc, |s, _, _| ack(s.reintegrate()));
    unary::<NodeLeave>(r, svc, |s, _, p| ack(s.leave(p.node_id, p.force)));
    unary::<NodeSetWriteMode>(r, svc, |s, _, p| ack(s.set_write_mode(&p.mode)));
    streams::register_logs_tail(r, svc);
    // The wait runs on a blocking thread (`unary`), never on a worker.
    unary::<NodeLogsFlush>(r, svc, |s, _, p| Ok(s.logs_flush(p.within_ms)));
    unary::<NodeDoctor>(r, svc, |s, _, _| s.doctor().map_err(failed));
    unary::<NodeOps>(r, svc, |s, _, p| s.node_ops(&p));
    unary::<NodeHandoff>(r, svc, |s, call, p| {
        s.host.handoff(&p, call.fd, call.service.as_ref())
    });
    unary::<NodeLifecycle>(r, svc, |s, _, p| s.lifecycle(&p));

    // ---- pin / designation ----
    unary::<PinAdd>(r, svc, |s, _, p| ack(s.pin(&p.path)));
    unary::<PinRemove>(r, svc, |s, _, p| ack(s.unpin(&p.path)));
    unary::<PinList>(r, svc, |s, _, _| {
        Ok(PinListing {
            pins: s.list_pins(),
        })
    });
    unary::<DesignationOffline>(r, svc, |s, _, p| ack(s.offline(&p.path, p.read_only)));
    unary::<DesignationDelegate>(r, svc, |s, _, p| ack(s.delegate(&p.path, p.node, p.sticky)));
    unary::<DesignationUndelegate>(r, svc, |s, _, p| ack(s.undelegate(&p.path)));
    unary::<StickyRelease>(r, svc, |s, _, p| ack(s.sticky_release(&p.paths, p.wait)));
    unary::<DesignationListDelegations>(r, svc, |s, _, _| {
        Ok(DelegationListing {
            delegations: s.list_delegations().map_err(ControlError::failed)?,
        })
    });
    unary::<DesignationOnline>(r, svc, |s, _, p| ack(s.online(&p.path)));
    unary::<DesignationList>(r, svc, |s, _, _| {
        Ok(DesignationListing {
            designations: s.list_designations(),
        })
    });

    // ---- prune / gc / fsck ----
    unary::<PruneRun>(r, svc, |s, _, p| {
        ack(s.prune_run(p.path.as_deref(), p.dry_run))
    });
    unary::<PruneList>(r, svc, |s, _, _| {
        s.prune_ls()
            .map(|roots| PruneRootListing { roots })
            .map_err(failed)
    });
    unary::<GcRun>(r, svc, |s, _, p| {
        s.gc_run(p.verify_only)
            .map(|report| GcReport {
                report: JsonValue(report),
            })
            .map_err(failed)
    });
    unary::<FsckRun>(r, svc, |s, _, p| {
        s.fsck_run(p.repair)
            .map(|report| FsckReport {
                report: JsonValue(report),
            })
            .map_err(failed)
    });

    // ---- snapshot / clone ----
    unary::<SnapshotCreate>(r, svc, |s, _, p| {
        // Plan 32 §0.4 / plan 37 §5: `hold: true` with `held_by`, and the
        // shorthand `hold: "csi:<uid>"`, mean the same thing; naming an
        // owner at all is asking for a hold.
        let (held, held_by) = p.hold_request().map_err(ControlError::invalid)?;
        if let Some(by) = held_by {
            crate::snapshot::validate_owner(by)
                .map_err(|e| ControlError::invalid(format!("{e:#}")))?;
        }
        let options = crate::snapshot::SnapshotOptions {
            held,
            held_by: held_by.map(str::to_string),
            ..Default::default()
        };
        let (detail, snapshot) = s.snapshot_create(&p.selector, &options).map_err(failed)?;
        Ok(SnapshotCreated { detail, snapshot })
    });
    unary::<SnapshotList>(r, svc, |s, _, p| {
        s.snapshot_list(p.path.as_deref(), p.sizes)
            .map(|snapshots| SnapshotListing { snapshots })
    });
    unary::<SnapshotResolve>(r, svc, |s, _, p| {
        s.snapshot_resolve(&p.selectors)
            .map(|snapshots| SnapshotListing { snapshots })
            .map_err(failed)
    });
    unary::<SnapshotDeleteMany>(r, svc, |s, _, p| {
        s.snapshot_delete_many(&p.selectors, p.dry_run, p.force)
            .map_err(failed)
    });
    unary::<SnapshotDelete>(r, svc, |s, _, p| {
        ack(s.snapshot_delete(&p.selector, p.force))
    });
    unary::<SnapshotHold>(r, svc, |s, c, p| {
        // Overriding another owner's hold is a destructive act on someone
        // else's state: operator may hold and release its own, only admin
        // may force.
        if p.force && c.role < constellation_control::authz::Role::Admin {
            return Err(ControlError::denied(
                "forcing a hold past its recorded owner needs the admin role",
            )
            .with_remediation("release it as its owner (`--by`), or ask an admin"));
        }
        let by = p.by.as_deref().filter(|by| !by.is_empty());
        if let Some(by) = by {
            crate::snapshot::validate_owner(by)
                .map_err(|e| ControlError::invalid(format!("{e:#}")))?;
        }
        let (detail, snapshot) = s
            .snapshot_hold(&p.id, p.held, by, p.force)
            .map_err(failed)?;
        Ok(SnapshotHeld { detail, snapshot })
    });
    unary::<SnapshotRefs>(r, svc, |s, _, p| {
        s.snap_refs(&p.id)
            .map(|hashes| RefHashes { hashes })
            .map_err(failed)
    });
    unary::<CloneCreate>(r, svc, |s, _, p| {
        ack(s.clone_snapshot(&p.selector, &p.destination))
    });
    snapsched::register(r, svc);
    snapspace::register(r, svc);

    // ---- browse ----
    unary::<BrowseReaddir>(r, svc, |s, _, p| {
        s.read_dir(&p.path).map(|entries| DirectoryListing {
            path: p.path,
            entries,
        })
    });
    unary::<BrowseInspect>(r, svc, |s, _, p| s.inspect(&p.path).map_err(failed));
    unary::<BrowseStat>(r, svc, |s, c, p| -> Result<FileStat, ControlError> {
        s.browser(&c.principal)?.stat(&p.path)
    });
    streams::register_browse_read(r, svc);
    unary::<BrowseWrite>(r, svc, |s, c, p| {
        s.browser(&c.principal)?.write(
            &p.path,
            p.offset,
            &p.data.0,
            p.create,
            p.create_mode,
            p.truncate,
        )
    });
    unary::<BrowseMkdir>(r, svc, |s, c, p| {
        s.browser(&c.principal)?.mkdir(&p.path, p.mode, p.parents)
    });
    unary::<BrowseRename>(r, svc, |s, c, p| {
        s.browser(&c.principal)?
            .rename(&p.from, &p.to, p.overwrite)?;
        Ok(Ack::new(format!("renamed {} to {}", p.from, p.to)))
    });
    unary::<BrowseDelete>(r, svc, |s, c, p| {
        s.browser(&c.principal)?.delete(&p.path, p.recursive)?;
        Ok(Ack::new(format!("deleted {}", p.path)))
    });
    unary::<BrowseXattr>(r, svc, |s, c, p| {
        s.browser(&c.principal)?.xattr(&p.path, &p.op)
    });

    // ---- locks / cache / quota ----
    unary::<LocksForceRelease>(r, svc, |s, _, p| ack(s.force_release(&p.part)));
    unary::<LocksDropHeldPreview>(r, svc, |s, _, p| s.drop_held_preview(&p).map_err(failed));
    unary::<LocksDropHeld>(r, svc, |s, _, p| ack(s.drop_held(p)));
    unary::<RepairAbandon>(r, svc, |s, _, p| ack(s.abandon(p)));
    unary::<CacheList>(r, svc, |s, _, _| {
        Ok(CacheEntryListing {
            entries: s.cache_list(),
        })
    });
    unary::<CachePrune>(r, svc, |s, _, p| {
        let report = s
            .cache
            .prune_to(p.target_bytes)
            .map_err(|e| failed(e.to_string()))?;
        Ok(CachePruneResult {
            freed_bytes: report.freed_bytes,
            remaining_bytes: report.used_bytes,
            detail: format!(
                "pruned {} chunks ({} bytes); {} bytes remain \
                 ({} pinned, {} dirty, {} entries)",
                report.freed_chunks,
                report.freed_bytes,
                report.used_bytes,
                report.pinned_bytes,
                report.dirty_bytes,
                report.entries
            ),
        })
    });
    unary::<QuotaSet>(r, svc, |s, _, p| {
        if let Some(subtree) = whole_fs_or(p.subtree.as_deref()) {
            return s.set_subtree_quota(subtree, p.max_bytes);
        }
        s.set_quota(p.max_bytes).map_err(failed)?;
        let (max_bytes, used_bytes) = s.get_quota().map_err(failed)?;
        Ok(QuotaStatus {
            max_bytes,
            used_bytes,
        })
    });
    unary::<QuotaGet>(r, svc, |s, _, p| {
        if let Some(subtree) = whole_fs_or(p.subtree.as_deref()) {
            return s.subtree_quota_status(subtree, p.cap_only);
        }
        let (max_bytes, used_bytes) = s.get_quota().map_err(failed)?;
        Ok(QuotaStatus {
            max_bytes,
            used_bytes,
        })
    });

    // ---- view ----
    unary::<ViewMount>(r, svc, |s, call, p| s.host.mount(&p, call.fd));
    unary::<ViewUnmount>(r, svc, |s, _, p| s.unmount_view(&p).map(Ack::new));
    unary::<ViewList>(r, svc, |s, _, p| {
        let closing = s.host.closing();
        let mut views: Vec<ViewInfo> = s
            .host
            .views()
            .into_iter()
            .filter(|v| p.labels.iter().all(|(k, val)| v.labels.get(k) == Some(val)))
            .map(|v| ViewInfo {
                id: v.id,
                subtree: v.subtree,
                mountpoint: v.mountpoint.display().to_string(),
                mounted_ms_ago: v.since.elapsed().as_millis() as u64,
                labels: v.labels,
                qos: v.qos,
                confine_links: v.confine_links,
                closing: closing.contains(&v.id),
            })
            .collect();
        views.sort_by_key(|v| v.id);
        Ok(ViewListing {
            views,
            exits_when_empty: s.host.exits_when_empty(),
            // (After the views: one that is not listed has said what it lost.)
            lost: s.engine.lost_with_views(),
            incarnation: s.engine.incarnation(),
            // (After the views, too: it is under way before it takes the first.)
            upgrading: s.host.handover_status().upgrading,
        })
    });
    unary::<ViewStats>(r, svc, |s, c, p| {
        let hv = s.view_named(p.id, p.mountpoint.as_deref())?;
        let view = hv
            .view
            .clone()
            .ok_or_else(|| ControlError::unavailable("the view is not open in this engine"))?;
        let (fs, rsize, rcount) = ControlVfs::new(view, s.caller_of(&c.principal)).stats()?;
        let block = fs.frsize as u64;
        Ok(ViewStatsReport {
            id: hv.id,
            block_size: fs.frsize,
            total_bytes: fs.blocks.saturating_mul(block),
            used_bytes: fs.blocks.saturating_sub(fs.bfree).saturating_mul(block),
            available_bytes: fs.bavail.saturating_mul(block),
            inodes_total: fs.files.saturating_add(fs.ffree),
            inodes_used: fs.files,
            rsize,
            rcount,
        })
    });

    // ---- peers / streams ----
    unary::<PeersList>(r, svc, |s, _, _| {
        Ok(PeerListing {
            peers: s.status().p2p.peers,
        })
    });
    streams::register_subscriptions(r, svc);

    // ---- fs registry ----
    {
        let svc = svc.clone();
        r.register::<FsList, _, _>(move |_c, _p| {
            let svc = svc.clone();
            async move { svc.fs_list().await }
        });
    }
    {
        let svc = svc.clone();
        r.register::<FsCreate, _, _>(move |_c, p| {
            let svc = svc.clone();
            async move { svc.fs_create(p).await }
        });
    }
    unary::<FsImport>(r, svc, |s, _, p| s.fs_import(p));
    unary::<FsExport>(r, svc, |s, _, p| s.fs_export(&p.fs));
    {
        let svc = svc.clone();
        r.register::<FsPasswd, _, _>(move |_c, p| {
            let svc = svc.clone();
            async move {
                let fs = p.fs.clone();
                svc.fs_passwd(p).await?;
                Ok(Ack::new(format!(
                    "{fs}: passphrase changed; data-encryption keys were not rotated"
                )))
            }
        });
    }
    {
        let svc = svc.clone();
        r.register::<FsDoctor, _, _>(move |_c, p| {
            let svc = svc.clone();
            async move { svc.fs_doctor(p.fs).await }
        });
    }
    {
        let svc = svc.clone();
        r.register::<FsUnlock, _, _>(move |_c, p| {
            let svc = svc.clone();
            async move { svc.fs_unlock(p).await.map(Ack::new) }
        });
    }
}
