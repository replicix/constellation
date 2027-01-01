//! `constellation daemon --upgrade`: replace the running daemon's binary
//! while every view stays mounted (plan 31 C4b, §6.11).
//!
//! # The shape: `exec` in place, not a second process
//!
//! The daemon `exec`s the new binary with the connections as inherited
//! descriptors. The process — its pid, its `daemon.lock` (an `flock` on an
//! open file the new image inherits, never released), its `daemon.pid`,
//! the zombie reaper watching it, whatever supervises it (a shell, a
//! service manager, the harness's `Client`) — is the same before and
//! after, so nothing that locates or guards a daemon sees a gap: there is
//! no window in which `daemon.lock` is free for a `mount` to take and then
//! `abort_stale_mounts` on connections that are merely changing hands.
//! The control socket's *listener* is inherited too, so a `status` or a
//! `mount` connecting during the handover waits in its backlog and is
//! answered by the new image. (The alternative, a second process receiving
//! the descriptors over `SCM_RIGHTS`, has to move `daemon.lock` between
//! processes — `/proc/locks` would then name a dead pid as its holder,
//! which the takeover logic reads — and it loses the supervisor's pid.)
//!
//! # The sequence (old image, then new)
//!
//! 1. **Preflight** (nothing changed yet; refusals answer the request): a
//!    handover is not already running; the new binary runs and speaks this
//!    handover's version (`daemon --handover-abi`); an E2E filesystem's
//!    passphrase is in the environment (the new image unlocks the keyring
//!    again, with no terminal); the state directory's disk has room for what
//!    the metadata store's journals hold, which goes into tables now, with
//!    the views still served (`Meta::flush_before_upgrade`); no view holds a cluster lock or an unlinked
//!    file's unpublished writes, and no blocking lock wait is in flight
//!    (none survives a restart of the node: `View::handover_blockers`,
//!    `SessionControl::deferred_replies`; the session asks the view again
//!    once it stopped, `Vfs::handover_blockers`).
//! 2. **Detach every session** (`SessionControl::detach`, whose module doc
//!    has the steps): the notification gate closes while the session still
//!    serves; the fuser workers stop before their next read (requests the
//!    kernel queues from now on wait for the new image); the view's pending
//!    writes are published (`sync_view`); the view's spec and handle table
//!    are exported. If any detach fails, the ones already detached are
//!    resumed in place on the same descriptors and the upgrade is refused:
//!    the daemon carries on as before.
//! 3. The request is answered ("handing over"): the handler returns the
//!    answer to the control server, which writes it from its own task,
//!    while the rest runs on a thread of its own. The answer is queued, not
//!    sent, when the thread starts: with nothing to drain the `exec` (step
//!    5) can come first and close the connection (close-on-exec) before
//!    the answer is out. `daemon --upgrade` takes such a call for no
//!    refusal and goes by `status` (the next generation serving):
//! 4. **Durability barrier**: each view is closed for the handover
//!    (`Engine::close_view_for_handover`: unregistered, its ephemeral clone
//!    and open-orphan claims left in place), then the node shuts down
//!    exactly as a clean unmount does — dirty chunks uploaded, the journal
//!    shipped, a metadata commit published, the lease released
//!    (`Engine::shutdown_for_handover`) — the replica is synced to disk,
//!    and every P2P connection is closed with a close frame, bounded at
//!    500 ms (peers drop their pooled connections to this image and
//!    re-dial the new one at once; left open, the socket just vanishes
//!    with the `exec` and a peer keeps answering into the dead
//!    incarnation until its 2 s restart probe — a delegate's first write
//!    after every resume waited that out). A drain that cannot finish
//!    (S3 down) leaves its journal and pending rows on disk, which the
//!    new image ships, exactly as a remount's; nothing is lost, since the
//!    state dir is the same.
//! 5. **`exec`** the new binary, `constellation daemon --resume-from <fd>`,
//!    `<fd>` a memfd holding [`DaemonHandoff`] (JSON). The FUSE
//!    descriptors, the lock, the control listener and a descriptor of the
//!    *current* executable are inherited (their close-on-exec flag
//!    cleared). If the `exec` fails, the current executable is `exec`ed
//!    instead, with the same handoff: the rollback is itself a handover.
//! 6. **New image** ([`resume_main`]): every inherited descriptor goes back
//!    to close-on-exec; the node starts on the same state dir as any
//!    restart does (incarnation bump, registry, the lease re-acquired on
//!    the first write); if it cannot start and this is not already a
//!    rollback, it `exec`s the previous binary with the handoff. Then each
//!    view reopens with its handle table (`Engine::open_view_resumed`), and
//!    its session resumes on the inherited descriptor without `FUSE_INIT`
//!    (`FuseSession::resume`): the requests queued since step 2 are served
//!    now. The data of every open file is invalidated once (the gate
//!    dropped the engine's invalidations during the gap), the old mount
//!    records are replaced by new ones, and the control API is served from
//!    the inherited listener. `status` reports
//!    `handover.generation` one higher.
//!
//! What an application sees: a stall for the length of steps 2-6 (every
//! syscall on the mount blocks in the kernel's queue), never `ENOTCONN` or
//! `EIO`; its open descriptors, `flock`/POSIX locks under `--locks local`
//! (the kernel's), and its cwd inside the mount all carry on.
//!
//! # Refusals and limits
//!
//! - **Lock waits and cluster locks** refuse the upgrade (step 1, and again
//!   on the session thread once it stopped, for a wait that began in
//!   between). A blocking `F_SETLKW`/`flock` has read its request and must
//!   answer it on the same descriptor from this process; only its caller's
//!   signal interrupts it (the upgrade has none to send), and draining it
//!   could take forever. A granted cluster
//!   lock lives in this node's memory and its grant, neither of which
//!   survives the node's restart. Retry once they are released. (Under
//!   `--locks local` the kernel holds every lock: nothing to refuse.)
//! - **A pending write that cannot be published** refuses it (the
//!   `sync_view` of step 2 fails; the session resumes in place). A file
//!   written after its last name went — unlinked while open, or reopened
//!   through a descriptor the kernel still holds — has no name to publish
//!   under: `sync_view` keeps its writes in the view's session for its
//!   descriptors (ed9b40b), and sessions do not cross, so it refuses the
//!   upgrade too (`View::handover_blockers`, at the preflight and again by
//!   the stopped session) until no descriptor refers to it. Before, the
//!   upgrade went ahead and the next image served the file without those
//!   writes (since 43268fc).
//! - **Invalidations** the engine produces during the gap are dropped
//!   (the gate); entries and attributes are TTL-bounded, and every open
//!   file's pages are invalidated on resume.
//! - **An E2E filesystem** needs `CONSTELLATION_PASSPHRASE` in the daemon's
//!   environment (the new image unlocks the keyring without a terminal).
//! - **After the `exec`, failures cannot be undone in place**: a node that
//!   does not start rolls back to the previous binary (once); a view that
//!   cannot be reopened ends its mount (its descriptor closes), as a crash
//!   would. `add_mount`/`remove_mount` answer [`crate::node_runtime::UPGRADING`]
//!   meanwhile (an attaching `mount` retries).
//! - The request (`node.handoff` with `HandoffTarget::Exec`, plan 31 C5)
//!   is honoured on the unix socket only (it executes a binary); the web
//!   UI's HTTP adapter refuses it (`constellation_control::web::HTTP_REFUSED`).

use crate::node_runtime::{MountId, NodeRuntime, SessionInfo};
use anyhow::{bail, Context, Result};
use constellation_engine::{EngineConfig, ViewHandoff};
use constellation_frontend_fuse::{FuseHandoff, FuseSession, MountOptions, NegotiatedInit};
use serde::{Deserialize, Serialize};
use std::io::{Read, Seek, Write};
use std::os::fd::{FromRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// The handoff's format: an old and a new binary must agree on it
/// (`daemon --handover-abi`). Since the maintainer's rule (2026-10-03) it
/// is not bumped: what crosses changes in place, with no version bump and
/// no compatibility shim (no `serde(default)`). So the preflight passes
/// across such a change, and the new image cannot read what the old one
/// sent; it hands the handoff back to the old image, which resumes the
/// views as a rollback (`roll_back_unread`): that upgrade does not happen,
/// and the views survive it (before plan 40 R2's `MountHandoff::refs`, the
/// first change checked this way, the new image exited and every view
/// ended). Upgrading across the change then takes a remount. The bumps
/// before the rule: 2 — plan 32 M0c, the `.constellation` synthetic nodes carry the
/// directory's inode instead of its path. 3 — plan 39 §3.7, a view's
/// file handles are its own per-open numbers (`handles`), and the node's
/// discard error events cross (`errors`): a version-2 image could neither
/// parse this handoff nor serve the handles the kernel holds, so the ABI
/// probe refuses the mix up front. 4 — plan 37 K3a, a mount carries
/// `foreign` (made by someone else, `view.mount{PreopenedFd}`).
/// 5 — plan 38 Z3b, passthrough table + write-intent counts + passthrough
/// chunk hashes. 6 — plan 38 Z2c, an absent `fuse_uring_queue_depth` means
/// "chosen per mount" (8, or 32 for a cluster-lock mount) where a version-5 image always sent
/// the depth it used: across the mix a version-5 image would refuse the
/// policy and a version-6 one would pin every ring mount to 8.
///
/// Changes in place since the rule: plan 40 R2 (`MountHandoff::refs`, the
/// kernel's lookup counts) and R3b (`HandleTableSnapshot::listing`, the
/// open directory streams and the listing hints they pin), and
/// `MountHandoff::owner` (which mount is the view's own; it replaced `foreign`), and
/// ADR-173's `OpenHandle::gave_way` and `HandleTableSnapshot::gave_way`. The first
/// `daemon --upgrade` across each is a remount.
pub const HANDOVER_VERSION: u32 = 6;

/// `daemon.lock`'s descriptor (held for the process's life; handed on).
static LOCK_FD: AtomicI32 = AtomicI32::new(-1);
/// The zombie reaper this process started (a child to wait for).
static REAPER_PID: AtomicU32 = AtomicU32::new(0);

pub fn set_lock_fd(fd: RawFd) {
    LOCK_FD.store(fd, Ordering::SeqCst);
}

pub fn set_reaper_pid(pid: u32) {
    REAPER_PID.store(pid, Ordering::SeqCst);
    static ON_STORE_FAULT: std::sync::Once = std::sync::Once::new();
    ON_STORE_FAULT.call_once(|| {
        constellation_meta::add_before_abort(|| {
            let pid = REAPER_PID.load(Ordering::SeqCst);
            crate::daemon_lock::keep_mounts_of_this_daemon(pid);
        });
    });
}

/// A daemon's handover bookkeeping.
pub struct HandoverState {
    generation: u32,
    upgrading: AtomicBool,
    last_error: Mutex<Option<String>>,
    /// A clone of the control socket's listener, to hand on.
    pub(crate) control: Mutex<Option<std::os::unix::net::UnixListener>>,
    /// The executable this image runs, as it was when it started (a
    /// package upgrade replaces the file: this path then names the new
    /// binary, `/proc/self/exe` the deleted old one).
    exe: Option<PathBuf>,
    /// Plan 37 §8: a handoff to another process (`crate::handoff_socket`).
    pub(crate) socket: crate::handoff_socket::SenderState,
}

impl HandoverState {
    pub fn new(generation: u32) -> Self {
        Self {
            generation,
            upgrading: AtomicBool::new(false),
            last_error: Mutex::new(None),
            control: Mutex::new(None),
            exe: std::env::current_exe().ok(),
            socket: Default::default(),
        }
    }

    /// This image's place in its chain of handovers.
    pub fn generation(&self) -> u32 {
        self.generation
    }

    /// Mark a handover under way; `false` when one already is.
    pub(crate) fn begin(&self) -> bool {
        !self.upgrading.swap(true, Ordering::SeqCst)
    }

    /// The handover under way failed (and nothing changed): recorded for
    /// `status`, and no longer under way.
    pub(crate) fn fail_with(&self, why: String) -> String {
        self.fail(why)
    }

    /// The handover under way ended without handing anything over
    /// (`why`, if it is worth reporting).
    pub(crate) fn finish(&self, why: Option<String>) {
        if let Some(why) = why {
            *self.last_error.lock().unwrap() = Some(why);
        }
        self.upgrading.store(false, Ordering::SeqCst);
    }

    /// A handover is under way (the daemon must not exit when its session
    /// threads end).
    pub fn in_progress(&self) -> bool {
        self.upgrading.load(Ordering::SeqCst)
    }

    pub fn status(&self) -> constellation_control::proto::types::HandoverStatus {
        constellation_control::proto::types::HandoverStatus {
            generation: self.generation,
            pid: std::process::id(),
            upgrading: self.in_progress(),
            last_error: self.last_error.lock().unwrap().clone(),
        }
    }

    fn fail(&self, why: String) -> String {
        *self.last_error.lock().unwrap() = Some(why.clone());
        self.upgrading.store(false, Ordering::SeqCst);
        why
    }
}

/// The node's settings, as the next image starts it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeHandoff {
    backend: String,
    state_dir: Option<PathBuf>,
    cache_size: u64,
    staging_budget: Option<u64>,
    fsync_s3: bool,
    /// Plan 39: `--fsync-timeout` in ms; `0` an explicit `hard`, absent
    /// no flag (`CONSTELLATION_FSYNC_TIMEOUT`, else wait until durable).
    fsync_timeout_ms: Option<u64>,
    cto_strict: bool,
    locks: Option<bool>,
    write_mode: String,
    read_only_member: bool,
    atime: String,
    /// `"admit"`/`"always"`, or absent in an older image's handoff (the
    /// resumed node then falls back to `CONSTELLATION_CACHE_VERIFY` and
    /// the default, as a fresh mount would).
    cache_verify: Option<String>,
    /// Plan 38 Z1b: `--fuse-transport` (`auto`/`dev-fuse`). The
    /// *resumed* mounts are `/dev/fuse` by construction (a ring session
    /// cannot be handed over at all, §3(e)); this is for the views added
    /// to the new image afterwards, which would otherwise lose a flag the
    /// environment did not also set.
    fuse_transport: Option<String>,
    fuse_uring_queue_depth: Option<usize>,
    pin_target: Option<constellation_engine::e2e_pin::PinTarget>,
    web_ui: u16,
}

impl NodeHandoff {
    pub fn of(
        cfg: &EngineConfig,
        web_ui: u16,
        fuse_transport: constellation_frontend_fuse::TransportConfig,
    ) -> Self {
        Self {
            backend: cfg.backend.clone(),
            state_dir: cfg.state_dir.clone(),
            cache_size: cfg.cache_size,
            staging_budget: cfg.staging_budget,
            fsync_s3: cfg.fsync_s3,
            fsync_timeout_ms: cfg
                .fsync_timeout
                .map(|t| t.map_or(0, |t| (t.as_millis() as u64).max(1))),
            cto_strict: cfg.cto_strict,
            locks: cfg.locks,
            write_mode: cfg.initial_write_mode.as_str().to_string(),
            read_only_member: cfg.read_only_member,
            atime: cfg.atime_mode.as_str().to_string(),
            cache_verify: cfg.cache_verify.map(|v| v.as_str().to_string()),
            fuse_transport: Some(fuse_transport.policy.as_str().to_string()),
            fuse_uring_queue_depth: fuse_transport.uring_queue_depth,
            pin_target: cfg.pin_target.clone(),
            web_ui,
        }
    }

    /// What the previous image's `--fuse-transport` /
    /// `--fuse-uring-queue-depth` were, as flags for
    /// `TransportConfig::resolve` to apply the environment over (the new
    /// image resolves them again, as a fresh `mount` does). An
    /// unparseable stored value is an error: it can only have come from a
    /// `--fuse-transport` this binary already accepted.
    #[allow(clippy::type_complexity)]
    fn fuse_transport_flags(
        &self,
    ) -> Result<(
        Option<constellation_frontend_fuse::TransportPolicy>,
        Option<usize>,
    )> {
        let policy = match &self.fuse_transport {
            Some(raw) => Some(
                constellation_frontend_fuse::TransportPolicy::parse(raw)
                    .with_context(|| format!("the handoff's fuse transport {raw:?}"))?,
            ),
            None => None,
        };
        Ok((policy, self.fuse_uring_queue_depth))
    }

    /// [`Self::fuse_transport_flags`] with the environment applied over it.
    fn fuse_transport(&self) -> Result<constellation_frontend_fuse::TransportConfig> {
        let (policy, depth) = self.fuse_transport_flags()?;
        constellation_frontend_fuse::TransportConfig::resolve(
            policy,
            depth,
            crate::node_runtime::profile_transport()?,
        )
        .map_err(anyhow::Error::msg)
    }

    fn engine_config(&self) -> Result<EngineConfig> {
        let mut cfg = EngineConfig::new(self.backend.clone());
        cfg.state_dir = self.state_dir.clone();
        cfg.cache_size = self.cache_size;
        cfg.staging_budget = self.staging_budget;
        cfg.fsync_s3 = self.fsync_s3;
        cfg.fsync_timeout = self
            .fsync_timeout_ms
            .map(|ms| (ms > 0).then(|| std::time::Duration::from_millis(ms)));
        cfg.cto_strict = self.cto_strict;
        cfg.locks = self.locks;
        cfg.initial_write_mode = self.write_mode.parse().map_err(anyhow::Error::msg)?;
        cfg.read_only_member = self.read_only_member;
        cfg.atime_mode = constellation_engine::atime::AtimeMode::parse(&self.atime)
            .context("the handoff's atime mode")?;
        cfg.cache_verify = match &self.cache_verify {
            Some(raw) => Some(
                constellation_fs_core::cache::CacheVerify::parse(raw)
                    .context("the handoff's cache-verify mode")?,
            ),
            None => None,
        };
        cfg.pin_target = self.pin_target.clone();
        // No terminal: an E2E filesystem's passphrase comes from the
        // environment (the preflight made sure it is there).
        cfg.passphrase = constellation_engine::PassphraseSource::Ask(Box::new(|| {
            std::env::var("CONSTELLATION_PASSPHRASE")
                .map(zeroize::Zeroizing::new)
                .context("CONSTELLATION_PASSPHRASE is not set")
        }));
        cfg.version = env!("CONSTELLATION_VERSION").to_string();
        Ok(cfg)
    }
}

/// One view, handed over.
#[derive(Debug, Serialize, Deserialize)]
pub struct MountHandoff {
    /// Its mount record in the previous image (replaced by the new one's).
    pub(crate) old_id: u64,
    pub(crate) subtree: String,
    pub(crate) mountpoint: PathBuf,
    pub(crate) fs_name: String,
    pub(crate) allow_other: bool,
    pub(crate) read_only: bool,
    pub(crate) fuse_threads: usize,
    pub(crate) fuse_fd: RawFd,
    pub(crate) init: NegotiatedInit,
    /// Which mount it is (by now another one can be at `mountpoint`), or that
    /// somebody else made it (`view.mount{PreopenedFd}`): the next image then
    /// ends the session, and `mountpoint` is only its name.
    pub(crate) owner: constellation_frontend_fuse::MountOwner,
    /// Plan 38 Z3b: the session's passthrough table, its backing ids
    /// still registered (`FuseHandoff::passthrough`).
    pub(crate) passthrough: constellation_frontend_fuse::PassthroughHandoff,
    /// Plan 40 R2: the kernel's lookup counts (`FuseHandoff::refs`).
    pub(crate) refs: constellation_frontend_fuse::RefsHandoff,
    pub(crate) view: ViewHandoff,
}

/// Everything the next image receives (JSON in a memfd).
#[derive(Debug, Serialize, Deserialize)]
pub struct DaemonHandoff {
    version: u32,
    /// The generation the receiving image serves as.
    generation: u32,
    /// The binary that wrote it (for the log).
    from_version: String,
    lock_fd: Option<RawFd>,
    control_fd: Option<RawFd>,
    reaper_pid: Option<u32>,
    /// The previous image's executable, to roll back to.
    rollback_exe_fd: Option<RawFd>,
    /// This `exec` is the rollback: never roll back again.
    is_rollback: bool,
    node: NodeHandoff,
    mounts: Vec<MountHandoff>,
}

impl DaemonHandoff {
    fn fds(&self) -> Vec<RawFd> {
        let mut fds: Vec<RawFd> = [self.lock_fd, self.control_fd, self.rollback_exe_fd]
            .into_iter()
            .flatten()
            .collect();
        fds.extend(self.mounts.iter().map(|m| m.fuse_fd));
        fds
    }
}

/// What `daemon --handover-abi` prints: what the preflight checks.
pub fn handover_abi() -> String {
    serde_json::json!({
        "handover": HANDOVER_VERSION,
        "version": env!("CONSTELLATION_VERSION"),
    })
    .to_string()
}

fn set_cloexec(fd: RawFd, on: bool) -> std::io::Result<()> {
    // SAFETY: F_GETFD/F_SETFD on a descriptor number; a bad one is EBADF.
    unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFD);
        if flags < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let flags = if on {
            flags | libc::FD_CLOEXEC
        } else {
            flags & !libc::FD_CLOEXEC
        };
        if libc::fcntl(fd, libc::F_SETFD, flags) < 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

/// A memfd (inherited across `exec`) holding `handoff`.
#[cfg(test)]
fn write_handoff(handoff: &DaemonHandoff) -> std::io::Result<RawFd> {
    write_memfd(&serde_json::to_vec(handoff).map_err(std::io::Error::other)?)
}

/// A memfd (inherited across `exec`) holding `body`.
fn write_memfd(body: &[u8]) -> std::io::Result<RawFd> {
    write_memfd_named(c"constellation-handoff", 0, body)
}

/// The log tail's memfd ([`LOG_TAIL_FD_ENV`]): close-on-exec until
/// [`ExecLog::finish`] lifts it, right before the `exec`, so that no child
/// another thread spawns meanwhile inherits it.
fn write_tail_memfd(body: &[u8]) -> std::io::Result<RawFd> {
    write_memfd_named(c"constellation-log-tail", MFD_CLOEXEC, body)
}

/// `MFD_CLOEXEC` (the constant is Linux-only in `libc`; this module
/// type-checks elsewhere).
const MFD_CLOEXEC: libc::c_uint = 1;

fn write_memfd_named(
    name: &std::ffi::CStr,
    flags: libc::c_uint,
    body: &[u8],
) -> std::io::Result<RawFd> {
    let fd = memfd(name, flags)?;
    // SAFETY: a descriptor we just created and own.
    let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
    file.write_all(body)?;
    file.flush()?;
    Ok(file.into_raw_fd())
}

#[cfg(target_os = "linux")]
fn memfd(name: &std::ffi::CStr, flags: libc::c_uint) -> std::io::Result<RawFd> {
    // SAFETY: a NUL-terminated name; the handoff's flags are none (no
    // close-on-exec: the next image reads it).
    let fd = unsafe { libc::memfd_create(name.as_ptr(), flags) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(fd)
}

/// In-place upgrade is Linux-only (`upgrade` refuses elsewhere); other
/// hosts only type-check this module.
#[cfg(not(target_os = "linux"))]
fn memfd(_name: &std::ffi::CStr, _flags: libc::c_uint) -> std::io::Result<RawFd> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "in-place upgrade is Linux-only",
    ))
}

#[cfg(test)]
fn read_handoff(fd: RawFd) -> Result<DaemonHandoff> {
    parse_handoff(&read_handoff_text(fd)?)
}

/// The handoff's text, from the memfd the previous image passed (closed).
fn read_handoff_text(fd: RawFd) -> Result<String> {
    // SAFETY: the descriptor the previous image passed us, ours now.
    let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
    file.rewind().context("the handoff memfd")?;
    let mut text = String::new();
    file.read_to_string(&mut text)
        .context("reading the handoff")?;
    Ok(text)
}

fn parse_handoff(text: &str) -> Result<DaemonHandoff> {
    let handoff: DaemonHandoff = serde_json::from_str(text).context("parsing the handoff")?;
    if handoff.version != HANDOVER_VERSION {
        bail!(
            "handoff version {} (this binary speaks {HANDOVER_VERSION})",
            handoff.version
        );
    }
    Ok(handoff)
}

/// `exec` `binary` (argv[0] `constellation`) with the handoff; returns
/// only on failure.
fn exec_with(binary: &Path, handoff: &DaemonHandoff) -> std::io::Error {
    for fd in handoff.fds() {
        if let Err(e) = set_cloexec(fd, false) {
            return e;
        }
    }
    match serde_json::to_vec(handoff) {
        Ok(body) => exec_body(binary, &body),
        Err(e) => std::io::Error::other(e),
    }
}

/// How long the old image waits for its log to reach the sink before it
/// freezes the writer for the `exec`. The handover's gap is application-visible
/// latency. With the lossless carry (plan 44 W6) the wait no longer protects
/// any line: what the sink has not taken goes to the new image whatever this
/// is. It only lets a healthy sink catch up (a few milliseconds), so that the
/// `exec'ing` line is in the file and the chunk in doubt, which the new image
/// may write a second time, is rarer. A stalled sink will not take it in 200 ms
/// either, so the wait is short.
const EXEC_LOG_FLUSH: Duration = Duration::from_millis(20);

/// How long an upgrade waits, before it detaches the views, for the log to
/// reach its sink (see [`drain_log_before_detach`]).
const UPGRADE_LOG_DRAIN: Duration = Duration::from_secs(2);

/// Give the log `drain` (bounded to [`UPGRADE_LOG_DRAIN`]) before the views
/// are detached: the application-visible gap does not include it.
fn drain_log_before_detach(drain: impl FnOnce(Duration) -> crate::log_buffer::Flush) {
    let _ = drain(UPGRADE_LOG_DRAIN);
}

/// Set by [`before_exec`] on the new image's environment when the log could
/// not be handed over ([`LOG_TAIL_FD_ENV`]: no memfd): how many log lines the
/// old image's writer had not written. The new image counts them as dropped
/// (`resume_main`) and warns once.
const UNWRITTEN_AT_EXEC_ENV: &str = "CONSTELLATION_LOG_UNWRITTEN_AT_EXEC";

/// Set by [`before_exec`] on the new image's environment, as `<fd>:<pid>`:
/// the number of an inherited memfd holding the log the old image had not written
/// ([`crate::log_buffer::ExecTail`]). The new image reads it right after it
/// starts its writer, closes it, and writes those lines first, in order
/// (plan 44 W6). Not in the handoff: that format is not touched by plan 44.
/// An `exec` keeps the pid, so the image that finds its own pid there is the
/// one it was meant for: a child process that inherited the variable ignores it
/// (this crate does not change its environment, `clippy.toml`).
const LOG_TAIL_FD_ENV: &str = "CONSTELLATION_LOG_TAIL_FD";

/// What [`before_exec`] left in place: the writer is frozen, and the log's
/// tail is in a memfd when there was anything to carry. [`ExecLog::finish`]
/// brings the memfd up to date just before the `exec`; [`ExecLog::abort`]
/// undoes everything when the `exec` did not happen.
#[must_use]
struct ExecLog {
    tail_fd: Option<RawFd>,
    frozen: bool,
    /// What the freeze copied, and how many bytes of the memfd it took.
    sent: crate::log_buffer::ExecTail,
    end: u64,
    /// Lines the new image was told (not carried) are lost.
    told: u64,
    store: fn(&[u8]) -> std::io::Result<RawFd>,
}

impl ExecLog {
    /// The `exec` failed: the lines are still ours. Close the memfd and let
    /// the writer go on (`unfreeze`).
    fn abort(self, unfreeze: impl FnOnce()) {
        if let Some(fd) = self.tail_fd {
            // SAFETY: the descriptor `before_exec` created; the exec did not
            // happen, so nothing else holds it.
            drop(unsafe { OwnedFd::from_raw_fd(fd) });
        }
        if self.frozen {
            unfreeze();
        }
    }

    /// The last step before the `exec`, in the thread that makes it: other
    /// threads kept logging since the freeze, and the `exec` throws their
    /// lines away. `update` returns what the log took in since
    /// ([`crate::log_buffer::LogBuffer::exec_tail_update`]): those lines are
    /// appended to the memfd (one is made when the freeze found nothing to
    /// carry) and its header, the counters included, is rewritten; those that
    /// do not fit its bound are counted lost in it. Where that fails the new
    /// image is told how many were lost ([`UNWRITTEN_AT_EXEC_ENV`]). Then the
    /// memfd stops being close-on-exec. Only a line logged after this is
    /// lost, and nothing counts it: the few microseconds of the `exec` itself.
    fn finish(
        &mut self,
        command: &mut std::process::Command,
        update: impl FnOnce(&crate::log_buffer::ExecTail) -> crate::log_buffer::ExecTail,
    ) {
        if !self.frozen {
            return;
        }
        let update = update(&self.sent);
        let late = update.lines.len() as u64 + update.lost - self.sent.lost;
        match self.tail_fd {
            Some(fd) => {
                if patch_log_tail(fd, self.end, &self.sent, &update).is_err() && late > 0 {
                    command.env(UNWRITTEN_AT_EXEC_ENV, (self.told + late).to_string());
                }
            }
            None if late > 0 => match (self.store)(&update.encode()) {
                Ok(fd) => {
                    command.env(LOG_TAIL_FD_ENV, format!("{fd}:{}", std::process::id()));
                    self.tail_fd = Some(fd);
                }
                Err(_) => {
                    command.env(UNWRITTEN_AT_EXEC_ENV, (self.told + late).to_string());
                }
            },
            None => {}
        }
        if let Some(fd) = self.tail_fd {
            // Now, and not at its creation: see `write_tail_memfd`.
            let _ = set_cloexec(fd, false);
        }
    }
}

/// Append what the log took in since the freeze to the memfd (`end` bytes are
/// in it) and rewrite its header.
fn patch_log_tail(
    fd: RawFd,
    end: u64,
    sent: &crate::log_buffer::ExecTail,
    update: &crate::log_buffer::ExecTail,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    // SAFETY: the memfd `before_exec` made; not closed here.
    let file = std::mem::ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(fd) });
    if !update.lines.is_empty() {
        file.write_all_at(&update.encode_lines(), end)?;
    }
    let header = update.encode_header(sent.lines.len() + update.lines.len());
    file.write_all_at(&header, 0)
}

/// Right before an `exec`: give the log `flush` (bounded to
/// [`EXEC_LOG_FLUSH`]) to reach its sink, so the line that says what is
/// being done is in the file before the image is replaced. What is still
/// unwritten then is **handed to the new image** (plan 44 W6): the writer is
/// frozen (`freeze`: it takes nothing more, the chunk it is writing is in
/// doubt), the lines are copied into a memfd by `store` (not in a `pre_exec`
/// closure: nothing there may allocate), and the memfd's number goes into the
/// new image's environment. Where that cannot be done (`store` fails: no
/// memfd) the new image is told only how many lines are lost
/// ([`UNWRITTEN_AT_EXEC_ENV`]) and counts them as dropped. The tail is at most
/// the old queue's byte bound, so is the memfd. The writer is frozen even when
/// the sink kept up: lines other threads log up to the `exec` are carried too
/// ([`ExecLog::finish`]).
fn before_exec(
    command: &mut std::process::Command,
    flush: impl FnOnce(Duration) -> crate::log_buffer::Flush,
    freeze: impl FnOnce() -> crate::log_buffer::ExecTail,
    store: fn(&[u8]) -> std::io::Result<RawFd>,
) -> ExecLog {
    let _ = flush(EXEC_LOG_FLUSH);
    // This process's own environment may carry the previous image's.
    command.env_remove(UNWRITTEN_AT_EXEC_ENV);
    command.env_remove(LOG_TAIL_FD_ENV);
    let sent = freeze();
    let mut log = ExecLog {
        tail_fd: None,
        frozen: true,
        end: 0,
        told: 0,
        store,
        sent,
    };
    if log.sent.lines.is_empty() && log.sent.lost == 0 {
        return log;
    }
    let encoded = log.sent.encode();
    match store(&encoded) {
        Ok(fd) => {
            command.env(LOG_TAIL_FD_ENV, format!("{fd}:{}", std::process::id()));
            log.tail_fd = Some(fd);
            log.end = encoded.len() as u64;
        }
        Err(_) => {
            log.told = log.sent.lines.len() as u64 + log.sent.lost;
            command.env(UNWRITTEN_AT_EXEC_ENV, log.told.to_string());
        }
    }
    log
}

/// `resume_main`'s side of [`before_exec`] when the log could not be handed
/// over.
fn note_unwritten_at_previous_exec(value: Option<&str>) {
    let Some(lines) = value.and_then(|v| v.parse::<u64>().ok()).filter(|n| *n > 0) else {
        return;
    };
    // Counted as dropped (status, /metrics) with a summary line, where the log
    // checks look; the warning says what the number is.
    crate::log_buffer::note_unwritten_at_exec(lines);
    tracing::warn!(
        lines,
        "the previous image's log writer could not hand its log over at its exec: {lines} line(s) \
         unwritten (its log sink was stalled); counted as dropped. The count is taken when it \
         stopped waiting: lines it logged afterwards are not in it, and its last write may have \
         taken some"
    );
}

/// The log tail an inherited memfd holds, and the descriptor closed. `Err`:
/// the lines to count as lost: the header's, when it parses, else one. A
/// descriptor that is not a memfd is left alone (a stale variable and a reused
/// pid must not make this image read, block on or close somebody else's).
fn read_log_tail(fd: RawFd) -> Result<crate::log_buffer::ExecTail, u64> {
    let is_memfd = std::fs::read_link(format!("/proc/self/fd/{fd}")).is_ok_and(|target| {
        // (`/memfd:<name> (deleted)`)
        target
            .to_string_lossy()
            .trim_start_matches('/')
            .starts_with("memfd:")
    });
    if !is_memfd {
        return Err(1);
    }
    // SAFETY: a memfd the previous image passed us, ours now.
    let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
    let mut bytes = Vec::new();
    if file.rewind().is_err() || file.read_to_end(&mut bytes).is_err() {
        return Err(1);
    }
    crate::log_buffer::ExecTail::decode(&bytes).ok_or_else(|| {
        crate::log_buffer::ExecTail::lines_in_header(&bytes)
            .unwrap_or(1)
            .max(1)
    })
}

/// The descriptor [`LOG_TAIL_FD_ENV`] names for the process `pid`, if it is for
/// it.
fn parse_log_tail_env(value: &str, pid: u32) -> Option<RawFd> {
    let (fd, for_pid) = value.split_once(':')?;
    (for_pid.parse::<u32>().ok()? == pid).then(|| fd.parse().ok())?
}

/// The new image's side of the handed-over log (see [`LOG_TAIL_FD_ENV`]): to
/// be called right after its writer starts, before it logs a line, so that
/// the old image's lines are the first in the sink.
pub(crate) fn adopt_log_tail_from_env() {
    // `start_daemon_logging` runs more than once on some paths (the resumed
    // daemon starts its writer in `main`, then again in `resume_main`): the
    // memfd is read once, and its number may be somebody else's by the second
    // call.
    static ADOPTED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if ADOPTED.swap(true, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    let Some(fd) = std::env::var(LOG_TAIL_FD_ENV)
        .ok()
        .and_then(|v| parse_log_tail_env(&v, std::process::id()))
    else {
        return;
    };
    if fd <= 2 {
        return;
    }
    // Not inherited by what this image spawns while it is still being read.
    // SAFETY: `fcntl` on a descriptor of ours.
    unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) };
    match read_log_tail(fd) {
        Ok(tail) => crate::log_buffer::adopt_process_exec_tail(tail),
        Err(lines) => {
            // Counted as dropped (status, /metrics, a summary line), where the
            // log checks look.
            crate::log_buffer::note_unwritten_at_exec(lines);
            tracing::warn!(
                lines,
                "the log handed over by the previous image could not be read; its {lines} \
                 line(s) are counted as dropped"
            );
        }
    }
}

/// `exec` `binary` with `body` as its handoff, every descriptor it names
/// already inheritable; returns only on failure.
fn exec_body(binary: &Path, body: &[u8]) -> std::io::Error {
    let memfd = match write_memfd(body) {
        Ok(fd) => fd,
        Err(e) => return e,
    };
    let mut command = std::process::Command::new(binary);
    command
        .arg0("constellation")
        .args(["daemon", "--resume-from", &memfd.to_string()]);
    let err = exec_with_log(command, || {});
    // SAFETY: ours; the exec did not happen.
    drop(unsafe { OwnedFd::from_raw_fd(memfd) });
    err
}

/// `exec` `command` with the log handed over (see [`before_exec`] and
/// [`ExecLog::finish`]); `after_freeze` runs between the two (a test's other
/// thread logs there). Returns only on failure, the log released again.
fn exec_with_log(
    mut command: std::process::Command,
    after_freeze: impl FnOnce(),
) -> std::io::Error {
    // Plan 42 §5.4: not while the kernel-fix probe holds a reply of its own
    // mount (on a fixed kernel a thread of ours is in `D` until it is
    // released, and the exec would wait for that thread forever). Its own
    // waits end within seconds; past the bound the exec goes ahead.
    if !constellation_frontend_fuse::kernel_fixes::wait_probe_done(std::time::Duration::from_secs(
        15,
    )) {
        tracing::warn!("the FUSE kernel probe is still running; exec anyway");
    }
    let mut log = before_exec(
        &mut command,
        crate::log_buffer::flush_process,
        crate::log_buffer::freeze_process_for_exec,
        write_tail_memfd,
    );
    after_freeze();
    log.finish(&mut command, crate::log_buffer::exec_tail_update_process);
    let err = command.exec();
    log.abort(crate::log_buffer::unfreeze_process);
    err
}

/// The previous image's executable, if the handoff carries it: `exec` it
/// with the handoff marked as a rollback. Never returns; exits when even
/// that fails (the mounts then end as with a crash).
fn roll_back(mut handoff: DaemonHandoff, why: &str) -> ! {
    match handoff.rollback_exe_fd.filter(|_| !handoff.is_rollback) {
        Some(fd) => {
            tracing::error!(why, "handover failed; rolling back to the previous binary");
            handoff.is_rollback = true;
            let exe = PathBuf::from(format!("/proc/self/fd/{fd}"));
            let err = exec_with(&exe, &handoff);
            tracing::error!(error = %err, "the rollback exec failed; exiting (the mounts end)");
        }
        None => tracing::error!(why, "handover failed and cannot roll back; exiting"),
    }
    std::process::exit(1)
}

/// A handoff this image cannot read goes back to the image that wrote it.
///
/// The handoff's shape changes in place, with no version bump
/// ([`HANDOVER_VERSION`]), so an upgrade across such a change passes the
/// `--handover-abi` preflight and reaches an image that cannot parse what
/// the previous one sent (plan 40 R2's `MountHandoff::refs` was the first
/// change to be checked this way: the new image exited, its descriptors
/// closed, and every view on the node ended with `ENOTCONN` for the
/// processes using it). Nothing has been touched yet here: every
/// descriptor the handoff names is still inheritable, so the previous
/// executable (`rollback_exe_fd`) resumes the views from the very same
/// text — its own format — marked as the rollback (`is_rollback`). Those
/// two fields are read from the raw JSON, and so are the part of the
/// handoff no change may move. Never returns.
fn roll_back_unread(text: &str, why: &str) -> ! {
    match unread_rollback(text) {
        Ok((fd, body)) => {
            tracing::error!(
                why,
                "this image cannot read the handoff the previous one wrote; rolling back to it"
            );
            let err = exec_body(&PathBuf::from(format!("/proc/self/fd/{fd}")), &body);
            tracing::error!(error = %err, "the rollback exec failed; exiting (the mounts end)");
        }
        Err(cannot) => {
            tracing::error!(
                why,
                cannot,
                "cannot read the handoff and cannot roll back; exiting"
            )
        }
    }
    std::process::exit(1)
}

/// [`roll_back_unread`]'s target: the previous executable's descriptor
/// and the handoff to give it, the same text marked as the rollback.
fn unread_rollback(text: &str) -> Result<(RawFd, Vec<u8>), String> {
    let mut raw: serde_json::Value =
        serde_json::from_str(text).map_err(|e| format!("the handoff is not JSON: {e}"))?;
    if raw
        .get("is_rollback")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(true)
    {
        return Err("it is a rollback already".into());
    }
    let fd = raw
        .get("rollback_exe_fd")
        .and_then(serde_json::Value::as_i64)
        .and_then(|fd| RawFd::try_from(fd).ok())
        .ok_or("it names no previous executable")?;
    raw["is_rollback"] = serde_json::Value::Bool(true);
    let body = serde_json::to_vec(&raw).map_err(|e| e.to_string())?;
    Ok((fd, body))
}

/// Run `binary --handover-abi` (bounded) and check it speaks this
/// handover.
fn preflight(binary: &Path) -> Result<(), String> {
    preflight_within(binary, Duration::from_secs(30))
}

/// What `binary` may print before the preflight stops caring: the last 64
/// KiB are kept (the answer is a line of JSON), the rest is read and
/// dropped so that no output, however long, blocks the binary.
const PREFLIGHT_KEEP: usize = 64 << 10;

fn preflight_within(binary: &Path, within: Duration) -> Result<(), String> {
    let child = std::process::Command::new(binary)
        .args(["daemon", "--handover-abi"])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| format!("{} does not run: {e}", binary.display()))?;
    // The binary is whatever the operator named: its stdout is read while
    // it runs. Reading it only after the exit hung a binary that printed
    // more than a pipe holds (64 KiB, or 8 KiB on a host with many pipes)
    // until the deadline, and reported it as not answering.
    let done = constellation_platform::drain::DrainedChild::with_keep(child, PREFLIGHT_KEEP)
        .finish(within)
        .map_err(|e| format!("{} --handover-abi: {e}", binary.display()))?;
    if done.timed_out {
        return Err(format!(
            "{} --handover-abi did not answer",
            binary.display()
        ));
    }
    let out = String::from_utf8_lossy(&done.output.stdout).into_owned();
    let abi: serde_json::Value = serde_json::from_str(out.trim()).map_err(|_| {
        format!(
            "{} does not support in-place upgrades (no --handover-abi)",
            binary.display()
        )
    })?;
    match abi.get("handover").and_then(|v| v.as_u64()) {
        Some(v) if v == u64::from(HANDOVER_VERSION) => Ok(()),
        other => Err(format!(
            "{} speaks handover version {other:?}, this daemon {HANDOVER_VERSION}",
            binary.display()
        )),
    }
}

/// One mounted view, as the upgrade handles it.
pub(crate) struct Target {
    pub(crate) id: MountId,
    pub(crate) info: SessionInfoParts,
    pub(crate) control: constellation_frontend_fuse::SessionControl,
    pub(crate) view: Arc<constellation_engine::View>,
}

#[derive(Clone)]
pub(crate) struct SessionInfoParts {
    pub(crate) subtree: String,
    pub(crate) mountpoint: PathBuf,
    pub(crate) fs_name: String,
    pub(crate) allow_other: bool,
    pub(crate) read_only: bool,
    pub(crate) fuse_threads: usize,
    pub(crate) sink: constellation_frontend_fuse::FuseNotifySink,
    pub(crate) caps: constellation_vfs::FrontendCaps,
    pub(crate) qos: constellation_engine::ViewQos,
    pub(crate) confine_links: bool,
}

impl SessionInfoParts {
    fn info(&self) -> SessionInfo {
        SessionInfo {
            subtree: self.subtree.clone(),
            mountpoint: self.mountpoint.clone(),
            fs_name: self.fs_name.clone(),
            allow_other: self.allow_other,
            read_only: self.read_only,
            fuse_threads: self.fuse_threads,
            sink: self.sink.clone(),
            caps: self.caps.clone(),
            qos: self.qos,
            confine_links: self.confine_links,
        }
    }

    fn options(&self, cfg: constellation_frontend_fuse::TransportConfig) -> MountOptions {
        // These options only ever resume a detached session
        // (`resume_in_place`).
        handover_options(
            self.fs_name.clone(),
            self.fuse_threads,
            self.allow_other,
            self.read_only,
            cfg,
        )
    }
}

pub(crate) type Detached = (
    Target,
    constellation_frontend_fuse::SessionHandoff<Result<ViewHandoff>>,
);

/// `node.handoff` (`HandoffTarget::Exec`): steps 1-3 of the module doc here; 4-5 on a thread
/// of their own once this answers.
pub fn upgrade(node: &Arc<NodeRuntime>, binary: Option<&Path>) -> Result<String, String> {
    if !cfg!(target_os = "linux") {
        return Err("in-place upgrade is Linux-only".into());
    }
    let state = &node.handover;
    if state.upgrading.swap(true, Ordering::SeqCst) {
        return Err("a handover is already under way".into());
    }
    let binary = match binary.map(Path::to_path_buf).or_else(|| state.exe.clone()) {
        Some(binary) => binary,
        None => return Err(state.fail("the daemon's executable is unknown".into())),
    };
    // The views are still served: let a stalled sink's backlog drain now, so
    // the short flush right before the `exec` (`EXEC_LOG_FLUSH`), inside the
    // application-visible gap, has only what is logged from here on to wait
    // for. Bounded, and not on a serving thread; before the floor wait below,
    // which must be the last wait before the detach (a gate or floor that
    // began during this drain is then waited out too).
    drain_log_before_detach(crate::log_buffer::drain_process);
    // After every refusal that needs no space.
    if let Err(why) = check(node, &binary).and_then(|_| flush_store(node)) {
        return Err(state.fail(why));
    }
    // Plan 43 C7-H2: the drain that follows releases the lease, which a
    // node inside its takeover gate or floor holds back until they end. The
    // wait is here, before the sessions detach: the views keep serving
    // through it, and only the short drain stalls the applications.
    wait_out_takeover_floor(node);
    let detached = match prepare(node, &binary) {
        Ok(detached) => detached,
        Err(why) => return Err(state.fail(why)),
    };
    let views = detached.len();
    let next = state.generation + 1;
    let message = format!(
        "handing {views} view(s) over to {} (generation {next}, pid {})",
        binary.display(),
        std::process::id()
    );
    let handing = node.clone();
    let spawned = std::thread::Builder::new()
        .name("handover".into())
        .spawn(move || hand_over(handing, binary, detached));
    if let Err(e) = spawned {
        // The detached sessions went with the closure: they end (and the
        // mounts with them) when it drops. Nothing else can be done.
        return Err(state.fail(format!("could not start the handover thread: {e}")));
    }
    tracing::info!("{message}");
    Ok(message)
}

/// Makes sure that the next image can open the metadata store: it writes what the
/// journals hold into tables first, and when that fails the mounts are gone.
fn flush_store(node: &NodeRuntime) -> Result<(), String> {
    node.engine().meta().flush_before_upgrade(free_space(node)?)
}

fn free_space(node: &NodeRuntime) -> Result<u64, String> {
    let dir = node.engine().state_dir();
    crate::control::free_bytes(dir).map_err(|e| format!("{}: {e}", dir.display()))
}

/// How long a fast takeover's pending gate is waited for before the upgrade
/// goes on (the floor is always waited out: it is bounded and ends on its
/// own; a release inside it is what the wait prevents). The same bound as
/// the authority core's flush.
const GATE_WAIT: std::time::Duration = std::time::Duration::from_secs(40);

/// Wait, with the views serving, until releasing the lease would no longer
/// be held back: no fast takeover's gate pending, the takeover floor past
/// (plan 43 C7-H2). Returns at once on a node that holds no such tenure.
fn wait_out_takeover_floor(node: &Arc<NodeRuntime>) {
    use constellation_engine::lease::ReleaseHold;
    let started = std::time::Instant::now();
    let mut announced = false;
    loop {
        let hold = node.engine().lease().release_hold();
        let step = match hold {
            None => return,
            Some(ReleaseHold::Gate) if started.elapsed() >= GATE_WAIT => {
                tracing::warn!(
                    "the takeover gate stayed pending for {GATE_WAIT:?}; handing over anyway"
                );
                return;
            }
            Some(ReleaseHold::Gate) => std::time::Duration::from_millis(100),
            Some(ReleaseHold::Floor(left)) => left.min(std::time::Duration::from_millis(250)),
        };
        if !announced {
            announced = true;
            tracing::info!(
                ?hold,
                "the upgrade waits for the takeover gate and floor before it hands over: the \
                 views keep serving"
            );
        }
        std::thread::sleep(step);
    }
}

/// Steps 1-2: preflight, then detach every view (undoing on failure).
fn prepare(node: &Arc<NodeRuntime>, binary: &Path) -> Result<Vec<Detached>, String> {
    let targets = check(node, binary)?;
    // Again: rows have come, and space may have gone, since `flush_store`.
    node.engine().meta().room_for_upgrade(free_space(node)?)?;
    detach_targets(node, targets, None)
}

/// The views to hand over to `binary`, or why that is refused.
fn check(node: &Arc<NodeRuntime>, binary: &Path) -> Result<Vec<Target>, String> {
    preflight(binary)?;
    let engine = node.engine();
    if engine.fsmeta().e2e && std::env::var_os("CONSTELLATION_PASSPHRASE").is_none() {
        return Err(
            "an E2E filesystem's daemon can be upgraded only with CONSTELLATION_PASSPHRASE \
                    in its environment (the new image unlocks the keyring again)"
                .into(),
        );
    }
    let targets = targets(node, &[])?;
    check_targets(&targets, "upgrade")?;
    Ok(targets)
}

/// The mounted views to hand over: `ids`, or every one when empty.
pub(crate) fn targets(node: &Arc<NodeRuntime>, ids: &[u64]) -> Result<Vec<Target>, String> {
    let mounts = node.mounts.lock().unwrap();
    if let Some(missing) = ids
        .iter()
        .find(|id| !mounts.keys().any(|m| m.as_u64() == **id))
    {
        return Err(format!("no view {missing} is mounted"));
    }
    let targets: Vec<Target> = mounts
        .iter()
        .filter(|(id, _)| ids.is_empty() || ids.contains(&id.as_u64()))
        .map(|(id, m)| Target {
            id: *id,
            info: SessionInfoParts {
                subtree: m.subtree.clone(),
                mountpoint: m.mountpoint.clone(),
                fs_name: m.fs_name.clone(),
                allow_other: m.allow_other,
                read_only: m.read_only,
                fuse_threads: m.fuse_threads,
                sink: m.sink.clone(),
                caps: m.caps.clone(),
                qos: m.qos,
                confine_links: m.confine_links,
            },
            control: m.control.clone(),
            view: m.view.clone(),
        })
        .collect();
    if targets.is_empty() {
        return Err("no view is mounted".into());
    }
    Ok(targets)
}

/// What refuses a handover of `targets` before anything is detached: a
/// session served over a ring, a cluster lock, a blocking lock wait.
/// `what` names the handover in the refusal.
pub(crate) fn check_targets(targets: &[Target], what: &str) -> Result<(), String> {
    // Plan 38 §3(e): a session served over a ring can be handed over
    // **never**, not "once something is released" -- so it is refused
    // here, by name, before anything is detached, rather than as a
    // `detach` failure part way through a multi-view handover (which
    // would resume the views already detached in place for nothing).
    // `SessionControl::detach` refuses it too; this is the preflight that
    // tells the operator which mount and what to do about it.
    let ring: Vec<String> = targets
        .iter()
        .filter(|t| !t.control.transport().is_dev_fuse())
        .map(|t| {
            format!(
                "{} (served over {})",
                t.info.mountpoint.display(),
                t.control.transport()
            )
        })
        .collect();
    if !ring.is_empty() {
        return Err(format!(
            "refusing the {what}: a FUSE session served over io_uring cannot be handed to \
             another process image, on any kernel through 7.3 (plan 38 §3(e)) -- unmount and \
             remount these views, or mount them with --fuse-transport dev-fuse to keep them \
             upgradable in place: {}",
            ring.join("; ")
        ));
    }
    let mut blockers = Vec::new();
    for t in targets {
        for b in t.view.handover_blockers() {
            blockers.push(format!("{}: {b}", t.info.mountpoint.display()));
        }
        let waits = t.control.deferred_replies();
        if waits > 0 {
            blockers.push(format!(
                "{}: {waits} blocking lock wait(s) in flight",
                t.info.mountpoint.display()
            ));
        }
    }
    if !blockers.is_empty() {
        return Err(format!(
            "refusing the {what} (retry once these are released): {}",
            blockers.join("; ")
        ));
    }
    Ok(())
}

/// How many views [`detach_targets`] detaches at once.
const DETACH_PARALLEL: usize = 8;

/// Detach every target (its session stops reading, drains — bounded by
/// `drain`, else the session's own default — publishes and exports); on
/// any failure the ones already detached are resumed in place and nothing
/// is handed over.
///
/// The views are detached concurrently ([`DETACH_PARALLEL`] at a time):
/// each one's session, drain, barrier and export are its own, so a view's
/// callers wait for its own drain and publication, not for every other
/// view's as well (with N views, serially, the first view stopped would
/// wait for all N). Every view stopped is still served again only once
/// all have been tried, and only on a failure.
pub(crate) fn detach_targets(
    node: &Arc<NodeRuntime>,
    targets: Vec<Target>,
    drain: Option<Duration>,
) -> Result<Vec<Detached>, String> {
    let engine = node.engine();
    let mut results = Vec::with_capacity(targets.len());
    let mut targets = targets.into_iter().peekable();
    while targets.peek().is_some() {
        let batch: Vec<Target> = targets.by_ref().take(DETACH_PARALLEL).collect();
        let detach = |t: Target| {
            let view = t.view.clone();
            let result = t.control.detach_within(drain, || engine.export_view(&view));
            (t, result)
        };
        if batch.len() == 1 {
            results.extend(batch.into_iter().map(detach));
            continue;
        }
        std::thread::scope(|scope| {
            let running: Vec<_> = batch
                .into_iter()
                .map(|t| scope.spawn(|| detach(t)))
                .collect();
            for handle in running {
                results.push(handle.join().expect("a detach thread panicked"));
            }
        });
    }
    let mut done: Vec<Detached> = Vec::new();
    let mut failure = None;
    for (t, result) in results {
        match result {
            Ok(handoff) if handoff.view.is_ok() => done.push((t, handoff)),
            other => {
                // Whether or not the export ran: nothing is handed over, so
                // the lock table it may have sealed is open again.
                t.view.handover_abandoned();
                let why = match &other {
                    Err(e) => e.to_string(),
                    Ok(h) => format!("{:#}", h.view.as_ref().expect_err("an export error")),
                };
                failure.get_or_insert(format!("detaching a view failed: {why}"));
                if let Ok(handoff) = other {
                    done.push((t, handoff));
                }
            }
        }
    }
    if let Some(why) = failure {
        for (t, handoff) in done {
            resume_in_place(node, t, handoff.fuse);
        }
        return Err(why);
    }
    Ok(done)
}

/// Serve a detached session again in this image (an abandoned upgrade).
pub(crate) fn resume_in_place(node: &Arc<NodeRuntime>, t: Target, fuse: FuseHandoff) {
    let mountpoint = t.info.mountpoint.clone();
    // The export sealed the lock table: this process serves locks again.
    t.view.handover_abandoned();
    match FuseSession::resume(
        fuse,
        t.view.clone(),
        &t.info.options(node.fuse_transport),
        t.info.caps.clone(),
        Some(&t.info.sink),
    ) {
        Ok(session) => {
            node.serve_session(session, t.view, t.info.info());
        }
        Err(e) => tracing::error!(
            ?mountpoint,
            error = %e,
            id = t.id.as_u64(),
            "could not resume a detached view in place; the mount ends"
        ),
    }
}

/// Steps 4-5 (never returns when the `exec` happens).
fn hand_over(node: Arc<NodeRuntime>, binary: PathBuf, detached: Vec<Detached>) {
    let engine = node.engine().clone();
    for (t, _) in &detached {
        engine.close_view_for_handover(&t.view);
    }
    if let Err(e) = engine.shutdown_for_handover() {
        // The journal and pending rows stay in the state dir; the next
        // image ships them (as a remount would).
        tracing::warn!(error = %format!("{e:#}"), "the pre-handover drain left work for the next image");
    }
    let mut mounts = Vec::new();
    // Kept until the `exec`: a view's passthrough pins keep the chunks the
    // kernel serves handed-over handles from un-evictable (plan 38 Z3b),
    // and the next image re-pins them from the snapshot.
    let mut views = Vec::new();
    for (t, handoff) in detached {
        views.push(t.view.clone());
        let view = match handoff.view {
            Ok(view) => view,
            Err(_) => unreachable!("prepare keeps only exported views"),
        };
        mounts.push(MountHandoff {
            old_id: t.id.as_u64(),
            subtree: t.info.subtree,
            mountpoint: t.info.mountpoint,
            fs_name: t.info.fs_name,
            allow_other: t.info.allow_other,
            read_only: t.info.read_only,
            fuse_threads: t.info.fuse_threads,
            owner: handoff.fuse.owner,
            fuse_fd: handoff.fuse.fuse_fd.into_raw_fd(),
            init: handoff.fuse.init,
            passthrough: handoff.fuse.passthrough,
            refs: handoff.fuse.refs,
            view,
        });
    }
    let control_fd = node
        .handover
        .control
        .lock()
        .unwrap()
        .take()
        .map(IntoRawFd::into_raw_fd);
    let rollback_exe_fd = std::fs::File::open("/proc/self/exe")
        .ok()
        .map(IntoRawFd::into_raw_fd);
    let lock_fd = Some(LOCK_FD.load(Ordering::SeqCst)).filter(|fd| *fd >= 0);
    let reaper_pid = Some(REAPER_PID.load(Ordering::SeqCst)).filter(|p| *p != 0);
    let handoff = DaemonHandoff {
        version: HANDOVER_VERSION,
        generation: node.handover.generation + 1,
        from_version: env!("CONSTELLATION_VERSION").to_string(),
        lock_fd,
        control_fd,
        reaper_pid,
        rollback_exe_fd,
        is_rollback: false,
        node: node.handoff_config.clone(),
        mounts,
    };
    tracing::info!(binary = %binary.display(), views = handoff.mounts.len(), "exec'ing the new binary");
    let err = exec_with(&binary, &handoff);
    roll_back(handoff, &format!("exec {}: {err}", binary.display()));
}

/// `constellation daemon --resume-from <fd>`: step 6 of the module doc.
pub fn resume_main(
    handoff_fd: RawFd,
    threads: crate::parallelism::ThreadPlan,
    log_buffer: crate::log_buffer::LogBuffer,
) -> Result<()> {
    crate::start_daemon_logging(&log_buffer);
    note_unwritten_at_previous_exec(std::env::var(UNWRITTEN_AT_EXEC_ENV).ok().as_deref());
    let text = read_handoff_text(handoff_fd)?;
    let handoff = match parse_handoff(&text) {
        Ok(handoff) => handoff,
        Err(e) => roll_back_unread(&text, &format!("{e:#}")),
    };
    drop(text);
    for fd in handoff.fds() {
        let _ = set_cloexec(fd, true);
    }
    if let Some(fd) = handoff.lock_fd {
        set_lock_fd(fd);
    }
    if let Some(pid) = handoff.reaper_pid {
        set_reaper_pid(pid);
        // The previous image's waiter for its child went with it.
        let _ = std::thread::Builder::new()
            .name("reaper-wait".into())
            .spawn(move || {
                let mut status = 0;
                // SAFETY: waiting for our own child.
                unsafe { libc::waitpid(pid as libc::pid_t, &mut status, 0) };
            });
    }
    tracing::info!(
        generation = handoff.generation,
        from = %handoff.from_version,
        rollback = handoff.is_rollback,
        views = handoff.mounts.len(),
        "resuming a handed-over daemon"
    );
    // No `tokio::task::LocalSet` on this runtime: the engine's store writes
    // from async tasks use `block_in_place` (`store_io`), which panics
    // under one.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads.tokio)
        .max_blocking_threads(threads.blocking)
        .enable_all()
        .build()?;
    // A duplicate: the original stays open for a rollback until the node
    // is up.
    let control = handoff.control_fd.and_then(|fd| {
        // SAFETY: borrowing an inherited descriptor to duplicate it.
        let borrowed = unsafe { std::os::fd::BorrowedFd::borrow_raw(fd) };
        borrowed
            .try_clone_to_owned()
            .ok()
            .map(std::os::unix::net::UnixListener::from)
    });
    let engine = match handoff.node.engine_config() {
        Ok(engine) => engine,
        Err(e) => roll_back(handoff, &format!("{e:#}")),
    };
    // Plan 38 Z1b: the knob the previous image ran with, re-resolved so
    // the environment still wins. Only the views added *after* this
    // resume can act on it; the resumed ones are `/dev/fuse` for good.
    let fuse_transport = match handoff.node.fuse_transport() {
        Ok(cfg) => cfg,
        Err(e) => roll_back(handoff, &format!("{e:#}")),
    };
    let state_dir = handoff
        .node
        .state_dir
        .clone()
        .context("the handoff names no state dir")?;
    if handoff.lock_fd.is_some() {
        constellation_engine::shipper::delete_leftover_rebuild(&state_dir);
    }
    let node = match NodeRuntime::start(
        crate::node_runtime::NodeConfig {
            fs_id: constellation_engine::FsId::new(state_dir.display().to_string()),
            engine,
            web_ui: handoff.node.web_ui,
            log_buffer,
            resumed: Some(crate::node_runtime::Resumed {
                generation: handoff.generation,
                control,
            }),
            fuse_transport,
            // `daemon --upgrade` hands over FUSE-serving daemons; a
            // headless `serve` node is replaced by restarting its pod.
            control_socket: None,
            persistent: false,
            signals: None,
            profile: None,
        },
        rt.handle().clone(),
    ) {
        Ok(node) => node,
        Err(e) => roll_back(handoff, &format!("starting the node: {e:#}")),
    };
    // Up: the rollback's copies go.
    for fd in [handoff.control_fd, handoff.rollback_exe_fd]
        .into_iter()
        .flatten()
    {
        // SAFETY: inherited descriptors nothing else refers to.
        drop(unsafe { OwnedFd::from_raw_fd(fd) });
    }
    // The previous image's mount records go first, all of them: the new
    // image's view ids restart and may reuse an old one.
    let params: Vec<_> = handoff
        .mounts
        .iter()
        .map(|m| {
            let params = crate::daemon_lock::mount_params(&state_dir, m.old_id);
            crate::daemon_lock::forget_mount(&state_dir, m.old_id);
            params
        })
        .collect();
    let mut served = 0;
    for (m, params) in handoff.mounts.into_iter().zip(params) {
        let mountpoint = m.mountpoint.clone();
        match resume_mount(&node, m) {
            Ok(id) => {
                served += 1;
                let noted = params.map(|params| {
                    crate::daemon_lock::record_mount_params(&state_dir, id.as_u64(), &params)
                });
                if let Some(Err(e)) = noted {
                    tracing::warn!(error = %format!("{e:#}"), "noting how to mount a view again");
                }
            }
            Err(e) => tracing::error!(
                ?mountpoint,
                error = %format!("{e:#}"),
                "a handed-over view could not be resumed; its mount ends"
            ),
        }
    }
    crate::startup::done("handover complete: serving");
    tracing::info!(
        generation = handoff.generation,
        served,
        "handover complete: serving"
    );
    node.wait_all();
    let failed = node.shutdown_error();
    drop(node);
    rt.shutdown_timeout(Duration::from_secs(10));
    match failed {
        Some(message) => bail!(message),
        None => Ok(()),
    }
}

/// The options of every session `daemon --upgrade` resumes (the new
/// image's `resume_mount`, and the old one's `resume_in_place` after an
/// abandoned detach). Handover-capable by construction: a resumed
/// connection is `/dev/fuse` (`FuseHandoff::transport`; a ring session
/// cannot be handed over at all, plan 38 §3(e)), and the marker says so at
/// the call site rather than leaving it to a comment, whatever `cfg` (the
/// node's knob) asks for. `cfg` still goes in: the session records what
/// was asked, so a resumed mount on a ring-capable host reports its
/// `handover_capable` fallback.
fn handover_options(
    fs_name: String,
    fuse_threads: usize,
    allow_other: bool,
    read_only: bool,
    cfg: constellation_frontend_fuse::TransportConfig,
) -> MountOptions {
    let mut opts = MountOptions::handover_capable(
        fs_name,
        fuse_threads,
        constellation_frontend_fuse::KernelTuning::for_workers(
            crate::parallelism::thread_plan().fuse,
        ),
        cfg,
        constellation_frontend_fuse::HandoverCapable,
    );
    opts.allow_other = allow_other;
    opts.read_only = read_only;
    opts
}

/// Reopen one view and resume its session on the inherited descriptor.
pub(crate) fn resume_mount(node: &Arc<NodeRuntime>, m: MountHandoff) -> Result<MountId> {
    // SAFETY: the inherited connection, ours from here (closing it on an
    // error below ends the mount, as there is nobody else to serve it).
    let fuse_fd = unsafe { OwnedFd::from_raw_fd(m.fuse_fd) };
    let engine = node.engine().clone();
    let caps = constellation_frontend_fuse::caps(engine.locks_cluster() && !m.read_only);
    let events = constellation_engine::DeferredEvents::resumed();
    let open: Vec<constellation_vfs::Ino> = m.view.handles.open_inos().collect();
    // Plan 42 §5.1.2: the handles the kernel holds from before the
    // handover, seeded into the resumed session's (empty) page-cache table.
    let held = m.view.handles.page_cache_seed();
    let (qos, confine_links) = (m.view.spec.qos, m.view.spec.confine_links);
    let view =
        engine.open_view_resumed(m.view.spec, m.view.handles, caps.clone(), events.clone())?;
    node.ensure_status(&view);
    let options = handover_options(
        m.fs_name.clone(),
        m.fuse_threads,
        m.allow_other,
        m.read_only,
        node.fuse_transport,
    );
    let session = match FuseSession::resume(
        FuseHandoff {
            fuse_fd,
            init: m.init,
            owner: m.owner,
            passthrough: m.passthrough.clone(),
            refs: m.refs,
        },
        view.clone(),
        &options,
        caps.clone(),
        None,
    ) {
        Ok(session) => session,
        Err(e) => {
            engine.close_view(&view);
            return Err(e).context("resuming the FUSE session");
        }
    };
    let root_ino = view.view_root();
    session.seed_handles(held.into_iter().map(|(ino, open, writers)| {
        let ino = if ino == root_ino {
            constellation_vfs::ROOT_INO
        } else {
            ino
        };
        (ino, open, writers)
    }));
    let sink = session.notifier();
    events.set(Arc::new(sink.clone()));
    let root = view.view_root();
    let id = node.serve_session(
        session,
        view,
        SessionInfo {
            subtree: m.subtree,
            mountpoint: m.mountpoint,
            fs_name: m.fs_name,
            allow_other: m.allow_other,
            read_only: m.read_only,
            fuse_threads: m.fuse_threads,
            sink: sink.clone(),
            caps,
            qos,
            confine_links,
        },
    );
    // The gate dropped the engine's invalidations during the handover:
    // drop the kernel's pages of every open file once (entries and
    // attributes expire within their TTL anyway). On a thread: a
    // notification may wait for a request in flight, which is served now.
    if !open.is_empty() {
        let _ = std::thread::Builder::new()
            .name("handover-inval".into())
            .spawn(move || {
                let batch: Vec<constellation_vfs::Invalidation> = open
                    .into_iter()
                    .map(|ino| constellation_vfs::Invalidation::Data {
                        ino: if ino == root {
                            constellation_vfs::ROOT_INO
                        } else {
                            ino
                        },
                        range: None,
                    })
                    .collect();
                constellation_vfs::FrontendEvents::invalidate(&sink, &batch);
            });
    }
    Ok(id)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    /// ADR-92: the handover's export seals the lock table, and every way a
    /// handover is given up in this image lifts it: the failure arm of
    /// `detach_targets` (a target whose export ran and failed after) and
    /// `resume_in_place`, the only place a detached session is served again
    /// (the socket handoff's abandon paths call it). These sites need a
    /// live FUSE session, so this reads the source: deleting a call, or
    /// resuming a session another way, fails it.
    #[test]
    fn an_abandoned_handover_lifts_the_lock_seal() {
        let src = include_str!("handover.rs");
        let body = |head: &str| {
            let at = src.find(head).expect("the function is there");
            let rest = &src[at..];
            &rest[..rest.find("\n}\n").expect("its end")]
        };
        let lift = "t.view.handover_abandoned()";
        let resume = body("pub(crate) fn resume_in_place");
        let at = resume.find(lift).expect("resume lifts the seal");
        assert!(at < resume.find("FuseSession::resume(").unwrap());
        let detach = body("pub(crate) fn detach_targets");
        let at = detach.find(lift).expect("the failure arm lifts it");
        assert!(at < detach.find("failure.get_or_insert").unwrap());
        assert!(!include_str!("handoff_socket.rs").contains("FuseSession::resume("));
    }

    use super::*;

    fn handoff() -> DaemonHandoff {
        let mut engine = EngineConfig::new("s3://bucket/prefix");
        engine.state_dir = Some(PathBuf::from("/var/lib/constellation/x"));
        engine.cache_size = 123 << 20;
        engine.cto_strict = true;
        engine.locks = Some(false);
        engine.initial_write_mode = "back".parse().unwrap();
        engine.pin_target = Some(constellation_engine::e2e_pin::PinTarget::named(
            "myfs",
            "s3://bucket/prefix",
        ));
        DaemonHandoff {
            version: HANDOVER_VERSION,
            generation: 3,
            from_version: "test".into(),
            lock_fd: Some(7),
            control_fd: None,
            reaper_pid: Some(42),
            rollback_exe_fd: Some(9),
            is_rollback: false,
            node: NodeHandoff::of(
                &engine,
                8080,
                constellation_frontend_fuse::TransportConfig {
                    policy: constellation_frontend_fuse::TransportPolicy::Auto,
                    uring_queue_depth: Some(4),
                    ..Default::default()
                },
            ),
            mounts: Vec::new(),
        }
    }

    /// The handoff crosses `exec` in a memfd, and restarts the node with
    /// the settings it ran with.
    #[test]
    fn the_handoff_round_trips_through_a_memfd() {
        let sent = handoff();
        let fd = write_handoff(&sent).unwrap();
        let got = read_handoff(fd).unwrap();
        assert_eq!(got.generation, 3);
        assert_eq!(got.fds(), vec![7, 9]);
        assert_eq!(got.reaper_pid, Some(42));
        let cfg = got.node.engine_config().unwrap();
        assert_eq!(cfg.backend, "s3://bucket/prefix");
        assert_eq!(cfg.cache_size, 123 << 20);
        assert!(cfg.cto_strict);
        assert_eq!(cfg.locks, Some(false));
        assert_eq!(cfg.initial_write_mode.as_str(), "back");
        assert_eq!(
            cfg.state_dir.as_deref(),
            Some(Path::new("/var/lib/constellation/x"))
        );
        // Plan 38 Z1b: the transport knob survives the `exec` for the
        // views the new image mounts afterwards. Asserted on the stored
        // flags, not on `fuse_transport()`, which the ambient
        // `CONSTELLATION_FUSE_TRANSPORT` is entitled to override.
        let (policy, depth) = got.node.fuse_transport_flags().unwrap();
        assert_eq!(
            policy,
            Some(constellation_frontend_fuse::TransportPolicy::Auto)
        );
        assert_eq!(depth, Some(4));
        assert!(cfg.pin_target.is_some());
        assert_eq!(got.node.web_ui, 8080);
    }

    /// Plan 38 Z2c: the sessions `daemon --upgrade` resumes are
    /// `/dev/fuse` whatever the node's knob says — the shipped `auto`,
    /// any depth — while the views the new image mounts
    /// afterwards (plain ones) take the knob.
    #[test]
    fn an_upgrade_target_session_is_pinned_to_dev_fuse() {
        use constellation_frontend_fuse::{TransportConfig, TransportPolicy};
        for policy in [TransportPolicy::Auto, TransportPolicy::DevFuse] {
            let cfg = TransportConfig {
                policy,
                uring_queue_depth: Some(16),
                ..Default::default()
            };
            let opts = handover_options("v".into(), 2, true, false, cfg);
            assert_eq!(opts.transport(), TransportPolicy::DevFuse, "{policy}");
            assert!(opts.is_handover_capable());
            assert!(opts.allow_other && !opts.read_only);
        }
        assert_eq!(
            TransportConfig::default().policy,
            TransportPolicy::Auto,
            "plain mounts default to the ladder"
        );
    }

    #[test]
    fn a_handoff_of_another_version_is_refused() {
        let mut sent = handoff();
        sent.version = HANDOVER_VERSION + 1;
        let fd = write_handoff(&sent).unwrap();
        assert!(read_handoff(fd).is_err());
    }

    #[test]
    fn a_handoff_from_before_foreign_mounts_is_refused() {
        // Version 2 had no `MountHandoff::foreign`: no default fills it in,
        // the version (and so `--handover-abi`'s preflight) refuses it.
        let mut sent = handoff();
        sent.version = 2;
        let fd = write_handoff(&sent).unwrap();
        assert!(read_handoff(fd).is_err());
        assert_ne!(HANDOVER_VERSION, 2);
    }

    fn mount(refs: constellation_frontend_fuse::RefsHandoff) -> MountHandoff {
        MountHandoff {
            old_id: 4,
            subtree: "/".into(),
            mountpoint: "/mnt/x".into(),
            fs_name: "x".into(),
            allow_other: false,
            read_only: false,
            fuse_threads: 2,
            fuse_fd: 11,
            init: NegotiatedInit {
                kernel_major: 7,
                kernel_minor: 41,
                proto_major: 7,
                proto_minor: 40,
                kernel_flags: 0,
                flags: 0,
                max_readahead: 131072,
                max_write: 1 << 20,
                max_background: 96,
                congestion_threshold: 72,
                time_gran_ns: 1,
                max_pages: 256,
                max_stack_depth: 0,
                transport: constellation_frontend_fuse::Transport::DevFuse,
            },
            owner: constellation_frontend_fuse::MountOwner::Other,
            passthrough: Default::default(),
            refs,
            view: ViewHandoff {
                spec: Default::default(),
                handles: Default::default(),
            },
        }
    }

    /// Plan 40 R2: the kernel's lookup counts cross the `exec` with their
    /// mount.
    #[test]
    fn a_mounts_lookup_counts_cross_the_exec() {
        let mut sent = handoff();
        sent.mounts.push(mount(vec![(1 << 40, 3), (9, 1)]));
        let got = read_handoff(write_handoff(&sent).unwrap()).unwrap();
        assert_eq!(got.mounts[0].refs, vec![(1 << 40, 3), (9, 1)]);
        assert_eq!(got.fds(), vec![7, 9, 11]);
    }

    /// The handoff changes shape in place (no version bump): an image
    /// written before plan 40 R2 sends no lookup counts, this one cannot
    /// read it, and it goes back to the image that wrote it — the same
    /// text, marked as the rollback — instead of ending the mounts.
    #[test]
    fn a_handoff_this_image_cannot_read_rolls_back_to_its_writer() {
        let mut sent = handoff();
        sent.mounts.push(mount(vec![(9, 1)]));
        let mut old: serde_json::Value = serde_json::to_value(&sent).unwrap();
        old["mounts"][0].as_object_mut().unwrap().remove("refs");
        let text = old.to_string();
        let fd = write_memfd(text.as_bytes()).unwrap();
        let err = read_handoff(fd).unwrap_err();
        assert!(format!("{err:#}").contains("refs"), "{err:#}");
        let (exe, body) = unread_rollback(&text).unwrap();
        assert_eq!(exe, 9, "the previous executable");
        let back: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(back["is_rollback"], true);
        old["is_rollback"] = true.into();
        assert_eq!(back, old, "otherwise the very text the writer sent");
        // A rollback is never rolled back again, nor a handoff naming no
        // previous executable.
        assert!(unread_rollback(&back.to_string()).is_err());
        let mut nameless = old.clone();
        nameless["is_rollback"] = false.into();
        nameless["rollback_exe_fd"] = serde_json::Value::Null;
        assert!(unread_rollback(&nameless.to_string()).is_err());
        assert!(unread_rollback("not json").is_err());
    }

    /// Plan 40 R3b: a mount's open directory streams and the listing hints
    /// they pin cross the `exec` in its view's handle table.
    #[test]
    fn an_open_directorys_pins_cross_the_exec() {
        use constellation_engine::view::{
            DirSnapshot, ListingSnapshot, PageSnapshot, StreamSnapshot,
        };
        let mut sent = handoff();
        let mut m = mount(Vec::new());
        m.view.handles.listing = ListingSnapshot {
            next: 3,
            streams: vec![StreamSnapshot {
                id: (1 << 62) | 2,
                dir: 77,
                start: 4,
                last: Some(5),
            }],
            dirs: vec![DirSnapshot {
                dir: 77,
                seq_next: 6,
                pages: vec![PageSnapshot {
                    seq: 5,
                    anchor: Some(b"a".to_vec()),
                    last: b"m".to_vec(),
                    cookies: (0..64u8).collect(),
                }],
            }],
        };
        let listing = m.view.handles.listing.clone();
        sent.mounts.push(m);
        let got = read_handoff(write_handoff(&sent).unwrap()).unwrap();
        assert_eq!(got.mounts[0].view.handles.listing, listing);
    }

    /// ... and an image written before it sends none: this one cannot read
    /// that handoff (no `serde(default)`, no version bump), so it goes back
    /// to its writer, and the first upgrade across R3b is a remount.
    #[test]
    fn a_handoff_without_the_listing_state_rolls_back_to_its_writer() {
        let mut sent = handoff();
        sent.mounts.push(mount(Vec::new()));
        let mut old: serde_json::Value = serde_json::to_value(&sent).unwrap();
        old["mounts"][0]["view"]["handles"]
            .as_object_mut()
            .unwrap()
            .remove("listing")
            .expect("the handle table has a listing field");
        let text = old.to_string();
        let err = read_handoff(write_memfd(text.as_bytes()).unwrap()).unwrap_err();
        assert!(format!("{err:#}").contains("listing"), "{err:#}");
        let (exe, body) = unread_rollback(&text).unwrap();
        assert_eq!(exe, 9, "the previous executable");
        let back: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(back["is_rollback"], true);
    }

    /// ADR-173: an open file whose writes went into a conflict copy stays one across the
    /// `exec`. An image written before that does not say it: back to its writer.
    #[test]
    fn a_handoff_that_does_not_say_what_gave_way_rolls_back_to_its_writer() {
        let handle = constellation_engine::view::OpenHandle {
            ino: 5,
            seen: 1,
            write: true,
            sync: false,
            gave_way: true,
        };
        let mut m = mount(Vec::new());
        m.view.handles.handles = vec![(3, handle)];
        let mut sent = handoff();
        sent.mounts.push(m);
        let got = read_handoff(write_handoff(&sent).unwrap()).unwrap();
        assert_eq!(got.mounts[0].view.handles.handles, vec![(3, handle)]);

        let mut old: serde_json::Value = serde_json::to_value(&sent).unwrap();
        old["mounts"][0]["view"]["handles"]["handles"][0][1]
            .as_object_mut()
            .unwrap()
            .remove("gave_way")
            .expect("an open file has the field");
        let text = old.to_string();
        let err = read_handoff(write_memfd(text.as_bytes()).unwrap()).unwrap_err();
        assert!(format!("{err:#}").contains("gave_way"), "{err:#}");
        let (_, body) = unread_rollback(&text).unwrap();
        let back: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(back["is_rollback"], true);
    }

    #[test]
    fn cloexec_is_toggled_on_inherited_descriptors() {
        let file = std::fs::File::open("/proc/self/exe").unwrap();
        let fd = std::os::fd::AsRawFd::as_raw_fd(&file);
        let get = || unsafe { libc::fcntl(fd, libc::F_GETFD) } & libc::FD_CLOEXEC;
        assert_ne!(get(), 0, "std opens close-on-exec");
        set_cloexec(fd, false).unwrap();
        assert_eq!(get(), 0);
        set_cloexec(fd, true).unwrap();
        assert_ne!(get(), 0);
    }

    /// A `binary` that is a script printing `body` for `daemon
    /// --handover-abi`, preflighted with `within`.
    fn preflight_script(body: &str, within: Duration) -> Result<(), String> {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("constellation");
        std::fs::write(&bin, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o755)).unwrap();
        // Another test thread forking while the script was open for
        // writing holds it for an instant: exec answers ETXTBSY then.
        for _ in 0..50 {
            match preflight_within(&bin, within) {
                Err(e) if e.contains("Text file busy") => {
                    std::thread::sleep(Duration::from_millis(50))
                }
                other => return other,
            }
        }
        panic!("the script stayed busy");
    }

    #[test]
    fn the_preflight_accepts_a_binary_that_speaks_this_handover() {
        let body = format!("echo '{{\"handover\": {HANDOVER_VERSION}}}'");
        assert_eq!(preflight_script(&body, Duration::from_secs(30)), Ok(()));
        let body = format!("echo '{{\"handover\": {}}}'", HANDOVER_VERSION + 1);
        let err = preflight_script(&body, Duration::from_secs(30)).unwrap_err();
        assert!(err.contains("speaks handover version"), "{err}");
    }

    #[test]
    fn the_preflight_gives_up_on_a_binary_that_never_answers() {
        let err = preflight_script("exec sleep 60", Duration::from_millis(500)).unwrap_err();
        assert!(err.contains("did not answer"), "{err}");
    }

    /// A binary that prints far more than a pipe holds, then exits, is
    /// told apart from one that hangs: it answered, and not with an ABI.
    /// (The preflight read its stdout only after the exit, so it blocked
    /// the binary on a full pipe and waited out the whole deadline.)
    #[test]
    fn the_preflight_is_not_blocked_by_a_chatty_binary() {
        let t = std::time::Instant::now();
        let err =
            preflight_script("head -c 300000 /dev/zero", Duration::from_secs(60)).unwrap_err();
        assert!(err.contains("does not support in-place upgrades"), "{err}");
        assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
    }

    #[test]
    fn the_abi_probe_names_this_handover_version() {
        let abi: serde_json::Value = serde_json::from_str(&handover_abi()).unwrap();
        assert_eq!(abi["handover"], HANDOVER_VERSION);
    }

    /// The upgrade drains the log before it detaches the views (bounded),
    /// so the flush inside the gap has little left to wait for.
    #[test]
    fn the_upgrade_drains_the_log_before_it_detaches_the_views() {
        let mut asked = None;
        drain_log_before_detach(|within| {
            asked = Some(within);
            crate::log_buffer::Flush {
                complete: true,
                unwritten_lines: 0,
            }
        });
        assert_eq!(asked, Some(Duration::from_secs(2)));
    }

    /// A sink behind a gate that stays shut (a stalled disk), and what it got.
    struct Stalled {
        gate: std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
        got: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    }

    impl std::io::Write for Stalled {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            // Bounded: a failing test must not hang the test binary.
            let (open, timeout) = self
                .gate
                .1
                .wait_timeout_while(
                    self.gate.0.lock().unwrap(),
                    Duration::from_secs(30),
                    |open| !*open,
                )
                .unwrap();
            if timeout.timed_out() && !*open {
                return Err(std::io::ErrorKind::TimedOut.into());
            }
            drop(open);
            self.got.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    type Gate = std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>;
    type Got = std::sync::Arc<std::sync::Mutex<Vec<u8>>>;

    /// A buffer whose sink is stalled, with five lines logged behind it.
    fn stalled_buffer() -> (crate::log_buffer::LogBuffer, Gate, Got) {
        use std::io::Write;
        use tracing_subscriber::fmt::MakeWriter;
        let gate: Gate = Default::default();
        let got: Got = Default::default();
        let buffer = crate::log_buffer::LogBuffer::default();
        buffer
            .start(
                crate::log_buffer::QueueConfig::with_limit(1 << 20),
                Box::new(Stalled {
                    gate: gate.clone(),
                    got: got.clone(),
                }),
            )
            .unwrap();
        for i in 0..5 {
            buffer
                .make_writer()
                .write_all(format!("line {i}\n").as_bytes())
                .unwrap();
        }
        // Wait for the writer to have a chunk in its (stalled) write.
        std::thread::sleep(Duration::from_millis(50));
        (buffer, gate, got)
    }

    fn open(gate: &Gate) {
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
    }

    fn cloexec(fd: RawFd) -> bool {
        // SAFETY: F_GETFD on a descriptor number.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert!(flags >= 0, "fd {fd} is not open");
        flags & libc::FD_CLOEXEC != 0
    }

    fn env_of(command: &std::process::Command, name: &str) -> Option<Option<String>> {
        command
            .get_envs()
            .find(|(n, _)| *n == name)
            .map(|(_, value)| value.map(|v| v.to_string_lossy().into_owned()))
    }

    /// Plan 44 W6: right before the `exec` the old image gives its log a
    /// bounded moment to reach the sink, and **hands the rest to the new
    /// image** in an inherited memfd (before, it told the new image how many
    /// lines it had lost). The writer is frozen meanwhile; when the `exec`
    /// fails the lines are still ours and the writer goes on.
    #[test]
    fn before_exec_hands_the_unwritten_log_to_the_next_image() {
        let (buffer, gate, got) = stalled_buffer();
        let mut command = std::process::Command::new("true");
        let started = std::time::Instant::now();
        let mut log = before_exec(
            &mut command,
            |within| buffer.flush(within),
            || buffer.freeze_for_exec(),
            write_tail_memfd,
        );
        let took = started.elapsed();
        assert!(
            took >= EXEC_LOG_FLUSH && took < EXEC_LOG_FLUSH + Duration::from_millis(500),
            "{took:?}"
        );
        assert_eq!(env_of(&command, UNWRITTEN_AT_EXEC_ENV), Some(None));
        let fd = env_of(&command, LOG_TAIL_FD_ENV)
            .flatten()
            .expect("the memfd's number");
        let fd = parse_log_tail_env(&fd, std::process::id()).expect("our fd");
        // The memfd's identity, to tell it from whatever other test takes its
        // number once it is closed (tests run in parallel in one process).
        let ident = |fd: i32| {
            // SAFETY: fstat into a zeroed stat; a closed fd just fails.
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            (unsafe { libc::fstat(fd, &mut st) } == 0).then_some((st.st_dev, st.st_ino))
        };
        let memfd = ident(fd).expect("the memfd is open");
        assert_eq!(parse_log_tail_env(&format!("{fd}:1"), 2), None);
        assert_eq!(parse_log_tail_env("7", 2), None);
        assert_eq!(Some(fd), log.tail_fd);
        // Close-on-exec until the last moment: a child another thread spawns
        // meanwhile does not inherit it.
        assert!(cloexec(fd), "the tail memfd is close-on-exec until finish");
        // Frozen: a line another thread logs now is not in the freeze's copy
        // and would be thrown away with the old image.
        {
            use std::io::Write;
            use tracing_subscriber::fmt::MakeWriter;
            buffer.make_writer().write_all(b"line 5\n").unwrap();
        }
        log.finish(&mut command, |sent| buffer.exec_tail_update(sent));
        assert!(!cloexec(fd), "finish lifts it for the exec");
        // The new image reads (and closes) it: every line, in order, the one
        // being written first and in doubt, and the late line last.
        // SAFETY: a duplicate, so that this test can read the memfd twice.
        let copy = unsafe { libc::dup(fd) };
        let tail = read_log_tail(copy).expect("a tail");
        let lines: Vec<&str> = tail.lines.iter().map(|l| &**l).collect();
        assert_eq!(
            lines,
            ["line 0", "line 1", "line 2", "line 3", "line 4", "line 5"]
        );
        assert!((1..=5).contains(&tail.in_doubt), "{}", tail.in_doubt);
        assert_eq!(tail.lost, 0);
        // The exec failed: the memfd is closed, the writer goes on, and the
        // sink gets everything, once.
        log.abort(|| buffer.unfreeze());
        // The memfd is closed now: its number is either free or already
        // another test's descriptor, never still this memfd.
        assert_ne!(ident(fd), Some(memfd), "the memfd is still open");
        open(&gate);
        assert!(buffer.flush(Duration::from_secs(5)).complete);
        assert_eq!(
            String::from_utf8_lossy(&got.lock().unwrap()),
            "line 0\nline 1\nline 2\nline 3\nline 4\nline 5\n"
        );
    }

    /// Where the memfd cannot be made, the old behaviour stands: the new image
    /// is told how many lines are lost.
    #[test]
    fn before_exec_falls_back_to_a_counted_loss_without_a_memfd() {
        let (buffer, gate, got) = stalled_buffer();
        let mut command = std::process::Command::new("true");
        let mut log = before_exec(
            &mut command,
            |within| buffer.flush(within),
            || buffer.freeze_for_exec(),
            |_| Err(std::io::Error::other("no memfd")),
        );
        assert_eq!(env_of(&command, LOG_TAIL_FD_ENV), Some(None));
        assert_eq!(
            env_of(&command, UNWRITTEN_AT_EXEC_ENV),
            Some(Some("5".to_string()))
        );
        assert!(log.tail_fd.is_none());
        // Lines logged after the freeze are counted too (the memfd that would
        // carry them cannot be made either).
        {
            use std::io::Write;
            use tracing_subscriber::fmt::MakeWriter;
            buffer.make_writer().write_all(b"late 0\nlate 1\n").unwrap();
        }
        log.finish(&mut command, |sent| buffer.exec_tail_update(sent));
        assert_eq!(
            env_of(&command, UNWRITTEN_AT_EXEC_ENV),
            Some(Some("7".to_string())),
            "the five the freeze found and the two logged after it"
        );
        log.abort(|| buffer.unfreeze());
        open(&gate);
        assert!(buffer.flush(Duration::from_secs(5)).complete);
        assert_eq!(
            got.lock().unwrap().iter().filter(|b| **b == b'\n').count(),
            7
        );
    }

    /// Nothing is left (the sink kept up): nothing is handed over, and what a
    /// previous image set (this process's own environment) is taken away. The
    /// writer is frozen all the same: lines other threads log up to the `exec`
    /// are carried.
    #[test]
    fn before_exec_hands_over_nothing_when_the_log_is_written() {
        let (buffer, gate, _got) = stalled_buffer();
        open(&gate);
        let mut command = std::process::Command::new("true");
        let mut log = before_exec(
            &mut command,
            |within| buffer.flush(within),
            || buffer.freeze_for_exec(),
            |_| panic!("nothing to store"),
        );
        assert!(log.tail_fd.is_none() && log.frozen);
        log.finish(&mut command, |sent| buffer.exec_tail_update(sent));
        assert!(log.tail_fd.is_none());
        assert_eq!(env_of(&command, UNWRITTEN_AT_EXEC_ENV), Some(None));
        assert_eq!(env_of(&command, LOG_TAIL_FD_ENV), Some(None));
        log.abort(|| buffer.unfreeze());
    }

    /// The sink kept up, so the freeze found nothing, but another thread logs
    /// after it: `finish` makes the memfd then (R3-1: before, those lines went
    /// with the old image, uncounted).
    #[test]
    fn lines_logged_after_the_freeze_of_a_written_log_are_carried() {
        let (buffer, gate, _got) = stalled_buffer();
        open(&gate);
        let mut command = std::process::Command::new("true");
        let mut log = before_exec(
            &mut command,
            |within| buffer.flush(within),
            || buffer.freeze_for_exec(),
            write_tail_memfd,
        );
        assert!(log.tail_fd.is_none());
        {
            use std::io::Write;
            use tracing_subscriber::fmt::MakeWriter;
            buffer.make_writer().write_all(b"late 0\nlate 1\n").unwrap();
        }
        log.finish(&mut command, |sent| buffer.exec_tail_update(sent));
        let fd = log.tail_fd.expect("a memfd made at the last moment");
        assert!(!cloexec(fd));
        let env = env_of(&command, LOG_TAIL_FD_ENV).flatten().expect("env");
        assert_eq!(parse_log_tail_env(&env, std::process::id()), Some(fd));
        let tail = read_log_tail(fd).expect("a tail");
        let lines: Vec<&str> = tail.lines.iter().map(|l| &**l).collect();
        assert_eq!(lines, ["late 0", "late 1"]);
        assert_eq!((tail.lost, tail.in_doubt), (0, 0));
        // (the descriptor was closed by the read)
        buffer.unfreeze();
    }

    /// The tail survives the memfd, whole; what is not a tail is counted, and
    /// a descriptor that is not a memfd is not touched (R3-2).
    #[test]
    fn a_log_tail_round_trips_through_a_memfd() {
        let tail = crate::log_buffer::ExecTail {
            lines: vec!["a".into(), "bb".into(), "ccc".into()],
            in_doubt: 2,
            lost: 4,
            dropped_lines: 5,
            dropped_bytes: 60,
            drop_episodes: 1,
            sink_errors: 2,
        };
        let fd = write_memfd(&tail.encode()).unwrap();
        assert_eq!(read_log_tail(fd), Ok(tail.clone()));
        // Not a tail at all: one line counted (and the memfd closed).
        let fd = write_memfd(b"not a tail").unwrap();
        assert_eq!(read_log_tail(fd), Err(1));
        // SAFETY: a closed descriptor must answer EBADF.
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_GETFD) }, -1);
        // A header that parses over a truncated body: the lines it names are
        // counted (3 held and 4 lost).
        let mut bytes = tail.encode();
        bytes.truncate(bytes.len() - 2);
        let fd = write_memfd(&bytes).unwrap();
        assert_eq!(read_log_tail(fd), Err(7));
        // A pipe (a stale variable, a reused pid): left open and unread.
        let mut ends = [0 as libc::c_int; 2];
        // SAFETY: two descriptors for the pipe.
        assert_eq!(unsafe { libc::pipe(ends.as_mut_ptr()) }, 0);
        assert_eq!(read_log_tail(ends[0]), Err(1));
        // SAFETY: still open: the check is how it was found out.
        assert!(unsafe { libc::fcntl(ends[0], libc::F_GETFD) } >= 0);
        // SAFETY: the pipe's own descriptors.
        unsafe {
            libc::close(ends[0]);
            libc::close(ends[1]);
        }
    }

    const EXEC_CHILD: &str = "CST_P44_EXEC_CHILD";
    const STORM_OLD: &str =
        "handover::tests::a_storm_from_another_thread_across_the_exec_is_carried_whole";
    const STORM_NEW: &str = "handover::tests::the_new_image_of_the_storm_test";

    /// The second image of the storm test: adopts what the first carried and
    /// flushes it (a test run on its own does nothing).
    #[test]
    fn the_new_image_of_the_storm_test() {
        if std::env::var(EXEC_CHILD).as_deref() != Ok("new") {
            return;
        }
        let buffer = crate::log_buffer::LogBuffer::default();
        crate::start_daemon_logging(&buffer);
        let done = buffer.flush(Duration::from_secs(10)).complete;
        std::process::exit(if done { 0 } else { 3 });
    }

    /// R3-1 across a real `exec`: a thread logs numbered lines without a pause
    /// while the old image freezes, and goes on for 100 ms after the freeze;
    /// the image `exec`s a second one that adopts the tail. Every line logged
    /// before the thread was stopped is in the file, none missing, in order
    /// (the chunk in doubt may appear twice).
    #[test]
    fn a_storm_from_another_thread_across_the_exec_is_carried_whole() {
        use std::io::Write;
        use std::process::{Command, Stdio};
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        use tracing_subscriber::fmt::MakeWriter;
        match std::env::var(EXEC_CHILD).as_deref() {
            Ok("old") => {
                let buffer = crate::log_buffer::LogBuffer::default();
                crate::start_daemon_logging(&buffer);
                let stop = std::sync::Arc::new(AtomicBool::new(false));
                let logged = std::sync::Arc::new(AtomicU64::new(0));
                let storm = {
                    let (buffer, stop, logged) = (buffer.clone(), stop.clone(), logged.clone());
                    std::thread::spawn(move || {
                        let mut n = 0u64;
                        while !stop.load(Ordering::Relaxed) {
                            buffer
                                .make_writer()
                                .write_all(format!("storm {n}\n").as_bytes())
                                .unwrap();
                            n += 1;
                            logged.store(n, Ordering::Relaxed);
                            std::thread::sleep(Duration::from_micros(30));
                        }
                    })
                };
                std::thread::sleep(Duration::from_millis(150));
                let results = std::env::var("CST_P44_RESULTS").unwrap();
                let mut command = Command::new(std::env::current_exe().unwrap());
                command
                    .args(["--exact", STORM_NEW, "--nocapture"])
                    .env(EXEC_CHILD, "new");
                let err = exec_with_log(command, || {
                    std::thread::sleep(Duration::from_millis(100));
                    stop.store(true, Ordering::Relaxed);
                    storm.join().unwrap();
                    std::fs::write(&results, logged.load(Ordering::Relaxed).to_string()).unwrap();
                });
                eprintln!("the exec failed: {err}");
                std::process::exit(2);
            }
            Ok(_) => return,
            Err(_) => {}
        }
        let dir = tempfile::tempdir().unwrap();
        // The first write stalls, so a backlog builds behind it.
        let fault = dir.path().join("stall");
        std::fs::write(&fault, "300 once").unwrap();
        let log = std::fs::File::create(dir.path().join("stderr.log")).unwrap();
        let results = dir.path().join("results");
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", STORM_OLD, "--nocapture"])
            .env(EXEC_CHILD, "old")
            .env("CST_P44_RESULTS", &results)
            .env("CONSTELLATION_FAULT_LOG_STALL_FILE", &fault)
            .stdout(Stdio::null())
            .stderr(Stdio::from(log))
            .status()
            .unwrap();
        let text = std::fs::read_to_string(dir.path().join("stderr.log")).unwrap();
        assert!(status.success(), "{status}: {text}");
        let logged: u64 = std::fs::read_to_string(&results).unwrap().parse().unwrap();
        assert!(logged > 100, "the storm logged {logged} lines");
        let mut seen = std::collections::BTreeSet::new();
        let mut last = None;
        for line in text.lines() {
            if let Some(n) = line
                .strip_prefix("storm ")
                .and_then(|n| n.parse::<u64>().ok())
            {
                // In order, repeats only of the chunk in doubt.
                assert!(last.is_none_or(|l| n <= l + 1), "storm {n} after {last:?}");
                last = Some(last.map_or(n, |l: u64| l.max(n)));
                seen.insert(n);
            }
        }
        let missing: Vec<u64> = (0..logged).filter(|n| !seen.contains(n)).take(5).collect();
        assert!(
            missing.is_empty(),
            "of {logged} lines logged lines are missing, from {missing:?}"
        );
        assert!(
            text.contains("unwritten at the previous image's exec"),
            "{text}"
        );
        assert!(!text.contains("log lines dropped"));
    }
}
