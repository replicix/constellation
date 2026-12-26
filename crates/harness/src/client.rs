//! A constellation client node: its own state dir + mountpoint, driving
//! the real `constellation` binary. Supports clean unmount, hard kill
//! (SIGKILL, simulating a crash), and remount.

use crate::spawn::TiedSpawn;
use anyhow::{bail, Context, Result};
use constellation_platform::mounts::UnmountMode;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A control call on the daemon of `state_dir` (see [`Client::control_call`]).
///
/// A call that gets no answer (the bound, or the handshake's, runs out)
/// names the node and the socket in its error, and keeps the daemon's
/// threads as they were ([`crate::procsnap`]: `comm`, `wchan`, `stat` of
/// every task) in a `control-timeout-*.tasks` file beside the node's log
/// (under the kept log directory when there is one), with the
/// classification in the error: threads runnable, in `futex`, in `write`,
/// tell a runtime whose workers are all busy from a daemon frozen with
/// its host or one waiting on a disk. Every other failure names the node
/// and the socket too.
pub fn control_call_at(
    state_dir: &Path,
    method: &str,
    params: serde_json::Value,
    within: Duration,
) -> Result<serde_json::Value> {
    let sock = constellation_control::transport::locate_socket(state_dir).with_context(|| {
        format!(
            "no daemon has recorded a control socket in {}",
            state_dir.display()
        )
    })?;
    let node = node_name_of(state_dir);
    let outcome = control_runtime().block_on(async {
        let call = async {
            // The caller's bound covers the handshake too: a daemon frozen
            // with its host (a stalled core step, seen for 17 s on the
            // shared build host) answers Hello late, not never.
            let options = constellation_control::ClientOptions {
                handshake_timeout: within,
                ..Default::default()
            };
            let client = constellation_control::Client::connect_unix_with(&sock, options).await?;
            client.call_json(method, params).await
        };
        match tokio::time::timeout(within, call).await {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(e)) => Err(CallFailure::Daemon(e)),
            Err(_) => Err(CallFailure::Bound),
        }
    });
    match outcome {
        Ok(result) => Ok(result),
        Err(CallFailure::Daemon(e)) if e.kind != constellation_control::ErrorKind::Timeout => Err(
            anyhow::anyhow!("{method} on {node} ({}): {}", sock.display(), e.message),
        ),
        Err(failure) => {
            let what = match failure {
                CallFailure::Daemon(e) => e.message,
                CallFailure::Bound => format!("no answer within {within:?}"),
            };
            let kept = keep_task_snapshot(state_dir, &sock, &node, method);
            bail!("{method} on {node} ({}): {what}; {kept}", sock.display())
        }
    }
}

enum CallFailure {
    /// The daemon (or the client's handshake) failed the call.
    Daemon(constellation_control::ControlError),
    /// The caller's bound ran out.
    Bound,
}

/// The node a state dir belongs to (`<root>/<node>/state`).
fn node_name_of(state_dir: &Path) -> String {
    state_dir
        .parent()
        .and_then(|p| p.file_name())
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| state_dir.display().to_string())
}

/// The pid of the process that listens on `sock`: what a connection to it
/// reports as its peer (a daemon that is not accepting still has it),
/// else the pid file of the state dir. The connect never blocks: a
/// daemon that does not accept fills its listen backlog with the harness's
/// own failed attempts, and a blocking connect to a full backlog waits for
/// ever (it is refused at once, `EAGAIN`, and the pid file answers).
fn daemon_pid_of(state_dir: &Path, sock: &Path) -> Option<u32> {
    connect_nonblocking(sock)
        .and_then(|s| peer_pid(&s))
        .or_else(|| {
            std::fs::read_to_string(state_dir.join("daemon.pid"))
                .ok()?
                .trim()
                .parse()
                .ok()
        })
}

/// A connected unix stream to `path`, or `None` at once if the connect
/// would block (a full backlog) or fails.
#[cfg(target_os = "linux")]
fn connect_nonblocking(path: &Path) -> Option<std::os::unix::net::UnixStream> {
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: a zeroed `sockaddr_un` is a valid (empty) one.
    let mut addr: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    if bytes.len() >= addr.sun_path.len() {
        return None;
    }
    addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
    for (dst, src) in addr.sun_path.iter_mut().zip(bytes) {
        *dst = *src as libc::c_char;
    }
    // SAFETY: plain syscalls; the descriptor is owned by `fd` from here on
    // and closed on every path.
    let fd = unsafe {
        let raw = libc::socket(
            libc::AF_UNIX,
            libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
            0,
        );
        if raw < 0 {
            return None;
        }
        OwnedFd::from_raw_fd(raw)
    };
    use std::os::fd::AsRawFd;
    // SAFETY: `addr` is a valid `sockaddr_un` of the size passed.
    let rc = unsafe {
        libc::connect(
            fd.as_raw_fd(),
            (&addr as *const libc::sockaddr_un).cast(),
            std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t,
        )
    };
    (rc == 0).then(|| std::os::unix::net::UnixStream::from(fd))
}

#[cfg(not(target_os = "linux"))]
fn connect_nonblocking(_path: &Path) -> Option<std::os::unix::net::UnixStream> {
    None
}

/// `SO_PEERCRED`'s pid of a connected unix socket.
#[cfg(not(target_os = "linux"))]
fn peer_pid(_stream: &std::os::unix::net::UnixStream) -> Option<u32> {
    None
}

/// `SO_PEERCRED`'s pid of a connected unix socket.
#[cfg(target_os = "linux")]
fn peer_pid(stream: &std::os::unix::net::UnixStream) -> Option<u32> {
    use std::os::fd::AsRawFd;
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
    // SAFETY: a connected socket, and an out-parameter of the size passed.
    let rc = unsafe {
        libc::getsockopt(
            stream.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            (&mut cred as *mut libc::ucred).cast(),
            &mut len,
        )
    };
    (rc == 0 && cred.pid > 0).then_some(cred.pid as u32)
}

/// Keep the daemon's threads (module docs of [`crate::procsnap`]); the
/// words the error carries: what they were doing and where the file is.
fn keep_task_snapshot(state_dir: &Path, sock: &Path, node: &str, method: &str) -> String {
    let Some(pid) = daemon_pid_of(state_dir, sock) else {
        return "the daemon's pid is unknown, no thread snapshot".to_string();
    };
    let dir = match crate::verify::log_dir() {
        Some(logs) => {
            let scenario = scenario();
            logs.join(if scenario.is_empty() {
                "unnamed"
            } else {
                &scenario
            })
            .join(node)
        }
        None => state_dir.parent().unwrap_or(state_dir).to_path_buf(),
    };
    let at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let label = format!("control-timeout-{}-{at}", method.replace('.', "-"));
    let why = format!("{method} on {node}: no answer");
    let summary = crate::procsnap::classify(&crate::procsnap::threads(pid));
    match crate::procsnap::save(pid, &dir, &label, &why) {
        Ok(path) => format!(
            "daemon pid {pid}: {summary}; tasks kept in {}",
            path.display()
        ),
        Err(e) => format!("daemon pid {pid}: {summary}; tasks not kept ({e})"),
    }
}

/// The runtime every control call of the (synchronous) harness runs on.
pub(crate) fn control_runtime() -> &'static tokio::runtime::Runtime {
    static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("the harness's control runtime")
    })
}

/// The log queue the harness gives every daemon (see [`Client::cmd`]).
pub const HARNESS_LOG_QUEUE_BYTES: &str = "134217728";

/// How long `mount_view` polls for the mountpoint to appear before giving
/// up (and the floor of [`exit_timeout`]). The loop returns
/// as soon as the condition is met, so a generous ceiling costs nothing for
/// the common case of small, fast fault-injection scenarios — it only
/// raises the bound for genuinely slow or hung cases. Full-corpus
/// perf-regression runs (120k+ files, GB-scale write-back drains) routinely
/// need well over the 10s this used to allow: draining that many pending
/// uploads, shipping the journal tail, and publishing a metadata commit
/// are all legitimately slow, not hung, and the old bound
/// turned "still finishing" into a flaky "daemon did not exit after
/// unmount"/"mount did not appear" failure. Override with
/// `CONSTELLATION_HARNESS_MOUNT_TIMEOUT_S` for scenario-specific tuning.
fn client_timeout() -> Duration {
    // A liveness bound: the load campaign stretches it (a mount on a
    // dm-delay disk syncs for minutes).
    crate::load::scaled(Duration::from_secs(
        std::env::var("CONSTELLATION_HARNESS_MOUNT_TIMEOUT_S")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &u64| *v > 0)
            .unwrap_or(120),
    ))
}

/// How long `unmount`/`leave` wait for the daemon to exit. Longer than
/// the daemon's own bound on a drain that stops progressing
/// (`CONSTELLATION_SHUTDOWN_STALL_S`, 120 s): a drain that keeps
/// progressing is not bounded at all, and a wait as long as that bound
/// killed the daemon of the latency250 benchmark mid-publish, before the
/// daemon itself could finish or give up. Override with
/// `CONSTELLATION_HARNESS_EXIT_TIMEOUT_S`; never shorter than
/// [`client_timeout`].
fn exit_timeout() -> Duration {
    let exit = Duration::from_secs(
        std::env::var("CONSTELLATION_HARNESS_EXIT_TIMEOUT_S")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &u64| *v > 0)
            .unwrap_or(600),
    );
    exit.max(client_timeout())
}

pub struct Client {
    pub name: String,
    pub backend: String,
    pub endpoint: String,
    #[allow(dead_code)]
    pub work: PathBuf,
    pub mnt: PathBuf,
    state: PathBuf,
    log: PathBuf,
    child: Option<Child>,
    /// Extra environment for the mount process (lease tuning etc.).
    env: Vec<(String, String)>,
    /// `--cache-size` override; `None` keeps the binary's default.
    cache_size: Option<u64>,
    write_mode: Option<String>,
    e2e: bool,
    web_ui_port: Option<u16>,
    /// Plan 38 Z2a: the daemon runs with `io_uring_setup(2)` refused by a
    /// seccomp filter (`crate::sandbox`).
    deny_io_uring: bool,
    /// Plan 38 Z2a: the daemon's `RLIMIT_AS`.
    address_space: Option<u64>,
}

/// The `constellation` binary under test.
pub fn constellation_bin() -> PathBuf {
    bin()
}

fn bin() -> PathBuf {
    std::env::var_os("CONSTELLATION_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            // target/release relative to the workspace root.
            let target = std::env::var_os("CARGO_TARGET_DIR")
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("target"));
            target.join("release/constellation")
        })
}

/// [`Client::without_env`]'s marker value.
const UNSET: &str = "\u{0}unset";

impl Client {
    /// Prepare a client working under `root` (not yet mounted).
    pub fn new(root: &Path, name: &str, endpoint: &str, backend: &str) -> Result<Self> {
        let work = root.join(name);
        let mnt = work.join("mnt");
        let state = work.join("state");
        std::fs::create_dir_all(&mnt)?;
        std::fs::create_dir_all(&state)?;
        // The daemon's filesystem, watched for write stalls while the
        // scenario runs (`hostlag::add_disk_probe`).
        crate::hostlag::add_disk_probe(&work);
        crate::sweep::claim(root);
        // Under verification (`crate::verify`) the logs outlive the
        // scenario's temp dir: its checks read them afterwards.
        let log =
            crate::verify::log_path_for(name, backend)?.unwrap_or_else(|| work.join("mount.log"));
        crate::verify::note_backend(backend);
        Ok(Self {
            name: name.to_string(),
            backend: backend.to_string(),
            endpoint: endpoint.to_string(),
            log,
            work,
            mnt,
            state,
            child: None,
            env: Vec::new(),
            cache_size: None,
            write_mode: None,
            e2e: false,
            web_ui_port: None,
            deny_io_uring: false,
            address_space: None,
        })
    }

    /// Give this client its own P2P identity, stored in its state dir.
    ///
    /// The binary's default key path is per-user
    /// (~/.config/constellation/node.key), so N clients on one host
    /// share one iroh key unless a scenario overrides it: every dial
    /// between them then fails with "Connecting to ourself is not
    /// supported" and the whole P2P fast path (forwards, handoffs,
    /// coop fetch) is silently dead. Real fleets have one node per
    /// machine and never hit this. Scenarios that exercise live
    /// multi-node P2P must opt in; scenarios written against the
    /// S3-only slow path deliberately keep the shared key (or set
    /// CONSTELLATION_P2P=off).
    pub fn with_own_node_key(self) -> Self {
        let key = self.state.join("node.key").display().to_string();
        self.with_env("CONSTELLATION_NODE_KEY", &key)
    }

    /// Extra env for this client's mount (e.g. a short lease TTL).
    pub fn with_env(mut self, key: &str, value: &str) -> Self {
        self.env.push((key.to_string(), value.to_string()));
        self
    }

    /// [`Self::with_env`] on a client already in place (takes effect on
    /// the next spawned command; a later value for the same key wins).
    pub fn set_env(&mut self, key: &str, value: &str) {
        self.env.push((key.to_string(), value.to_string()));
    }

    /// Undo [`Self::set_env`]: the next spawned command does not see
    /// `key` at all.
    pub fn unset_env(&mut self, key: &str) {
        self.env.retain(|(k, _)| k != key);
        self.env.push((key.to_string(), UNSET.to_string()));
    }

    /// Remove a variable the harness sets for every client by default
    /// (e.g. its short S3 retry budget), so the mount runs with the
    /// product default instead.
    pub fn without_env(self, key: &str) -> Self {
        self.with_env(key, UNSET)
    }

    /// Override `--cache-size` (bytes) at mount time.
    pub fn with_cache_size(mut self, bytes: u64) -> Self {
        self.cache_size = Some(bytes);
        self
    }

    pub fn with_write_mode(mut self, mode: &str) -> Self {
        self.write_mode = Some(mode.to_string());
        self
    }

    pub fn with_e2e(mut self) -> Self {
        self.e2e = true;
        crate::verify::note_e2e(&self.backend);
        self.env.push((
            "CONSTELLATION_PASSPHRASE".into(),
            "harness-correct-passphrase".into(),
        ));
        self
    }

    pub fn with_web_ui(mut self, port: u16) -> Self {
        self.web_ui_port = Some(port);
        self
    }

    /// Mount with `io_uring_setup(2)` refused (`EPERM`) by a seccomp
    /// filter on the daemon, as a container runtime's default profile
    /// refuses it; the daemon mounts through `crate::sandbox`'s
    /// `fusermount3` relay, since the filter needs `no_new_privs`.
    pub fn with_io_uring_denied(mut self) -> Self {
        self.deny_io_uring = true;
        self
    }

    /// Mount with the daemon's address space limited to `bytes`
    /// (`RLIMIT_AS`); `None` lifts it again.
    pub fn set_address_space_limit(&mut self, bytes: Option<u64>) {
        self.address_space = bytes;
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(bin());
        c.args(args)
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_DEFAULT_REGION", "us-east-1")
            // A direct endpoint goes through the load profile's proxy
            // while it injects S3 faults (`crate::load`).
            .env("AWS_ENDPOINT", crate::load::endpoint_for(&self.endpoint))
            .env("AWS_ALLOW_HTTP", "true")
            // Snappy cross-node propagation for multi-client scenarios.
            .env("CONSTELLATION_SYNC_INTERVAL_MS", "200")
            // Fail fast when toxiproxy cuts S3 so FUSE threads are not
            // stuck in object_store's default 180s retry budget.
            .env("REPLICIX_S3_MAX_RETRIES", "2")
            .env("REPLICIX_S3_RETRY_TIMEOUT_MS", "2000")
            // The daemon's log queue (plan 44) is large enough never to
            // drop: the log checkers read these logs, and a dropped line is
            // a check that could not see it. 128 MiB takes a 12 s sink
            // stall at 10 MB/s of logging; memory is taken only while lines
            // wait. Not `0` (the synchronous writer): the loaded runs are
            // where the blocking was found. A scenario may override it
            // (`log-sink-stall` drops on purpose).
            .env("CONSTELLATION_LOG_QUEUE_BYTES", HARNESS_LOG_QUEUE_BYTES);
        for (k, v) in &self.env {
            if v == UNSET {
                c.env_remove(k);
            } else {
                c.env(k, v);
            }
        }
        c
    }

    pub fn fs_create(&self) -> Result<()> {
        // Plan 21: `fs create` now takes a mandatory name positional. The
        // harness always drives mounts through explicit `--state-dir`/
        // `--s3` (never a registered name), so this registry row is
        // never read back — a fixed throwaway name is fine; it just
        // avoids letting the shared per-user registry file grow one row
        // per scenario run.
        let mut args = vec![
            "fs",
            "create",
            "harness",
            "--s3",
            &self.backend,
            "--chunk-size",
            "1048576",
        ];
        if self.e2e {
            args.push("--e2e");
        }
        let out = self.cmd(&args).output()?;
        if !out.status.success() {
            bail!("fs create failed: {}", String::from_utf8_lossy(&out.stderr));
        }
        Ok(())
    }

    /// Plan 30 §M10: `fs set epoch-slack` on this client's backend.
    pub fn fs_set_epoch_slack(&self, slack: u32) -> Result<()> {
        let slack = slack.to_string();
        let out = self
            .cmd(&[
                "fs",
                "set",
                "epoch-slack",
                "harness",
                &slack,
                "--s3",
                &self.backend,
            ])
            .output()?;
        if !out.status.success() {
            bail!(
                "fs set epoch-slack failed: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
        Ok(())
    }

    /// Change the E2E passphrase via `fs passwd`, without touching any
    /// mounted node. The target positional is a throwaway — `--s3` selects
    /// the backend directly (as everywhere else in the harness).
    pub fn passwd(&self, old: &str, new: &str) -> Result<()> {
        let out = self
            .cmd(&["fs", "passwd", "harness", "--s3", &self.backend])
            .env("CONSTELLATION_PASSPHRASE", old)
            .env("CONSTELLATION_NEW_PASSPHRASE", new)
            .output()?;
        if !out.status.success() {
            bail!("fs passwd failed: {}", String::from_utf8_lossy(&out.stderr));
        }
        Ok(())
    }

    pub fn assert_wrong_passphrase_rejected(&self) -> Result<()> {
        self.assert_passphrase_rejected("definitely-wrong")
    }

    /// A cold mount with `passphrase` must fail cleanly at keyring unlock.
    /// Used after `fs passwd` to prove the old passphrase no longer opens
    /// the filesystem.
    pub fn assert_passphrase_rejected(&self, passphrase: &str) -> Result<()> {
        let wrong_state = self.work.join(format!("rej-state-{passphrase}"));
        let wrong_mnt = self.work.join(format!("rej-mnt-{passphrase}"));
        std::fs::create_dir_all(&wrong_state)?;
        std::fs::create_dir_all(&wrong_mnt)?;
        let output = self
            .cmd(&[
                "mount",
                "/",
                wrong_mnt.to_str().unwrap(),
                "--s3",
                &self.backend,
                "--state-dir",
                wrong_state.to_str().unwrap(),
                "--foreground",
            ])
            .env("CONSTELLATION_PASSPHRASE", passphrase)
            .output()?;
        if output.status.success() {
            bail!("mount unexpectedly accepted passphrase {passphrase:?}");
        }
        let stderr = String::from_utf8_lossy(&output.stderr);
        if !stderr.contains("unlocking E2E keyring") {
            bail!("passphrase rejection was not clean: {stderr}");
        }
        Ok(())
    }

    pub fn mount(&mut self) -> Result<()> {
        self.mount_view(None, &[])
    }

    /// [`Self::mount`] that must have its mountpoint up within `within`
    /// (instead of `CONSTELLATION_HARNESS_MOUNT_TIMEOUT_S`). A mount that
    /// exits first fails with `mount died at startup` and the log tail
    /// (and the client is unmounted again); one still running at the
    /// deadline is killed and fails with `did not appear within`.
    pub fn mount_within(&mut self, within: Duration) -> Result<()> {
        self.mount_view_within(None, &[], within)
    }

    /// The daemon's pid, if mounted.
    pub fn pid(&self) -> Option<u32> {
        self.child.as_ref().map(|c| c.id())
    }

    /// `constellation status / --state-dir <state>` as a child process:
    /// the CLI path (not the socket shortcut of [`Self::control_status`]),
    /// for scenarios that test the CLI's own bounds.
    pub fn status_cli(&self) -> Result<std::process::Output> {
        Ok(self
            .cmd(&["status", "/", "--state-dir", self.state.to_str().unwrap()])
            .output()?)
    }

    /// `constellation release / --state-dir <state> [--dirs ..] [--wait]` as
    /// a child process (plan 46 M1.3 step 6).
    pub fn release_cli(&self, dirs: &[&str], wait: bool) -> Result<std::process::Output> {
        let mut args = vec!["release", "/", "--state-dir", self.state.to_str().unwrap()];
        if !dirs.is_empty() {
            args.push("--dirs");
            args.extend_from_slice(dirs);
        }
        if wait {
            args.push("--wait");
        }
        Ok(self.cmd(&args).output()?)
    }

    pub fn mount_view(&mut self, inner: Option<&str>, extra: &[&str]) -> Result<()> {
        self.mount_view_within(inner, extra, client_timeout())
    }

    fn mount_view_within(
        &mut self,
        inner: Option<&str>,
        extra: &[&str],
        within: Duration,
    ) -> Result<()> {
        if self.child.is_some() {
            bail!("{} already mounted", self.name);
        }
        // A previous incarnation's log is kept (`mount.log.<n>`): what a
        // daemon logged before a `kill -9` is the evidence of what it was
        // doing (a stalled FUSE request and its backtrace, EC2 campaign 7
        // B-2). `log_text` stays the current incarnation's.
        if self.log.metadata().is_ok_and(|m| m.len() > 0) {
            let n = self.log_files().len();
            let _ = std::fs::rename(&self.log, self.log.with_extension(format!("log.{n}")));
        }
        let logf = std::fs::File::create(&self.log)?;
        crate::verify::note_log_opened(&self.log);
        // Plan 21: `mount` now takes TARGET MOUNTPOINT as two positionals
        // (TARGET is a registry name, "name:/sub", or — as here, since
        // the harness always mounts ad-hoc via --state-dir/--s3 — a
        // literal inner path). The old single-positional "just the
        // mountpoint, root implied" shorthand is gone: root must be
        // spelled out as "/" explicitly.
        let mut args = vec![
            "mount".to_string(),
            inner.unwrap_or("/").to_string(),
            self.mnt.to_str().unwrap().to_string(),
            "--s3".to_string(),
            self.backend.clone(),
            "--state-dir".to_string(),
            self.state.to_str().unwrap().to_string(),
            // Keep direct process-lifetime control: `Client` owns the
            // child's pid, waits on it, signals it, etc. Daemonizing by
            // default (plan 21, step 5) would fork away from that pid.
            "--foreground".to_string(),
        ];
        args.extend(extra.iter().map(|arg| (*arg).to_string()));
        if let Some(bytes) = self.cache_size {
            args.push("--cache-size".to_string());
            args.push(bytes.to_string());
        }
        if let Some(mode) = &self.write_mode {
            args.push("--write-mode".to_string());
            args.push(mode.clone());
        }
        if let Some(port) = self.web_ui_port {
            args.push("--web-ui".to_string());
            args.push(port.to_string());
        }
        let arg_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
        let mut cmd = self.cmd(&arg_refs);
        self.sandbox(&mut cmd)?;
        crate::load::daemon_env(&self.name, &self.work, &self.env, &mut cmd);
        let child = cmd
            .stdout(Stdio::from(logf.try_clone()?))
            .stderr(Stdio::from(logf))
            .spawn_tied()
            .context("spawning mount")?;
        crate::load::daemon_spawned(
            &self.name,
            child.id(),
            &self.state,
            &self.mnt,
            &self.work,
            &self.env,
        );
        self.child = Some(child);
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if is_mountpoint(&self.mnt) {
                return Ok(());
            }
            if let Some(st) = self.child.as_mut().unwrap().try_wait()? {
                self.child = None;
                bail!(
                    "{} mount died at startup ({st}): {}",
                    self.name,
                    self.tail_log()
                );
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        if let Some(mut child) = self.child.take() {
            child.kill().ok();
            let _ = child.wait();
        }
        bail!(
            "{} mount did not appear within {within:?}: {}",
            self.name,
            self.tail_log()
        )
    }

    /// Applies [`Self::with_io_uring_denied`] and
    /// [`Self::set_address_space_limit`] to the daemon about to be spawned.
    fn sandbox(&self, cmd: &mut Command) -> Result<()> {
        use std::os::unix::process::CommandExt;
        if self.deny_io_uring {
            for (k, v) in crate::sandbox::Broker::get()?.env() {
                cmd.env(k, v);
            }
        }
        let (deny, limit) = (self.deny_io_uring, self.address_space);
        if deny || limit.is_some() {
            // SAFETY: both hooks make only async-signal-safe syscalls.
            // No log call in this closure (plan 44 §4.4): it runs in the forked
            // child, where the log mutex another thread of the daemon held at the
            // fork stays locked for good.
            unsafe {
                cmd.pre_exec(move || {
                    if let Some(bytes) = limit {
                        crate::sandbox::limit_address_space(bytes)?;
                    }
                    if deny {
                        crate::sandbox::deny_io_uring_setup()?;
                    }
                    Ok(())
                });
            }
        }
        Ok(())
    }

    /// The daemon's exit status, once it exits by itself (no unmount is
    /// made): within `within`, or the daemon is killed and this fails.
    pub fn wait_exit(&mut self, within: Duration) -> Result<std::process::ExitStatus> {
        let mut child = self.child.take().context("not mounted")?;
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        child.kill().ok();
        let _ = child.wait();
        bail!(
            "{} daemon did not exit within {within:?}: {}",
            self.name,
            self.tail_log()
        )
    }

    /// The FUSE connection number of this client's mount
    /// (`/sys/fs/fuse/connections/<n>`).
    pub fn fuse_connection(&self) -> Option<u32> {
        fuse_connection_of(&self.mnt)
    }

    /// Detach the dead mount a daemon left behind (after an abort or a
    /// crash), bounded.
    pub fn detach_dead_mount(&self) {
        detach_bounded(&self.mnt, Duration::from_secs(10));
    }

    pub fn snapshot_create(&self, selector: &str) -> Result<()> {
        self.control_command(&["snapshot", "create", selector])
    }

    pub fn snapshot_delete(&self, selector: &str) -> Result<()> {
        self.control_command(&["snapshot", "delete", selector])
    }

    /// `snapshot hold` (or `release`) of a selector or id, no owner.
    pub fn snapshot_hold(&self, selector: &str, held: bool) -> Result<()> {
        self.control_command(&["snapshot", if held { "hold" } else { "release" }, selector])
    }

    pub fn clone_snapshot(&self, selector: &str, destination: &str) -> Result<()> {
        self.control_command(&["clone", selector, destination])
    }

    /// `constellation snapshot <args> --state-dir …`, whatever its exit
    /// status: `(succeeded, stdout, stderr)`. Stdin is closed, so a
    /// confirmation prompt reads EOF and declines.
    pub fn snapshot_cli(&self, args: &[&str]) -> Result<(bool, String, String)> {
        let mut all = vec!["snapshot"];
        all.extend_from_slice(args);
        all.extend_from_slice(&["--state-dir", self.state.to_str().unwrap()]);
        let output = self.cmd(&all).output()?;
        Ok((
            output.status.success(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        ))
    }

    /// `snapshot ls / --json`: the daemon's snapshot records.
    pub fn snapshot_rows(&self) -> Result<Vec<serde_json::Value>> {
        let (ok, stdout, stderr) = self.snapshot_cli(&["ls", "/", "--json"])?;
        anyhow::ensure!(ok, "snapshot ls failed: {stdout}{stderr}");
        let value: serde_json::Value = serde_json::from_str(&stdout)
            .with_context(|| format!("parsing snapshot ls output: {stdout}"))?;
        Ok(value.as_array().cloned().unwrap_or_default())
    }

    /// How many snapshots the live daemon reports, via the control
    /// socket (`constellation snapshot ls`) rather than opening the
    /// metadata store's own file/directory from a second process —
    /// `fjall` (unlike SQLite/WAL) enforces single-process access with a
    /// lock file, so a harness-side read of a still-mounted node's
    /// replica must go through the daemon, not around it.
    pub fn snapshot_count(&self) -> Result<usize> {
        let output = self
            .cmd(&[
                "snapshot",
                "ls",
                "/",
                // Plan 32 §0.4 made the default a table; `--json` is the
                // shape this parses.
                "--json",
                "--state-dir",
                self.state.to_str().unwrap(),
            ])
            .output()?;
        anyhow::ensure!(
            output.status.success(),
            "snapshot ls failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let value: serde_json::Value =
            serde_json::from_slice(&output.stdout).with_context(|| {
                format!(
                    "parsing snapshot ls output: {}",
                    String::from_utf8_lossy(&output.stdout)
                )
            })?;
        Ok(value.as_array().map(Vec::len).unwrap_or(0))
    }

    pub fn replica_db(&self) -> PathBuf {
        self.state.join("meta.db")
    }

    /// `gc run` as a child whose stdout and stderr are read while it runs:
    /// a GC round logs more than a pipe holds (8 KiB on a host with many
    /// pipes), and a parent that waits for it first would wait for ever.
    pub fn gc_process(&self) -> Result<constellation_platform::drain::DrainedChild> {
        // "/" is a placeholder TARGET positional (plan 21): unregistered,
        // so `--s3`/`--state-dir` below are what actually get used.
        let args = vec![
            "gc",
            "run",
            "/",
            "--s3",
            &self.backend,
            "--state-dir",
            self.state.to_str().unwrap(),
        ];
        let child = self
            .cmd(&args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn_tied()?;
        Ok(constellation_platform::drain::DrainedChild::new(child))
    }

    pub fn gc_run(&self) -> Result<std::process::Output> {
        Ok(self.gc_process()?.wait_with_output()?)
    }

    /// Run one GC round inside this client's daemon over its control
    /// socket (what `constellation gc run` does when a daemon holds the
    /// state dir), without spawning a process. A scenario that holds a
    /// file open on a *frozen* (SIGSTOP'd) mount must use this: forking
    /// duplicates that FUSE fd and exec's close-on-exec sends the frozen
    /// daemon a `flush` the child then waits on, uninterruptibly.
    pub fn gc_run_control(&self) -> Result<serde_json::Value> {
        let result = self
            .control_call(
                "gc.run",
                serde_json::json!({"verify_only": false}),
                Duration::from_secs(300),
            )
            .map_err(|e| anyhow::anyhow!("gc run failed: {e:#}; log:\n{}", self.tail_log_n(60)))?;
        Ok(result["report"].clone())
    }

    pub fn fsck(&self, repair: bool) -> Result<std::process::Output> {
        let mut args = vec![
            "fsck",
            "/",
            "--s3",
            &self.backend,
            "--state-dir",
            self.state.to_str().unwrap(),
        ];
        if repair {
            args.push("--repair");
        }
        Ok(self.cmd(&args).output()?)
    }

    fn control_command(&self, prefix: &[&str]) -> Result<()> {
        let mut args: Vec<String> = prefix.iter().map(|arg| (*arg).to_string()).collect();
        args.push("--state-dir".into());
        args.push(self.state.display().to_string());
        let refs: Vec<&str> = args.iter().map(String::as_str).collect();
        let output = self.cmd(&refs).output()?;
        if !output.status.success() {
            bail!(
                "{} failed: {}{}",
                prefix.join(" "),
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        Ok(())
    }

    /// Clean unmount (flushes, exits the daemon).
    pub fn unmount(&mut self) -> Result<()> {
        self.record_daemon_census("unmount");
        let refused = unmount(&self.mnt, UnmountMode::Normal).err();
        if let Some(mut child) = self.child.take() {
            let deadline = Instant::now() + exit_timeout();
            while Instant::now() < deadline {
                if child.try_wait()?.is_some() {
                    return Ok(());
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            child.kill().ok();
            let released = release_killed(&mut child, &self.name, &self.mnt, KILLED_EXIT);
            bail!(
                "{} daemon did not exit after unmount within {:?}{}{}: {}",
                self.name,
                exit_timeout(),
                why_refused(refused),
                released
                    .err()
                    .map(|e| format!(" (and {e:#})"))
                    .unwrap_or_default(),
                self.tail_log()
            );
        }
        Ok(())
    }

    /// Unmount and return the daemon's exit status, which must arrive
    /// within `within` (the daemon is SIGKILLed and this fails otherwise).
    /// Unlike [`Self::unmount`], a daemon that exits non-zero is not an
    /// error here: the caller asserts on the status.
    pub fn unmount_exit(&mut self, within: Duration) -> Result<std::process::ExitStatus> {
        self.record_daemon_census("unmount");
        let refused = unmount(&self.mnt, UnmountMode::Normal).err();
        let mut child = self.child.take().context("not mounted")?;
        let deadline = Instant::now() + within;
        while Instant::now() < deadline {
            if let Some(status) = child.try_wait()? {
                return Ok(status);
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        child.kill().ok();
        let released = release_killed(&mut child, &self.name, &self.mnt, KILLED_EXIT);
        let _ = unmount(&self.mnt, UnmountMode::Lazy);
        bail!(
            "{} daemon did not exit within {within:?} of the unmount{}{}: {}",
            self.name,
            why_refused(refused),
            released
                .err()
                .map(|e| format!(" (and {e:#})"))
                .unwrap_or_default(),
            self.tail_log()
        )
    }

    /// Crash: SIGKILL the daemon, then clean up the dead mountpoint.
    pub fn kill9(&mut self) -> Result<()> {
        self.record_daemon_census("kill9");
        self.flush_log_before_kill();
        let mut child = self.child.take().context("not mounted")?;
        kill9(&mut child).context("SIGKILL")?;
        let released = release_killed(&mut child, &self.name, &self.mnt, KILLED_EXIT);
        // The kernel keeps a dead FUSE mount around; detach it.
        let _ = unmount(&self.mnt, UnmountMode::Lazy);
        released.map(|_| ())
    }

    /// [`Self::kill9`] that requires the process to be gone within
    /// `within`: how long it took. A `kill -9`ed daemon whose last thread
    /// is wedged in the kernel (EC2 campaign 6 B-1: inside a FUSE
    /// reverse-invalidation write, behind a request it can no longer
    /// answer) stays a zombie instead; that fails with the zombie's
    /// thread states and `wchan`s — after aborting its FUSE connection so
    /// the mount, the zombie and the lock are cleaned up all the same.
    pub fn kill9_within(&mut self, within: Duration) -> Result<Duration> {
        self.record_daemon_census("kill9");
        self.flush_log_before_kill();
        let mut child = self.child.take().context("not mounted")?;
        let pid = child.id();
        kill9(&mut child).context("SIGKILL")?;
        let t = Instant::now();
        let mut exited = false;
        while t.elapsed() < within {
            if child.try_wait()?.is_some() {
                exited = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let took = t.elapsed();
        let diagnosis = if exited {
            None
        } else {
            Some(zombie_diagnosis(pid))
        };
        let released = if exited {
            None
        } else {
            // Release it: abort the connection of its mount, which ends
            // the requests its wedged thread waits behind.
            release_killed(&mut child, &self.name, &self.mnt, Duration::ZERO).err()
        };
        // The kernel keeps a dead FUSE mount around; detach it (bounded:
        // a detach of a wedged mount would itself hang).
        detach_bounded(&self.mnt, Duration::from_secs(10));
        match diagnosis {
            None => Ok(took),
            Some(d) => bail!(
                "{} (pid {pid}) did not exit within {within:?} of kill -9: {d}{}",
                self.name,
                released.map(|e| format!("; {e:#}")).unwrap_or_default()
            ),
        }
    }

    /// The barrier before a `kill -9` (plan 44 §5.4, verification on): a
    /// `kill -9` loses what the daemon's log writer has queued, which the
    /// checkers that read the log would take for lines that were never
    /// logged. One `node.logs.flush` round trip (500 ms for the writer,
    /// 1.5 s for the call) leaves the same microsecond window between an
    /// op's commit and its log line as before the queue. What a flush
    /// cannot write, a call that fails, and a stopped daemon (which cannot
    /// answer) are noted as a partial tail ([`crate::verify::note_kill_tail`]):
    /// a note, not a violation, because a killed process's last lines are
    /// not a property of the daemon.
    fn flush_log_before_kill(&self) {
        if !crate::verify::enabled() {
            return;
        }
        let Some(pid) = self.pid().filter(|pid| crate::load::alive(*pid)) else {
            // Nothing to ask: a daemon that is already gone took its queue
            // with it, whatever this call does.
            return;
        };
        let tail = if crate::load::proc_state(pid) == Some('T') {
            Some((0, "the daemon is stopped".to_string()))
        } else {
            match self.control_call(
                "node.logs.flush",
                serde_json::json!({"within_ms": 500}),
                Duration::from_millis(1_500),
            ) {
                Ok(report) if report["complete"] == true => None,
                Ok(report) => Some((
                    report["unwritten_lines"].as_u64().unwrap_or(0),
                    "its log sink did not take the queue within 500 ms".to_string(),
                )),
                Err(e) => Some((0, format!("no answer to node.logs.flush: {e:#}"))),
            }
        };
        if let Some((unwritten, why)) = tail {
            crate::verify::note_kill_tail(&self.name, &self.log, unwritten, &why);
        }
    }

    /// Freeze the daemon (SIGSTOP): the process stays alive with its
    /// mount and unshipped journal intact but stops renewing its lease —
    /// the "unreachable holder" case from DESIGN.md §4.
    pub fn pause(&self) -> Result<()> {
        let pid = self.pid().context("not mounted")?;
        crate::load::note_scenario_pause(pid, true);
        constellation_platform::native()
            .process
            .suspend(pid)
            .with_context(|| format!("suspending {pid}"))
    }

    /// Thaw a paused daemon (SIGCONT).
    pub fn resume(&self) -> Result<()> {
        let pid = self.pid().context("not mounted")?;
        crate::load::note_scenario_pause(pid, false);
        constellation_platform::native()
            .process
            .resume(pid)
            .with_context(|| format!("resuming {pid}"))
    }

    #[allow(dead_code)]
    pub fn is_mounted(&self) -> bool {
        self.child.is_some() && is_mountpoint(&self.mnt)
    }

    /// Current resident set size of the daemon process, read from
    /// `/proc/<pid>/status` (`VmRSS`). Used by `big-file-write` to prove
    /// RSS stays flat regardless of the size of the file being written
    /// (plan 07's exit criterion).
    pub fn rss_bytes(&self) -> Result<u64> {
        let pid = self.child.as_ref().context("not mounted")?.id();
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
            .with_context(|| format!("reading /proc/{pid}/status"))?;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: u64 = rest
                    .trim()
                    .trim_end_matches(" kB")
                    .trim()
                    .parse()
                    .with_context(|| format!("parsing VmRSS line {line:?}"))?;
                return Ok(kb * 1024);
            }
        }
        bail!("no VmRSS line in /proc/{pid}/status")
    }

    pub fn tail_log(&self) -> String {
        self.tail_log_n(15)
    }

    /// The whole mount log (every mount of this client appends to it).
    pub fn log_text(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Every incarnation's log, oldest first (`mount.log.1`, ... then
    /// `mount.log`, the current one).
    pub fn log_files(&self) -> Vec<PathBuf> {
        let Some(dir) = self.log.parent() else {
            return Vec::new();
        };
        let mut rotated: Vec<(usize, PathBuf)> = std::fs::read_dir(dir)
            .map(|entries| {
                entries
                    .flatten()
                    .filter_map(|e| {
                        let name = e.file_name().to_string_lossy().into_owned();
                        let n = name.strip_prefix("mount.log.")?.parse::<usize>().ok()?;
                        Some((n, e.path()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        rotated.sort();
        let mut out: Vec<PathBuf> = rotated.into_iter().map(|(_, p)| p).collect();
        if self.log.exists() {
            out.push(self.log.clone());
        }
        out
    }

    pub fn tail_log_n(&self, n: usize) -> String {
        std::fs::read_to_string(&self.log)
            .map(|s| {
                let lines: Vec<&str> = s.lines().rev().take(n).collect();
                lines.into_iter().rev().collect::<Vec<_>>().join("\n")
            })
            .unwrap_or_default()
    }

    /// Wipe the local chunk cache (keeps metadata) — forces S3 reads.
    pub fn drop_cache(&self) -> Result<()> {
        let cache = self.state.join("cache");
        if cache.exists() {
            std::fs::remove_dir_all(&cache)?;
        }
        Ok(())
    }

    /// This client's state directory (plan 30 §M4: the poison scenario
    /// removes a pending chunk from `<state>/cache`).
    pub fn state_dir(&self) -> &Path {
        &self.state
    }

    /// Call one control method (plan 31 C5) on this client's daemon, found
    /// through its state dir's `control.path`, with raw JSON params; the
    /// method's result, or the daemon's refusal as the error (its message).
    pub fn control_call(
        &self,
        method: &str,
        params: serde_json::Value,
        within: Duration,
    ) -> Result<serde_json::Value> {
        control_call_at(&self.state, method, params, within)
    }

    /// [`Self::control_call`] with the default 60 s bound.
    pub fn control(&self, method: &str, params: serde_json::Value) -> Result<serde_json::Value> {
        self.control_call(method, params, Duration::from_secs(60))
    }

    /// `node.status`: the status report.
    pub fn control_status(&self) -> Result<serde_json::Value> {
        self.control_call(
            "node.status",
            serde_json::json!({}),
            Duration::from_secs(10),
        )
    }

    /// Trigger one prune pass via the control socket (plan 22).
    pub fn prune_run(&self, dry_run: bool) -> Result<serde_json::Value> {
        self.control_call(
            "prune.run",
            serde_json::json!({"path": null, "dry_run": dry_run}),
            Duration::from_secs(30),
        )
        .map_err(|e| anyhow::anyhow!("prune run failed: {e:#}; log:\n{}", self.tail_log_n(80)))
    }

    pub fn reintegrate(&self) -> Result<()> {
        self.control_call(
            "node.reintegrate",
            serde_json::json!({}),
            Duration::from_secs(30),
        )
        .map_err(|e| {
            anyhow::anyhow!("reintegration failed: {e:#}; log:\n{}", self.tail_log_n(80))
        })?;
        Ok(())
    }

    pub fn set_write_mode(&self, mode: &str) -> Result<()> {
        self.control("node.set_write_mode", serde_json::json!({"mode": mode}))
            .context("write-mode switch failed")?;
        Ok(())
    }

    pub fn set_quota(&self, max_bytes: Option<u64>) -> Result<()> {
        self.control("quota.set", serde_json::json!({"max_bytes": max_bytes}))
            .context("set_quota failed")?;
        Ok(())
    }

    pub fn get_quota(&self) -> Result<(Option<u64>, u64)> {
        let q = self
            .control_call("quota.get", serde_json::json!({}), Duration::from_secs(10))
            .context("get_quota failed")?;
        Ok((
            q["max_bytes"].as_u64(),
            q["used_bytes"].as_u64().unwrap_or(0),
        ))
    }

    /// Permanently leave the cluster (self), or admin-retire `node_id`.
    pub fn leave(&mut self, node_id: Option<u64>, force: bool) -> Result<()> {
        let mut args = vec![
            "leave".to_string(),
            "/".to_string(), // placeholder TARGET (plan 21); --state-dir below wins
            "--state-dir".into(),
            self.state.display().to_string(),
        ];
        if let Some(id) = node_id {
            args.push("--node-id".into());
            args.push(id.to_string());
        }
        if force {
            args.push("--force".into());
        }
        let arg_refs: Vec<&str> = args.iter().map(|s| s.as_str()).collect();
        let out = self.cmd(&arg_refs).output()?;
        if !out.status.success() {
            bail!(
                "leave failed: {}\n{}",
                String::from_utf8_lossy(&out.stderr),
                String::from_utf8_lossy(&out.stdout)
            );
        }
        // Self-leave triggers fusermount; wait for the daemon to exit.
        if node_id.is_none() {
            if let Some(mut child) = self.child.take() {
                let deadline = Instant::now() + exit_timeout();
                while Instant::now() < deadline {
                    if child.try_wait()?.is_some() {
                        return Ok(());
                    }
                    std::thread::sleep(Duration::from_millis(100));
                }
                child.kill().ok();
                bail!(
                    "{} daemon did not exit after leave within {:?}",
                    self.name,
                    exit_timeout()
                );
            }
        }
        Ok(())
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.record_daemon_census("drop");
        if let Some(mut child) = self.child.take() {
            let _ = unmount(&self.mnt, UnmountMode::Normal);
            let _ = child.kill();
            let _ = child.wait();
        }
        self.record_transport_census();
    }
}

/// The scenario `harness run` is running, for [`TRANSPORT_CENSUS_ENV`].
static SCENARIO: std::sync::Mutex<String> = std::sync::Mutex::new(String::new());

/// `harness run` names the scenario it starts (the transport census's
/// first column).
pub fn set_scenario(name: &str) {
    *SCENARIO.lock().unwrap_or_else(|e| e.into_inner()) = name.to_string();
}

/// The scenario [`set_scenario`] named last (empty before any).
pub fn scenario() -> String {
    SCENARIO.lock().unwrap_or_else(|e| e.into_inner()).clone()
}

/// Plan 38 Z2c: a file each client appends one line per FUSE mount its
/// daemons made to, when it is dropped — `scenario client transport
/// reason` (`-` for no fallback), from the daemon's own per-mount
/// `FUSE transport` record — so a matrix run can say how many of its
/// mounts ended up on each transport (`tests/transport-matrix.sh` sums it
/// per leg).
pub const TRANSPORT_CENSUS_ENV: &str = "CONSTELLATION_HARNESS_TRANSPORT_CENSUS";

/// `key=value` of a tracing line (quotes and ANSI styling stripped).
pub(crate) fn log_field(line: &str, key: &str) -> Option<String> {
    let plain: String = {
        let mut out = String::with_capacity(line.len());
        let mut chars = line.chars();
        while let Some(c) = chars.next() {
            if c == '\u{1b}' {
                for c in chars.by_ref() {
                    if c.is_ascii_alphabetic() {
                        break;
                    }
                }
            } else {
                out.push(c);
            }
        }
        out
    };
    let at = plain.find(&format!(" {key}="))? + key.len() + 2;
    let value = plain[at..].split_whitespace().next()?;
    Some(value.trim_matches('"').to_string())
}

/// A file each client appends one line to just before its daemon is
/// unmounted or killed — `scenario client when transports depths
/// lock_wait_downgrades_total cpu_s` (`when`: `unmount`, `kill9`, `drop`;
/// the per-mount fields comma-separated; `cpu_s` the daemon's
/// `utime + stime` so far, `-` if unreadable) — read from the live
/// daemon's `node.status` and `/proc`, so a run can say how many blocking
/// lock requests the ring's lock-wait budget served as non-blocking and
/// what the daemons cost (plan 38 Z2c; the 2026-10-05 decision's
/// measurement). Off unless set: the status call costs a round trip (at
/// most 2 s on a frozen daemon, which then records nothing) before the
/// unmount or the kill.
pub const DAEMON_CENSUS_ENV: &str = "CONSTELLATION_HARNESS_DAEMON_CENSUS";

impl Client {
    fn record_daemon_census(&self, when: &str) {
        let Some(path) = std::env::var_os(DAEMON_CENSUS_ENV) else {
            return;
        };
        let Some(pid) = self.pid() else {
            return;
        };
        let Ok(status) =
            self.control_call("node.status", serde_json::json!({}), Duration::from_secs(2))
        else {
            return;
        };
        let fuse = &status["fuse"];
        let mounts = fuse["mounts"].as_array().cloned().unwrap_or_default();
        let field = |key: &str| {
            mounts
                .iter()
                .map(|m| match &m[key] {
                    serde_json::Value::String(s) => s.clone(),
                    v => v.to_string(),
                })
                .collect::<Vec<_>>()
                .join(",")
        };
        let scenario = SCENARIO.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let cpu_s = crate::csi_meta_ladder::cpu_ticks(pid)
            .map(|t| format!("{:.2}", t as f64 / crate::csi_meta_ladder::clk_tck()))
            .unwrap_or_else(|| "-".into());
        let row = format!(
            "{}\t{}\t{when}\t{}\t{}\t{}\t{cpu_s}\n",
            if scenario.is_empty() { "-" } else { &scenario },
            self.name,
            field("transport"),
            field("uring_queue_depth"),
            fuse["lock_wait_downgrades_total"]
        );
        use std::io::Write;
        let appended = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| f.write_all(row.as_bytes()));
        if let Err(e) = appended {
            eprintln!(
                "!!! DAEMON CENSUS: cannot append {}'s row to {} ({DAEMON_CENSUS_ENV}): {e}",
                self.name,
                std::path::Path::new(&path).display()
            );
        }
    }

    fn record_transport_census(&self) {
        let Some(path) = std::env::var_os(TRANSPORT_CENSUS_ENV) else {
            return;
        };
        let scenario = SCENARIO.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut rows = String::new();
        for log in self.log_files() {
            let Ok(text) = std::fs::read_to_string(&log) else {
                continue;
            };
            for line in text.lines().filter(|l| l.contains("FUSE transport")) {
                let Some(transport) = log_field(line, "transport") else {
                    continue;
                };
                let reason = log_field(line, "fallback_reason").unwrap_or_else(|| "-".into());
                rows.push_str(&format!(
                    "{}\t{}\t{transport}\t{reason}\n",
                    if scenario.is_empty() { "-" } else { &scenario },
                    self.name
                ));
            }
        }
        if rows.is_empty() {
            return;
        }
        use std::io::Write;
        // A census that silently lost rows reads as "no mounts on this
        // transport", which is exactly the wrong conclusion for a matrix
        // leg; so a failed append is loud here and fails the run at the
        // end (`transport_census_failed`), even if every scenario passed.
        let appended = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| f.write_all(rows.as_bytes()));
        if let Err(e) = appended {
            CENSUS_WRITE_FAILED.store(true, std::sync::atomic::Ordering::SeqCst);
            eprintln!(
                "!!! TRANSPORT CENSUS: cannot append {}'s rows to {} ({TRANSPORT_CENSUS_ENV}): {e}; \
                 this run's census is incomplete and the run will exit non-zero",
                self.name,
                std::path::Path::new(&path).display()
            );
        }
    }
}

/// Set when an append to the transport census failed mid-run: `harness
/// run` then exits non-zero after its summary, so an incomplete census is
/// never mistaken for a complete one.
static CENSUS_WRITE_FAILED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether any client failed to append its rows to the transport census
/// during this process (see [`CENSUS_WRITE_FAILED`]).
pub fn transport_census_failed() -> bool {
    CENSUS_WRITE_FAILED.load(std::sync::atomic::Ordering::SeqCst)
}

/// `harness run`'s startup check of [`TRANSPORT_CENSUS_ENV`]: when it is
/// set, the file must be creatable and appendable now, before any
/// scenario runs, rather than each client's drop finding out later.
///
/// The case this exists for: with `fs.protected_regular=1` (the default
/// on Fedora and others), a regular file in a sticky world-writable
/// directory such as `/tmp` that belongs to another user cannot be
/// opened with `O_CREAT` even by root. A root run pointed at a census a
/// user run left in `/tmp` used to write nothing and say nothing.
pub fn check_transport_census() -> anyhow::Result<()> {
    use anyhow::Context;
    let Some(path) = std::env::var_os(TRANSPORT_CENSUS_ENV) else {
        return Ok(());
    };
    let path = std::path::PathBuf::from(path);
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| {
            format!(
                "{TRANSPORT_CENSUS_ENV}={}: cannot open the transport census for appending. \
                 If it is another user's file in a sticky directory such as /tmp, \
                 fs.protected_regular forbids opening it with O_CREAT, even as root; \
                 point the census at a path under this run's own results directory \
                 (tests/transport-matrix.sh uses $RESULTS_DIR/<transport>.census.tsv)",
                path.display()
            )
        })?;
    Ok(())
}

/// What `/proc` says about a process that did not exit after `kill -9`:
/// its state and thread count, and every thread's state and `wchan`
/// (readable without root, unlike `stack`).
fn zombie_diagnosis(pid: u32) -> String {
    let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let mut out = String::new();
    for key in ["State:", "Threads:", "SigPnd:", "ShdPnd:"] {
        if let Some(line) = status.lines().find(|l| l.starts_with(key)) {
            out.push_str(
                line.split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .as_str(),
            );
            out.push_str("; ");
        }
    }
    if out.is_empty() {
        return format!("/proc/{pid} is gone (reaped by someone else?)");
    }
    // Only `status`, `comm` and `wchan`: reading a task's `stat` can
    // block behind the very thing being diagnosed (`do_task_stat` takes
    // locks a thread stuck in the kernel may hold).
    if let Ok(tasks) = std::fs::read_dir(format!("/proc/{pid}/task")) {
        for task in tasks.flatten() {
            let tid = task.file_name().to_string_lossy().into_owned();
            let state = std::fs::read_to_string(task.path().join("status"))
                .ok()
                .and_then(|s| {
                    s.lines()
                        .find(|l| l.starts_with("State:"))
                        .map(|l| l.trim_start_matches("State:").trim().to_string())
                })
                .unwrap_or_else(|| "?".into());
            let comm = std::fs::read_to_string(task.path().join("comm")).unwrap_or_default();
            let wchan = std::fs::read_to_string(task.path().join("wchan")).unwrap_or_default();
            out.push_str(&format!(
                "thread {tid} ({}): {state} in {}; ",
                comm.trim(),
                wchan.trim()
            ));
        }
    }
    out
}

/// How long a killed daemon gets to exit before [`release_killed`] aborts
/// its connection: its zombie reaper aborts a wedged one after ~2.5 s.
const KILLED_EXIT: Duration = Duration::from_secs(5);

/// Every killed daemon the harness itself had to release
/// ([`release_killed`]) in this process: `scenario: client (pid): what
/// /proc said`.
static RELEASED_BY_HARNESS: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The killed daemons the harness had to release itself, because neither
/// they nor their zombie reapers did (see [`release_killed`]); `harness
/// run` reports them after its summary.
pub fn released_by_harness() -> Vec<String> {
    RELEASED_BY_HARNESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()
}

/// Wait up to `within` for a `SIGKILL`ed daemon to exit. One that stays a
/// zombie — a thread wedged in a notification on its own FUSE connection,
/// behind a request it can no longer answer (`constellation_engine::
/// kernel_inval`'s module doc) — and that its reaper did not release is
/// released here by aborting the connection of `mnt`, then waited for
/// again (bounded): a plain `wait` would block the harness for good, and
/// so would every later access to the mount. Such a release is never
/// silent: it is printed with what `/proc` said about the zombie, and
/// counted ([`released_by_harness`]) — a reaper that no longer works
/// would otherwise only show in `fuse-inval-storm`. `Ok(true)`: it exited
/// unaided; `Ok(false)`: released by the abort; an error when it is still
/// there after it.
fn release_killed(child: &mut Child, name: &str, mnt: &Path, within: Duration) -> Result<bool> {
    let t = Instant::now();
    while t.elapsed() < within {
        if !matches!(child.try_wait(), Ok(None)) {
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let pid = child.id();
    let diagnosis = zombie_diagnosis(pid);
    let connection = fuse_connection_of(mnt);
    let aborted = connection.map(|n| constellation_platform::native().mounts.abort_fuse(n));
    let line = format!(
        "{}: {name} (pid {pid}) was still there {within:?} after kill -9 and its zombie reaper          had not released it; the harness aborted FUSE connection {} of {} ({}): {diagnosis}",
        SCENARIO.lock().unwrap_or_else(|e| e.into_inner()),
        connection.map_or("-".into(), |n| n.to_string()),
        mnt.display(),
        match &aborted {
            None => "no connection mounted there".to_string(),
            Some(Ok(())) => "aborted".to_string(),
            Some(Err(e)) => format!("abort failed: {e}"),
        },
    );
    eprintln!("!!! HARNESS RELEASED A WEDGED DAEMON: {line}");
    RELEASED_BY_HARNESS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .push(line);
    let t = Instant::now();
    while t.elapsed() < Duration::from_secs(10) {
        if !matches!(child.try_wait(), Ok(None)) {
            return Ok(false);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    bail!(
        "{name} (pid {pid}) is still there 10 s after the harness aborted its FUSE connection: {}",
        zombie_diagnosis(pid)
    )
}

/// The FUSE connection number of the mount at `mountpoint` (Linux:
/// `/sys/fs/fuse/connections/<n>`), from the host's mount table.
pub(crate) fn fuse_connection_of(mountpoint: &Path) -> Option<u32> {
    constellation_platform::native()
        .mounts
        .list()
        .ok()?
        .into_iter()
        .filter(|m| m.mountpoint == mountpoint)
        .find_map(|m| m.fuse_connection())
}

/// Unmount `mnt` through the host's mount service (Linux: the setuid
/// `fusermount3`, as the harness always ran it).
fn unmount(mnt: &Path, mode: UnmountMode) -> std::io::Result<()> {
    constellation_platform::native().mounts.unmount(mnt, mode)
}

/// For the report of a daemon that did not exit: a refused unmount (the mount is
/// busy) left it serving.
fn why_refused(refused: Option<std::io::Error>) -> String {
    refused.map_or(String::new(), |e| format!(" (the unmount failed: {e})"))
}

/// A lazy detach of `mnt` that gives up after `bound` (a detach of a
/// wedged mount can itself hang). The helper is a child process, killed at
/// the bound: a detach left running (or a thread falling through to the
/// mount service's other fallbacks) could complete later and detach the
/// *next* mount at the same path. Not [`TiedSpawn::spawn_tied`]:
/// `fusermount3` is setuid, which clears the death signal, and it is
/// killed at the bound anyway.
fn detach_bounded(mnt: &Path, bound: Duration) {
    let Ok(mut fm) = Command::new("fusermount3")
        .args(["-u", "-z"])
        .arg(mnt)
        .spawn()
    else {
        return;
    };
    let t = Instant::now();
    while t.elapsed() < bound && matches!(fm.try_wait(), Ok(None)) {
        std::thread::sleep(Duration::from_millis(50));
    }
    if matches!(fm.try_wait(), Ok(None)) {
        let _ = fm.kill();
        let _ = fm.wait();
    }
}

/// SIGKILL the daemon, through the host's process service (a daemon that
/// has already exited is already dead: `Ok`, as `Child::kill` says).
fn kill9(child: &mut Child) -> std::io::Result<()> {
    if matches!(child.try_wait(), Ok(Some(_))) {
        return Ok(());
    }
    constellation_platform::native().process.kill(child.id())
}

/// Whether `p` is a mountpoint whose filesystem answers, as `mountpoint
/// -q` has always said: it `stat(2)`s the path first, so a dead FUSE mount
/// (`ENOTCONN`) is not one, and a mount whose daemon has not answered
/// `FUSE_INIT` yet is waited for, not reported up early.
pub(crate) fn is_mountpoint(p: &Path) -> bool {
    std::fs::metadata(p).is_ok()
        && constellation_platform::native()
            .mounts
            .is_mountpoint(p)
            .unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A daemon that accepts and never answers (a frozen one looks the
    /// same from outside): the error names the node and the socket, and
    /// the daemon's threads are kept for the next look.
    #[test]
    fn a_control_call_that_gets_no_answer_names_the_node_and_keeps_the_threads() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("node-b").join("state");
        std::fs::create_dir_all(&state).unwrap();
        let sock = root.path().join("c.sock");
        let listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        constellation_control::transport::record_socket(&state, &sock).unwrap();
        let mute = std::thread::spawn(move || {
            // Accept and hold: nobody answers a Hello.
            let held = listener.accept().map(|(s, _)| s);
            std::thread::sleep(Duration::from_millis(1500));
            drop(held);
        });
        let err = control_call_at(
            &state,
            "node.status",
            serde_json::json!({}),
            Duration::from_millis(400),
        )
        .unwrap_err()
        .to_string();
        mute.join().unwrap();
        assert!(err.contains("node.status on node-b"), "{err}");
        assert!(err.contains(&sock.display().to_string()), "{err}");
        assert!(err.contains("threads:"), "{err}");
        let kept: Vec<_> = std::fs::read_dir(root.path().join("node-b"))
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("control-timeout-node-status-")
            })
            .collect();
        assert_eq!(kept.len(), 1, "{err}");
        let text = std::fs::read_to_string(kept[0].path()).unwrap();
        assert!(text.contains("# raw") && text.contains("comm:"), "{text}");
        assert!(err.contains(&kept[0].path().display().to_string()), "{err}");
    }

    /// The pid lookup of a daemon that does not accept never blocks: with
    /// the listener's backlog full a blocking connect waits for ever; the
    /// pid file answers instead.
    #[test]
    fn the_daemons_pid_is_found_without_waiting_on_a_full_backlog() {
        let root = tempfile::tempdir().unwrap();
        let state = root.path().join("node-c").join("state");
        std::fs::create_dir_all(&state).unwrap();
        let sock = root.path().join("full.sock");
        // A listener whose backlog (of 0, so one queued connection) is
        // full and never drained.
        // SAFETY: plain syscalls on a fresh socket we own.
        let listener = unsafe {
            use std::os::fd::FromRawFd;
            use std::os::unix::ffi::OsStrExt;
            let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
            assert!(fd >= 0);
            let mut addr: libc::sockaddr_un = std::mem::zeroed();
            addr.sun_family = libc::AF_UNIX as libc::sa_family_t;
            for (d, b) in addr.sun_path.iter_mut().zip(sock.as_os_str().as_bytes()) {
                *d = *b as libc::c_char;
            }
            assert_eq!(
                libc::bind(
                    fd,
                    (&addr as *const libc::sockaddr_un).cast(),
                    std::mem::size_of::<libc::sockaddr_un>() as libc::socklen_t
                ),
                0
            );
            assert_eq!(libc::listen(fd, 0), 0);
            std::os::fd::OwnedFd::from_raw_fd(fd)
        };
        let mut held = Vec::new();
        // Fill the backlog (non-blocking, so this loop ends).
        while let Some(s) = connect_nonblocking(&sock) {
            held.push(s);
            assert!(held.len() < 64, "the backlog never filled");
        }
        std::fs::write(state.join("daemon.pid"), "4242\n").unwrap();
        let started = Instant::now();
        assert_eq!(daemon_pid_of(&state, &sock), Some(4242));
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the lookup waited on a full backlog"
        );
        drop((held, listener));
    }

    /// No recorded socket: the error says which state dir was looked in.
    #[test]
    fn a_state_dir_without_a_recorded_socket_is_named() {
        let root = tempfile::tempdir().unwrap();
        let err = control_call_at(
            root.path(),
            "node.status",
            serde_json::json!({}),
            Duration::from_millis(100),
        )
        .unwrap_err();
        assert!(format!("{err:#}").contains(&root.path().display().to_string()));
    }
}
