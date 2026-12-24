//! The state dir's `daemon.lock`, and what a new `mount` does when it
//! finds the lock held by a daemon that does not answer (EC2 campaign 6,
//! finding B-1).
//!
//! `mount` takes `daemon.lock` (`flock`) to decide between becoming the
//! daemon and attaching to the one that holds it. The lock and the
//! control socket belong to the holder's file table, and a file table
//! outlives `kill -9` for as long as *any* thread of the process is still
//! in the kernel: a thread stuck in an uninterruptible wait (a FUSE
//! request against a connection that is only aborted when the very file
//! table it is waiting in closes, a hung disk) keeps the whole table —
//! lock, listener, `/dev/fuse` — alive while the process is a zombie
//! (`State: Z`, `Threads: 2`, SIGKILL pending) that will never run user
//! code again. A remount then found the lock held, connected to the
//! listener (the kernel accepts for a listener nobody serves), and waited
//! forever for an answer that could not come; so did every `status`.
//!
//! The rule now: a lock holder that does not answer a bounded ping is
//! classified from what the kernel reports about it (`/proc` on Linux,
//! read by `constellation_platform`'s `Process::facts`; the decision
//! itself, [`classify`], stays here and is pure). Only a holder the
//! kernel itself says can never run again — thread-group leader a zombie
//! *and* (SIGKILL pending or every remaining thread already past
//! `exit_mm`) — is taken over:
//! its `daemon.lock` inode is unlinked (the zombie keeps its lock on the
//! orphan inode), the stale control socket (and `control.path`)/`daemon.pid` are removed, and
//! the caller takes a fresh lock. Anything alive (running, sleeping,
//! stopped by SIGSTOP, or a zombie leader whose other threads could still
//! run) is never taken over: the mount fails within a bound, naming the
//! pid and its state. Safety never depends on a liveness guess: the only
//! takeover is of a process the kernel has already killed.

use anyhow::{bail, Context, Result};
use constellation_platform::{native, ProcessFacts, UnmountMode};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub const LOCK_NAME: &str = "daemon.lock";
/// A second lock, never rotated, that serialises takeovers so two
/// concurrent mounts cannot both unlink-and-recreate `daemon.lock` and
/// end up as two daemons on one state dir.
const TAKEOVER_MUTEX: &str = "daemon.takeover.lock";

/// What the kernel says about the process holding `daemon.lock`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Holder {
    /// A process that can still run: attach to it, or fail; never take
    /// its state dir.
    Live {
        pid: u32,
        state: String,
        name: String,
    },
    /// A process that can never run user code again, still holding the
    /// lock only because one thread is stuck in the kernel on its way
    /// out.
    Wedged { pid: u32, name: String, why: String },
    /// The holder could not be identified (no `/proc`, another pid
    /// namespace, the lock released meanwhile).
    Unknown { detail: String },
}

impl std::fmt::Display for Holder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Holder::Live { pid, state, name } => {
                write!(f, "pid {pid} ({name}, state {state}) is alive")
            }
            Holder::Wedged { pid, name, why } => {
                write!(f, "pid {pid} ({name}) can never run again: {why}")
            }
            Holder::Unknown { detail } => write!(f, "holder unknown: {detail}"),
        }
    }
}

/// Identify and classify whoever holds `daemon.lock` in `state_dir`.
pub fn holder(state_dir: &Path) -> Holder {
    holder_among(state_dir, &lock_holder_pids(&state_dir.join(LOCK_NAME)))
}

/// [`holder`], `candidates` being the pids `/proc/locks` names.
///
/// `Wedged` allows a takeover, so it takes more than a process that is dead:
/// it must be seen to hold the lock. `daemon.pid` outlives its daemon, and
/// `/proc/locks` can overlook a lock: a new daemon that hasn't written its own
/// pid yet may be the holder. `/proc/locks` also names who took the lock, which
/// for a background mount is the command that started the daemon and is gone:
/// the daemon's own files show it. What can't be seen (another pid namespace, no
/// permission, a process just gone) is `Unknown`.
fn holder_among(state_dir: &Path, candidates: &[u32]) -> Holder {
    let lock = state_dir.join(LOCK_NAME);
    // (Each process is seen to hold the lock before its state is read: found
    // dead then, it was dead or let go of it. The other way round, a new
    // process with the same pid could have taken it.)
    let holds = |pid: u32| native().process.holds_flock(pid, &lock);
    let named = pid_file(state_dir);
    if let Some(pid) = named.filter(|pid| holds(*pid)) {
        return classify_pid(pid);
    }
    let pid = if candidates.is_empty() {
        match named {
            Some(pid) => pid,
            None => {
                return Holder::Unknown {
                    detail: "no flock on daemon.lock in /proc/locks and no daemon.pid".into(),
                }
            }
        }
    } else {
        match confirmed_holder(state_dir, candidates) {
            Some(pid) => pid,
            None => {
                return Holder::Unknown {
                    detail: format!(
                        "/proc/locks names pid(s) {candidates:?} for a flock under daemon.lock's \
                         device and inode, but none is daemon.pid or is seen to hold daemon.lock (the \
                         key is shared: btrfs subvolumes number their inodes alike)"
                    ),
                }
            }
        }
    };
    let holds_it = candidates == [pid] || holds(pid);
    match classify_pid(pid) {
        Holder::Wedged { .. } if !holds_it => Holder::Unknown {
            detail: format!(
                "daemon.pid names pid {pid}, which is dead and isn't seen to hold daemon.lock; \
                     `lslocks` as root on the host shows who does"
            ),
        },
        found => found,
    }
}

/// Of the pids `/proc/locks` names under `daemon.lock`'s device and inode
/// (which may hold a lock on another subvolume's file of the same number,
/// see `FileLock::holder_pids`), the one confirmed to hold *this* file:
/// the pid in `daemon.pid`, or one whose open files show the lock.
fn confirmed_holder(state_dir: &Path, candidates: &[u32]) -> Option<u32> {
    let pid_file = pid_file(state_dir);
    if let Some(pid) = candidates.iter().find(|&&pid| Some(pid) == pid_file) {
        return Some(*pid);
    }
    let lock = state_dir.join(LOCK_NAME);
    let mut confirmed = candidates
        .iter()
        .filter(|&&pid| native().process.holds_flock(pid, &lock));
    match (confirmed.next(), confirmed.next()) {
        (Some(pid), None) => Some(*pid),
        _ => None,
    }
}

/// The pid from `daemon.pid`, if any (written by a daemon once it is up;
/// a fallback for hosts whose `/proc/locks` does not name the locker).
fn pid_file(state_dir: &Path) -> Option<u32> {
    std::fs::read_to_string(state_dir.join("daemon.pid"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// The pids that may hold the `flock` on `lock`, when the host can tell
/// (Linux: `/proc/locks` names them; more than one, or the wrong one, when
/// another file shares the key — confirm with `confirmed_holder`).
fn lock_holder_pids(lock: &Path) -> Vec<u32> {
    native().file_lock.holder_pids(lock)
}

/// Whether `pid` holds the `flock` on `lock`. `/proc/locks` answers cheaply
/// when it names `pid`; when it doesn't, it may have overlooked the lock, and
/// `pid`'s own descriptors decide.
fn holds_lock(pid: u32, lock: &Path) -> bool {
    lock_holder_pids(lock).contains(&pid) || native().process.holds_flock(pid, lock)
}

/// Whether `pid` is a process that can still run (not gone, not a zombie
/// past its exit): a daemon a `umount` or `mount` waits for is gone once
/// this is false.
pub fn alive(pid: u32) -> bool {
    matches!(classify_pid(pid), Holder::Live { .. })
}

/// Classify `pid` from what the kernel reports about it and its threads.
fn classify_pid(pid: u32) -> Holder {
    match native().process.facts(pid) {
        Ok(facts) => classify(pid, &facts),
        Err(e) => Holder::Unknown {
            detail: e.to_string(),
        },
    }
}

/// The decision, from the kernel's facts about the thread-group leader
/// and its other threads (on Linux, parsed from `/proc/<pid>/status` and
/// `task/<tid>/status`). Pure, so the shapes seen in the field can be
/// tested verbatim.
pub fn classify(pid: u32, facts: &ProcessFacts) -> Holder {
    let name = facts.name.clone();
    let state = facts.state.clone();
    let tasks = &facts.tasks;
    if !facts.zombie {
        // A process that is not exiting is alive, however unresponsive
        // (`T`: stopped by SIGSTOP; `D`: momentarily in the kernel).
        // `X` (dead) never shows for long; treat it as gone.
        if facts.dead {
            return Holder::Wedged {
                pid,
                name,
                why: "the process is dead (state X)".into(),
            };
        }
        return Holder::Live { pid, state, name };
    }
    // Leader is a zombie. Fully reaped-and-gone processes vanish from
    // /proc; one that lingers here has other threads still in the
    // kernel. It can never run user code again if the kernel has
    // already killed it (SIGKILL pending on the group: every return to
    // user space ends in death) or if every remaining thread has
    // released its address space (past `exit_mm`).
    let killed = facts.sigkill_pending || tasks.iter().any(|t| t.sigkill_pending);
    let no_mm = tasks.iter().all(|t| !t.has_mm);
    let threads = tasks.len();
    if killed {
        return Holder::Wedged {
            pid,
            name,
            why: format!(
                "its thread-group leader is a zombie with SIGKILL pending and {threads} thread(s) \
                 still stuck in the kernel (states {})",
                task_states(tasks)
            ),
        };
    }
    if no_mm {
        return Holder::Wedged {
            pid,
            name,
            why: format!(
                "its thread-group leader is a zombie and its remaining {threads} thread(s) have \
                 released their address space (states {})",
                task_states(tasks)
            ),
        };
    }
    // A leader that exited on its own while its threads live on.
    Holder::Live { pid, state, name }
}

fn task_states(tasks: &[constellation_platform::TaskFacts]) -> String {
    let states: Vec<&str> = tasks.iter().map(|t| t.state.as_str()).collect();
    if states.is_empty() {
        "none".into()
    } else {
        states.join(", ")
    }
}

/// How long `mount` and `status` wait for a control-socket answer before
/// declaring the daemon mute (`CONSTELLATION_CONTROL_TIMEOUT_MS`,
/// default 10 s).
pub fn control_timeout() -> Duration {
    Duration::from_millis(
        std::env::var("CONSTELLATION_CONTROL_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &u64| *v > 0)
            .unwrap_or(10_000),
    )
}

/// How long a `mount` that found `daemon.lock` held keeps trying to
/// attach (a daemon still bootstrapping has no socket yet; a stopped one
/// may be continued) before failing (`CONSTELLATION_ATTACH_TIMEOUT_MS`,
/// default 120 s).
pub fn attach_timeout() -> Duration {
    Duration::from_millis(
        std::env::var("CONSTELLATION_ATTACH_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|v: &u64| *v > 0)
            .unwrap_or(120_000),
    )
}

/// Test hook: `CONSTELLATION_FAULT_ASSUME_WEDGED_PID=<pid>` makes the
/// classifier report that pid as wedged, so the harness can exercise the
/// takeover with an ordinary live process standing in for a zombie whose
/// last thread is stuck in the kernel (which no test can fabricate).
/// This crate's own tests set [`ASSUMED_WEDGED_FOR_TEST`] instead: setting
/// the environment while another test spawns a process can deadlock the
/// test binary (`node_runtime::tests::no_p2p`).
fn assumed_wedged(pid: u32) -> bool {
    #[cfg(test)]
    if ASSUMED_WEDGED_FOR_TEST.load(std::sync::atomic::Ordering::SeqCst) == pid {
        return true;
    }
    std::env::var("CONSTELLATION_FAULT_ASSUME_WEDGED_PID")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
        == Some(pid)
}

/// The test hook's in-process form (0: none).
#[cfg(test)]
static ASSUMED_WEDGED_FOR_TEST: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Assume `pid` wedged (`0`: nobody) for this process's own tests.
#[cfg(test)]
fn assume_wedged_for_test(pid: u32) {
    ASSUMED_WEDGED_FOR_TEST.store(pid, std::sync::atomic::Ordering::SeqCst);
}

/// The holder, with the test hook applied.
pub fn holder_for_takeover(state_dir: &Path) -> Holder {
    match holder(state_dir) {
        Holder::Live { pid, name, .. } if assumed_wedged(pid) => Holder::Wedged {
            pid,
            name,
            why: "CONSTELLATION_FAULT_ASSUME_WEDGED_PID (test hook)".into(),
        },
        h => h,
    }
}

/// Take `state_dir` over from `pid`, a holder classified as
/// [`Holder::Wedged`]: under the takeover mutex, re-verify that the lock
/// is still held, by that same wedged process, then move its
/// `daemon.lock` inode aside and unlink the stale control socket (with
/// `control.path`) and `daemon.pid`. The caller then takes a fresh
/// `daemon.lock` as usual. `false`: nothing was moved, as that process isn't
/// seen to hold the lock now.
///
/// A dead process passes its lock on to nobody, but it can let go of it
/// between the check and the move, and a new daemon can take it: see
/// [`try_lock`].
pub fn take_over(state_dir: &Path, pid: u32) -> Result<bool> {
    let _mutex = takeover_mutex(state_dir)?;
    if try_take_lock(state_dir).is_some() {
        return Ok(false);
    }
    if !matches!(holder_for_takeover(state_dir), Holder::Wedged { pid: now, .. } if now == pid) {
        return Ok(false);
    }
    let lock = state_dir.join(LOCK_NAME);
    let wedged = state_dir.join(format!("daemon.lock.wedged-{pid}"));
    // Keep the orphan inode under a forensic name rather than unlinking
    // it: `lslocks` then still shows the zombie's lock with a path.
    let _ = std::fs::remove_file(&wedged);
    std::fs::rename(&lock, &wedged).with_context(|| format!("moving {} aside", lock.display()))?;
    constellation_control::transport::forget_socket(state_dir);
    let _ = std::fs::remove_file(state_dir.join("daemon.pid"));
    tracing::warn!(
        pid,
        state_dir = %state_dir.display(),
        "took the state dir over from a daemon the kernel has killed but that still held \
         daemon.lock and its control socket; its lock file is kept as daemon.lock.wedged-{pid}"
    );
    Ok(true)
}

/// How often [`try_lock`] opens `daemon.lock` again.
const LOCK_TRIES: u32 = 10;

/// `state_dir`'s `daemon.lock` (created with the dir if need be), if nobody
/// holds it.
///
/// Between the open and the lock the file can be replaced: a mount that fails
/// removes the one it made, and the dir if it made that, a takeover moves the
/// dead daemon's aside. Only the lock on the file that is `daemon.lock` now
/// counts.
pub fn try_lock(state_dir: &Path) -> Result<Option<replicix_platform_lite::LockGuard>> {
    let path = state_dir.join(LOCK_NAME);
    for _ in 0..LOCK_TRIES {
        std::fs::create_dir_all(state_dir)
            .with_context(|| format!("creating {}", state_dir.display()))?;
        let file = replicix_platform_lite::open_lock_file(&path).context("opening daemon.lock")?;
        let Some(guard) = native()
            .file_lock
            .try_lock(file)
            .context("locking daemon.lock")?
        else {
            return Ok(None);
        };
        if locked_in_place(state_dir, &guard)? {
            return Ok(Some(guard));
        }
    }
    bail!(
        "{} was replaced {LOCK_TRIES} times while it was being locked: other mounts of this \
         state dir keep starting and failing; stop them and retry",
        path.display()
    )
}

/// Whether the file `guard` locks is `daemon.lock` and stays it: only its
/// lock's holder removes it, or a takeover. A takeover that saw the dead
/// daemon hold the lock made the mutex's file before, so it is waited for.
fn locked_in_place(state_dir: &Path, guard: &replicix_platform_lite::LockGuard) -> Result<bool> {
    use std::os::unix::fs::MetadataExt;
    let mutex = state_dir.join(TAKEOVER_MUTEX);
    let waited = if mutex.try_exists().context("reading the takeover mutex")? {
        takeover_mutex(state_dir).map(drop)
    } else {
        Ok(())
    };
    let now = match std::fs::metadata(state_dir.join(LOCK_NAME)) {
        // (The dir can be gone too, and the wait have failed for that.)
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        now => now.context("reading daemon.lock")?,
    };
    waited?;
    let locked = guard.file().metadata().context("reading daemon.lock")?;
    Ok((now.dev(), now.ino()) == (locked.dev(), locked.ino()))
}

/// The takeover mutex, held for the returned guard's lifetime. Bounded:
/// a mutex holder is a `mount` mid-takeover (milliseconds).
fn takeover_mutex(state_dir: &Path) -> Result<replicix_platform_lite::LockGuard> {
    let path: PathBuf = state_dir.join(TAKEOVER_MUTEX);
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let file = replicix_platform_lite::open_lock_file(&path)
            .with_context(|| format!("opening {}", path.display()))?;
        if let Some(guard) = native()
            .file_lock
            .try_lock(file)
            .context("locking the takeover mutex")?
        {
            return Ok(guard);
        }
        if Instant::now() >= deadline {
            bail!("another mount has held {} for 10 s", path.display());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// `<state_dir>/mounts/<id>`: one record per FUSE view the daemon has
/// mounted (`record_mount`; removed again by `forget_mount` when the
/// session ends), so that whoever takes the state dir over from a daemon
/// the kernel has killed can find that daemon's mounts and abort their
/// connections (`abort_stale_mounts`).
pub const MOUNTS_DIR: &str = "mounts";

/// Note that this daemon mounted `fs_name` at `mountpoint`.
pub fn record_mount(state_dir: &Path, id: u64, mountpoint: &Path, fs_name: &str) -> Result<()> {
    let dir = state_dir.join(MOUNTS_DIR);
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = dir.join(id.to_string());
    std::fs::write(&path, format!("{}\n{fs_name}\n", mountpoint.display()))
        .with_context(|| format!("writing {}", path.display()))
}

/// The name prefix of the record of a kernel-fix probe's mount
/// (`record_probe_mount`): `probe-<pid>`, never a view id.
const PROBE_RECORD_PREFIX: &str = "probe-";

fn probe_record_path(state_dir: &Path) -> PathBuf {
    state_dir
        .join(MOUNTS_DIR)
        .join(format!("{PROBE_RECORD_PREFIX}{}", std::process::id()))
}

/// Note that this process is about to mount the kernel-fix probe's
/// filesystem (plan 42 K6) at `mountpoint`. On a kernel with fix 0001 the
/// probe holds a `WRITE`'s reply of that mount on purpose, with a thread of
/// this process in `D` meanwhile: a `kill -9` there leaves a zombie that
/// only an abort of the probe mount's connection releases, so the mount is
/// recorded like a view's, before it exists. [`forget_probe_mount`] drops
/// the record when the probe ends.
pub fn record_probe_mount(state_dir: &Path, mountpoint: &Path, fs_name: &str) -> Result<()> {
    let dir = state_dir.join(MOUNTS_DIR);
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = probe_record_path(state_dir);
    std::fs::write(&path, format!("{}\n{fs_name}\n", mountpoint.display()))
        .with_context(|| format!("writing {}", path.display()))
}

/// The probe of this process ended: drop its record.
pub fn forget_probe_mount(state_dir: &Path) {
    let _ = std::fs::remove_file(probe_record_path(state_dir));
}

/// The view `id` is unmounted: drop its record.
pub fn forget_mount(state_dir: &Path, id: u64) {
    let _ = std::fs::remove_file(state_dir.join(MOUNTS_DIR).join(id.to_string()));
}

/// [`forget_mount`], keeping the record for [`restore_mount`] should the
/// step it was dropped for fail.
pub fn take_mount(state_dir: &Path, id: u64) -> Option<String> {
    let path = state_dir.join(MOUNTS_DIR).join(id.to_string());
    let record = std::fs::read_to_string(&path).ok()?;
    let _ = std::fs::remove_file(&path);
    Some(record)
}

/// Put back a record [`take_mount`] dropped.
pub fn restore_mount(state_dir: &Path, id: u64, record: &str) {
    let _ = std::fs::write(state_dir.join(MOUNTS_DIR).join(id.to_string()), record);
}

/// A mount a previous daemon of this state dir left behind, and what
/// became of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StaleMount {
    pub mountpoint: PathBuf,
    pub fs_name: String,
    /// The FUSE connection number (`/sys/fs/fuse/connections/<n>`) of
    /// the mount still at `mountpoint`, if one is; `None` when nothing
    /// of that name is mounted there any more.
    pub connection: Option<u32>,
    /// That connection's `waiting` count before the abort: requests
    /// nobody will ever answer.
    pub waiting: Option<u64>,
    /// `Ok` once the connection was aborted, the error otherwise.
    pub aborted: Option<std::result::Result<(), String>>,
}

impl std::fmt::Display for StaleMount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.mountpoint.display(), self.fs_name)?;
        match (&self.connection, &self.aborted) {
            (None, _) => write!(f, ": not mounted any more"),
            (Some(n), Some(Ok(()))) => write!(
                f,
                ": FUSE connection {n} aborted ({} request(s) were waiting for the dead daemon)",
                self.waiting.unwrap_or(0)
            ),
            (Some(n), Some(Err(e))) => write!(f, ": aborting FUSE connection {n} failed: {e}"),
            (Some(n), None) => write!(f, ": FUSE connection {n}"),
        }
    }
}

/// Abort the FUSE connections of the mounts recorded in `state_dir` by a
/// previous daemon, and drop the records. A probe's mount
/// ([`record_probe_mount`]) is also unmounted and its directory removed.
/// Only for a caller that holds `daemon.lock`: the records then belong to
/// a daemon that is gone, and its mounts serve nothing any more — at best
/// they answer `ENOTCONN`, at worst (the daemon `kill -9`ed while a thread was inside a
/// `FUSE_NOTIFY_INVAL_ENTRY` write, EC2 campaign 6 B-1) they hang every
/// process that touches them, keep the dead daemon's last thread wedged
/// in the kernel forever with the daemon's whole file table, and block
/// `umount` too. The abort ends the requests the dead daemon can never
/// answer, which releases the wedged thread, which lets the zombie go.
pub fn abort_stale_mounts(state_dir: &Path) -> Vec<StaleMount> {
    let dir = state_dir.join(MOUNTS_DIR);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let table = &native().mounts;
    let mounts = table.list().unwrap_or_default();
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let mut lines = text.lines();
        let (Some(mountpoint), Some(fs_name)) = (lines.next(), lines.next()) else {
            let _ = std::fs::remove_file(&path);
            continue;
        };
        let is_probe = entry
            .file_name()
            .to_string_lossy()
            .starts_with(PROBE_RECORD_PREFIX);
        let mut stale = StaleMount {
            mountpoint: PathBuf::from(mountpoint),
            fs_name: fs_name.to_string(),
            connection: None,
            waiting: None,
            aborted: None,
        };
        if let Some(connection) = mounts
            .iter()
            .find(|m| m.fstype == "fuse" && m.source == fs_name && m.mountpoint == stale.mountpoint)
            .and_then(|m| m.fuse_connection())
        {
            stale.connection = Some(connection);
            stale.waiting = table.fuse_waiting(connection).ok();
            // The fusectl files belong to the user who mounted, so the
            // daemon's own user may abort.
            stale.aborted = Some(table.abort_fuse(connection).map_err(|e| e.to_string()));
        }
        if is_probe {
            // The probe's mount is a directory of its own that nothing else
            // is ever mounted on, so the dead connection goes at once
            // (whoever aborts has no mountpoint to protect, as for a
            // view's) and the directory with it.
            let _ = lazy_unmount_connection(&stale);
            let _ = std::fs::remove_dir(&stale.mountpoint);
        }
        let _ = std::fs::remove_file(&path);
        out.push(stale);
    }
    out
}

/// The reaper's log in the state dir: one line per mount it aborted.
pub const REAPER_LOG: &str = "reaper.log";

/// How long the parent must have been a zombie the kernel has killed
/// before the reaper acts (a clean exit is a zombie for milliseconds,
/// and releases the lock, which ends the reaper first anyway).
const REAPER_GRACE: Duration = Duration::from_secs(2);

const REAPER_POLL: Duration = Duration::from_millis(500);

/// Consecutive polls a live parent must look unlocked before the reaper
/// leaves (see `reaper_main`).
const REAPER_RELEASED_POLLS: u32 = 3;

/// Start the zombie reaper for this daemon: `constellation zombie-reaper`
/// as a separate process with no descriptor of ours (stdio to null, all
/// else close-on-exec), so it survives our `kill -9` and shares no fate
/// with our file table. A thread waits for it so it never lingers as a
/// zombie of ours; when we die first it is reparented and carries on.
///
/// Why: a daemon `kill -9`ed while a thread is inside a
/// `FUSE_NOTIFY_INVAL_ENTRY` write stays a zombie for good (EC2 campaign
/// 6 B-1; `kernel_inval`'s module doc has the cycle), holding
/// `daemon.lock`, the control socket and a mount every process hangs on.
/// Nothing inside the dead process can act; the next `mount` takes over
/// (`abort_stale_mounts`), but that may be minutes or hours away. The
/// reaper does the same abort within seconds of the kill.
pub fn spawn_reaper(state_dir: &Path) -> Result<u32> {
    let exe = std::env::current_exe().context("locating the constellation binary")?;
    let mut child = std::process::Command::new(exe)
        .arg("zombie-reaper")
        .arg("--parent")
        .arg(std::process::id().to_string())
        .arg("--state-dir")
        .arg(state_dir)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .context("spawning the zombie reaper")?;
    let pid = child.id();
    std::thread::Builder::new()
        .name("reaper-wait".into())
        .spawn(move || {
            let _ = child.wait();
        })
        .context("spawning the reaper's waiter thread")?;
    Ok(pid)
}

/// Set in the reaper once its daemon says that it stops on a store fault.
static KEEP_MOUNTS: AtomicBool = AtomicBool::new(false);

extern "C" fn on_keep_mounts(_: libc::c_int) {
    KEEP_MOUNTS.store(true, Ordering::SeqCst);
}

/// Tell the reaper `pid`, right before the abort of a store fault, to leave the
/// dead mounts in place: they answer with an error. Without them the programs would go
/// on in the directory below, and what they write there would seem to be stored
/// until the next mount hides it. (A signal: the disk may take no file. Its
/// default is to be ignored.)
pub fn keep_mounts_of_this_daemon(pid: u32) {
    if let Ok(pid) = libc::pid_t::try_from(pid) {
        // SAFETY: kill(2) of the reaper, a child this process waits for.
        unsafe { libc::kill(pid, libc::SIGURG) };
    }
}

/// `constellation zombie-reaper`: the process of [`spawn_reaper`].
pub fn run_reaper(parent: u32, state_dir: &Path) -> Result<()> {
    let handler = on_keep_mounts as extern "C" fn(libc::c_int);
    // SAFETY: the handler only stores into an atomic.
    unsafe { libc::signal(libc::SIGURG, handler as libc::sighandler_t) };
    reaper_main(parent, state_dir, &KEEP_MOUNTS)
}

/// `constellation zombie-reaper --parent <pid> --state-dir <dir>`: watch
/// `parent` until it releases `daemon.lock` (its exit, clean or not, or
/// its takeover by another daemon) — or until the kernel says it can
/// never run again while it still holds the lock (`classify`, the
/// takeover's own verdict: a zombie leader with a thread stuck in the
/// kernel). Then abort its recorded mounts' FUSE connections, which ends
/// the requests its wedged thread waits behind, lets the zombie go, and
/// with it the lock and the socket. Every step is logged to
/// `<state_dir>/reaper.log`.
fn reaper_main(parent: u32, state_dir: &Path, keep_mounts: &AtomicBool) -> Result<()> {
    let lock = state_dir.join(LOCK_NAME);
    let mut wedged_since: Option<Instant> = None;
    let mut released_polls = 0u32;
    loop {
        std::thread::sleep(REAPER_POLL);
        if !holds_lock(parent, &lock) {
            // Released (a clean exit, a crash whose file table closed, a
            // takeover), or `/proc` unreadable: nothing to reap. Leaving is
            // for good, so a live parent must look released on several
            // polls running.
            released_polls += 1;
            if parent_gone(parent) {
                // Gone however it died: what it left mounted goes too.
                reap_left_mounts(state_dir, parent, keep_mounts);
                return Ok(());
            }
            if released_polls >= REAPER_RELEASED_POLLS {
                return Ok(());
            }
            continue;
        }
        released_polls = 0;
        let holder = classify_pid(parent);
        let Holder::Wedged { why, .. } = holder else {
            wedged_since = None;
            if matches!(holder, Holder::Unknown { .. }) && parent_gone(parent) {
                reap_left_mounts(state_dir, parent, keep_mounts);
                return Ok(());
            }
            continue;
        };
        let since = *wedged_since.get_or_insert_with(Instant::now);
        if since.elapsed() < REAPER_GRACE {
            continue;
        }
        let Some(stale) = abort_mounts_of(parent, state_dir) else {
            continue;
        };
        let mut log = String::new();
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        if stale.is_empty() {
            log.push_str(&format!(
                "{now} daemon {parent} is dead but wedged in the kernel ({why}); it recorded no \
                 mount to abort\n"
            ));
        }
        for s in &stale {
            log.push_str(&format!(
                "{now} daemon {parent} is dead but wedged in the kernel ({why}); {s}\n"
            ));
        }
        append_reaper_log(state_dir, &log);
        // Give the zombie a moment to go and release the lock. Its
        // aborted mounts are then dropped too, under `daemon.lock` (so no
        // new daemon of this state dir mounts meanwhile), and only where
        // the aborted connection is still the one mounted there.
        let t = Instant::now();
        let mut guard = None;
        while t.elapsed() < Duration::from_secs(10) {
            if parent_gone(parent) {
                guard = try_take_lock_in_place(state_dir);
                if guard.is_some() {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let gone = parent_gone(parent);
        let unmounted = if guard.is_some() {
            stale
                .iter()
                .filter_map(|s| drop_left_mount(s, keep_mounts))
                .count()
        } else {
            0
        };
        drop(guard);
        append_reaper_log(
            state_dir,
            &format!(
                "{now} daemon {parent} {} {:?} after the abort; {unmounted} aborted mount(s) \
                 lazily unmounted\n",
                if gone { "exited" } else { "is still there" },
                t.elapsed()
            ),
        );
        return Ok(());
    }
}

/// Abort the mounts recorded in `state_dir`, if they are `parent`'s.
///
/// Once the state dir is taken over they are the new daemon's, while `parent`
/// still holds the lock file moved aside, which `/proc/locks` can name under
/// `daemon.lock`'s key (btrfs subvolumes share it). So only a parent confirmed
/// to hold this very `daemon.lock` counts, and the takeover mutex keeps it so
/// until the mounts are aborted. `None`: not `parent`'s, or not known now.
fn abort_mounts_of(parent: u32, state_dir: &Path) -> Option<Vec<StaleMount>> {
    let _mutex = takeover_mutex(state_dir).ok()?;
    (confirmed_holder(state_dir, &[parent]) == Some(parent)).then(|| abort_stale_mounts(state_dir))
}

/// Whether `pid` is gone for good: no longer in the process table, or
/// an exited (zombie or dead) leader its parent has not reaped yet. Only
/// asked once `daemon.lock` looks released, or when the holder cannot be
/// classified: a zombie leader whose threads still run keeps the lock (the
/// file table is shared), and `try_take_lock` is the final word anyway.
fn parent_gone(pid: u32) -> bool {
    match native().process.facts(pid) {
        Ok(facts) => facts.zombie || facts.dead,
        Err(_) => !native().process.is_alive(pid),
    }
}

/// `daemon.lock`, taken without waiting: to see that nobody holds it, or for
/// the reaper's own work on a state dir its daemon has left. While the reaper holds it no daemon of
/// this state dir can start (a `mount` meanwhile sees a live holder that
/// is not a daemon and retries within its attach timeout), so the records
/// it reaps are the dead daemon's. `None` when anyone holds it (a new
/// daemon: the records are its own), or when there is no lock file (never
/// created here: it would only appear between a takeover's rename and the
/// new daemon's lock).
fn try_take_lock(state_dir: &Path) -> Option<replicix_platform_lite::LockGuard> {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(state_dir.join(LOCK_NAME))
        .ok()?;
    native().file_lock.try_lock(file).ok().flatten()
}

/// [`try_take_lock`], if the locked file is still `daemon.lock`.
fn try_take_lock_in_place(state_dir: &Path) -> Option<replicix_platform_lite::LockGuard> {
    try_take_lock(state_dir).filter(|guard| locked_in_place(state_dir, guard).unwrap_or(false))
}

/// Lazily unmount `s`'s mountpoint if the mount on top there is still the
/// FUSE connection that was aborted (a dead FUSE mount answers `ENOTCONN`
/// for good until someone drops it); whatever was mounted there since is
/// left alone. `None` when nothing was aborted or it is no longer there.
fn lazy_unmount_connection(s: &StaleMount) -> Option<Result<(), String>> {
    let connection = s.connection?;
    let table = &native().mounts;
    // Mountinfo lists a stacked mount after the one it covers.
    let top = table
        .list()
        .ok()?
        .into_iter()
        .rfind(|m| m.mountpoint == s.mountpoint)?;
    (top.fuse_connection() == Some(connection)).then(|| {
        table
            .unmount(&s.mountpoint, UnmountMode::Lazy)
            .map_err(|e| e.to_string())
    })
}

/// The daemon `parent` is gone: abort and lazily unmount every mount it
/// recorded and never forgot (`forget_mount` is its clean-exit path, so a
/// record still there means the daemon died with the mount up: `kill -9`,
/// its harness dying, anything). Done holding `daemon.lock`
/// (`try_take_lock`), and skipped when that cannot be had: another daemon
/// holds it and the records are its own. Logged to `reaper.log`.
fn reap_left_mounts(state_dir: &Path, parent: u32, keep_mounts: &AtomicBool) {
    let Some(_guard) = try_take_lock_in_place(state_dir) else {
        return;
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let mut log = String::new();
    for s in abort_stale_mounts(state_dir) {
        let unmounted = drop_left_mount(&s, keep_mounts);
        log.push_str(&format!(
            "{now} daemon {parent} is gone; {s}; lazy unmount: {}\n",
            match unmounted {
                None if keep_mounts.load(Ordering::SeqCst) =>
                    "no, the daemon stopped on a store fault: free space or repair the disk, and \
                     start it again"
                        .to_string(),
                None => "nothing to unmount".to_string(),
                Some(Ok(())) => "done".to_string(),
                Some(Err(e)) => format!("failed ({e})"),
            }
        ));
    }
    append_reaper_log(state_dir, &log);
}

/// [`lazy_unmount_connection`], unless the daemon wants its dead mounts kept
/// ([`keep_mounts_of_this_daemon`]).
fn drop_left_mount(s: &StaleMount, keep_mounts: &AtomicBool) -> Option<Result<(), String>> {
    if keep_mounts.load(Ordering::SeqCst) {
        return None;
    }
    lazy_unmount_connection(s)
}

fn append_reaper_log(state_dir: &Path, text: &str) {
    use std::io::Write;
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(state_dir.join(REAPER_LOG))
    {
        let _ = f.write_all(text.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_of_a_mount_that_is_gone_is_reported_and_dropped_and_nothing_is_aborted() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        record_mount(
            state,
            7,
            Path::new("/nonexistent/mountpoint"),
            "constellation-test",
        )
        .unwrap();
        record_mount(state, 8, Path::new("/another"), "constellation-test").unwrap();
        forget_mount(state, 8);
        std::fs::write(state.join(MOUNTS_DIR).join("9"), "").unwrap();
        let got = abort_stale_mounts(state);
        assert_eq!(
            got,
            vec![StaleMount {
                mountpoint: PathBuf::from("/nonexistent/mountpoint"),
                fs_name: "constellation-test".into(),
                connection: None,
                waiting: None,
                aborted: None,
            }]
        );
        assert_eq!(
            got[0].to_string(),
            "/nonexistent/mountpoint (constellation-test): not mounted any more"
        );
        assert!(std::fs::read_dir(state.join(MOUNTS_DIR))
            .unwrap()
            .next()
            .is_none());
        assert!(abort_stale_mounts(state).is_empty());
    }

    /// A probe that was killed leaves its record and its mount directory:
    /// whoever takes the state dir over drops both (a mount still there is
    /// aborted and unmounted too; `cli/tests/reaper.rs` has the real one).
    /// A probe that ended forgets its own record.
    #[test]
    fn a_probe_record_left_behind_is_dropped_with_its_directory() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let probe_dir = state.join("constellation-kernel-probe-1-0");
        std::fs::create_dir(&probe_dir).unwrap();
        let records = || std::fs::read_dir(state.join(MOUNTS_DIR)).unwrap().count();

        record_probe_mount(state, &probe_dir, "constellation-probe").unwrap();
        assert_eq!(records(), 1);
        forget_probe_mount(state);
        assert_eq!(records(), 0, "an ended probe forgets its record");

        record_probe_mount(state, &probe_dir, "constellation-probe").unwrap();
        let got = abort_stale_mounts(state);
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].mountpoint, probe_dir);
        assert_eq!(got[0].fs_name, "constellation-probe");
        assert_eq!(records(), 0, "the record is dropped");
        assert!(!probe_dir.exists(), "and so is the probe's directory");
    }

    /// The Linux `/proc` text through the platform's parser, then the
    /// decision: the path `classify_pid` takes on Linux.
    #[cfg(target_os = "linux")]
    fn classify_text(pid: u32, status: &str, tasks: &[String]) -> Holder {
        classify(
            pid,
            &constellation_platform::linux::parse_process_facts(status, tasks),
        )
    }

    /// Node b's zombie daemon, verbatim from the campaign 6 evidence
    /// (`/proc/161984/status`): leader zombie, `Threads: 2`, SIGKILL in
    /// `ShdPnd`.
    #[cfg(target_os = "linux")]
    const CAMPAIGN6_LEADER: &str = "Name:\tconstellation-2\nState:\tZ (zombie)\nTgid:\t161984\n\
        Ngid:\t0\nPid:\t161984\nPPid:\t1\nTracerPid:\t0\nUid:\t1000\t1000\t1000\t1000\n\
        FDSize:\t0\nThreads:\t2\nSigQ:\t0/74607\nSigPnd:\t0000000000000000\n\
        ShdPnd:\t0000000000000100\nSigBlk:\t0000000000000000\nSigIgn:\t0000000000001000\n\
        SigCgt:\t0000000100004442\nvoluntary_ctxt_switches:\t764\n";

    #[cfg(target_os = "linux")]
    fn live(state: &str, vm: bool) -> String {
        format!(
            "Name:\tconstellation-2\nState:\t{state}\nTgid:\t4242\nPid:\t4242\n{}Threads:\t9\n\
             SigPnd:\t0000000000000000\nShdPnd:\t0000000000000000\n",
            if vm {
                "VmSize:\t  593048 kB\nVmRSS:\t    6616 kB\n"
            } else {
                ""
            }
        )
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn campaign6_zombie_is_wedged() {
        let stuck = "Name:\tconstellation-2\nState:\tD (disk sleep)\nTgid:\t161984\nPid:\t161990\n\
                     SigPnd:\t0000000000000100\nShdPnd:\t0000000000000100\n"
            .to_string();
        match classify_text(161984, CAMPAIGN6_LEADER, &[stuck]) {
            Holder::Wedged { pid, name, why } => {
                assert_eq!(pid, 161984);
                assert_eq!(name, "constellation-2");
                assert!(why.contains("SIGKILL pending"), "{why}");
                assert!(why.contains("D (disk sleep)"), "{why}");
            }
            other => panic!("expected wedged, got {other:?}"),
        }
        // The leader alone (task listing unavailable) still decides it.
        assert!(matches!(
            classify_text(161984, CAMPAIGN6_LEADER, &[]),
            Holder::Wedged { .. }
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn zombie_leader_whose_threads_left_user_space_is_wedged() {
        let leader =
            CAMPAIGN6_LEADER.replace("ShdPnd:\t0000000000000100", "ShdPnd:\t0000000000000000");
        let exiting =
            "Name:\tconstellation-2\nState:\tD (disk sleep)\nTgid:\t161984\nPid:\t161990\n\
                       SigPnd:\t0000000000000000\nShdPnd:\t0000000000000000\n"
                .to_string();
        assert!(matches!(
            classify_text(161984, &leader, &[exiting]),
            Holder::Wedged { why, .. } if why.contains("released their address space")
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn zombie_leader_with_a_running_thread_is_live() {
        // A main thread that exited on its own (`pthread_exit`) while a
        // worker keeps running: no SIGKILL, the worker has its mm.
        let leader =
            CAMPAIGN6_LEADER.replace("ShdPnd:\t0000000000000100", "ShdPnd:\t0000000000000000");
        let worker = live("S (sleeping)", true);
        assert!(matches!(
            classify_text(161984, &leader, &[worker]),
            Holder::Live { .. }
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn running_sleeping_stopped_and_disk_sleep_are_live() {
        for state in [
            "R (running)",
            "S (sleeping)",
            "T (stopped)",
            "D (disk sleep)",
        ] {
            let status = live(state, true);
            match classify_text(4242, &status, &[live("S (sleeping)", true)]) {
                Holder::Live {
                    pid, state: got, ..
                } => {
                    assert_eq!(pid, 4242);
                    assert_eq!(got, state);
                }
                other => panic!("{state}: expected live, got {other:?}"),
            }
        }
    }

    /// `takeover_rotates_the_held_lock` sets the process-wide wedged-pid
    /// hook (`assume_wedged_for_test`) to this very process's pid while it
    /// runs; a test that classifies this process's own lock in
    /// parallel would see it as wedged (flaky under full-suite load). The
    /// two hold this while they run.
    static WEDGED_HOOK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn wedged_hook_guard() -> std::sync::MutexGuard<'static, ()> {
        WEDGED_HOOK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The real thing on this host: a lock this process holds is
    /// attributed to this process, and this process is live.
    #[cfg(target_os = "linux")]
    #[test]
    fn own_flock_is_found_and_live() {
        let _hook = wedged_hook_guard();
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(LOCK_NAME);
        let file = native()
            .file_lock
            .lock(std::fs::File::create(&lock).unwrap())
            .unwrap();
        assert!(lock_holder_pids(&lock).contains(&std::process::id()));
        match holder(dir.path()) {
            Holder::Live { pid, .. } => assert_eq!(pid, std::process::id()),
            other => panic!("expected live, got {other:?}"),
        }
        // Not wedged, so a takeover refuses.
        assert!(!take_over(dir.path(), std::process::id()).unwrap());
        assert!(lock.exists());
        drop(file);
        assert_eq!(wait_released(&lock), Vec::<u32>::new());
    }

    /// `daemon.pid` in `state_dir` names a dead daemon that its parent hasn't
    /// reaped (returned, to reap it).
    #[cfg(target_os = "linux")]
    fn leave_a_dead_daemon(state_dir: &Path) -> std::process::Child {
        let dead = std::process::Command::new("true").spawn().unwrap();
        std::fs::write(state_dir.join("daemon.pid"), dead.id().to_string()).unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !matches!(classify_pid(dead.id()), Holder::Wedged { .. }) {
            assert!(Instant::now() < deadline, "the child never exited");
            std::thread::sleep(Duration::from_millis(10));
        }
        dead
    }

    /// A new daemon (this process) holds the lock and doesn't answer yet,
    /// `/proc/locks` overlooks it, and `daemon.pid` still names the dead daemon
    /// before it: the dead one isn't the holder. Taken for it twice, it had
    /// the living daemon's lock file moved aside, and a second daemon started.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_dead_daemon_is_not_taken_for_the_holder_of_a_lock_that_is_overlooked() {
        let _hook = wedged_hook_guard();
        let dir = tempfile::tempdir().unwrap();
        let mut dead = leave_a_dead_daemon(dir.path());
        let lock = dir.path().join(LOCK_NAME);
        let _living = native()
            .file_lock
            .lock(std::fs::File::create(&lock).unwrap())
            .unwrap();
        let found = holder_among(dir.path(), &[]);
        let taken = take_over(dir.path(), dead.id());
        let _ = dead.wait();
        assert!(matches!(found, Holder::Unknown { .. }), "{found:?}");
        assert!(!matches!(taken, Ok(true)), "{taken:?}");
        assert!(lock.exists(), "a living daemon's lock was moved aside");
    }

    /// A background mount's daemon inherits the lock from the command that took
    /// it and has exited, whose pid is the one `/proc/locks` goes on naming.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_inherited_lock_is_its_holders() {
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(LOCK_NAME);
        let mut daemon = std::process::Command::new("sh")
            .args(["-c", "exec 9>\"$0\"; flock -n 9 && exec sleep 60"])
            .arg(&lock)
            .spawn()
            .unwrap();
        let pid = daemon.id();
        std::fs::write(dir.path().join("daemon.pid"), pid.to_string()).unwrap();
        let sleeps = || native().process.facts(pid).is_ok_and(|f| f.name == "sleep");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !sleeps() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10));
        }
        let (listed, found) = (lock_holder_pids(&lock), holder(dir.path()));
        let held = holds_lock(pid, &lock);
        let _ = daemon.kill();
        let _ = daemon.wait();
        assert!(!listed.contains(&pid), "{listed:?}: not the case");
        assert!(
            matches!(found, Holder::Live { pid: p, .. } if p == pid),
            "{found:?}"
        );
        assert!(held);
    }

    /// The same with the lock free by now: the next mount takes it as it is.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_dead_daemon_that_does_not_hold_the_lock_is_not_taken_over() {
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(LOCK_NAME);
        std::fs::File::create(&lock).unwrap();
        let mut dead = leave_a_dead_daemon(dir.path());
        let (found, taken) = (holder(dir.path()), take_over(dir.path(), dead.id()));
        let _ = dead.wait();
        assert!(matches!(found, Holder::Unknown { .. }), "{found:?}");
        assert!(matches!(taken, Ok(false)), "{taken:?}");
        assert!(lock.exists(), "the lock file was moved aside");
    }

    /// While this process locks `daemon.lock`, a takeover moves it aside, or
    /// the mount that made it removes it, perhaps with the dir: the lock counts
    /// on the new file only, or two daemons could hold one each.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_lock_file_replaced_while_it_is_locked_is_locked_again() {
        type Replace = fn(&Path) -> std::io::Result<()>;
        let replaced: [Replace; 3] = [
            |state| std::fs::rename(state.join(LOCK_NAME), state.join("aside")),
            |state| std::fs::remove_file(state.join(LOCK_NAME)),
            |state| std::fs::remove_dir_all(state),
        ];
        for replace in replaced {
            let dir = tempfile::tempdir().unwrap();
            let lock = dir.path().join(LOCK_NAME);
            let mutex = takeover_mutex(dir.path()).unwrap();
            let state = dir.path().to_path_buf();
            let locker = std::thread::spawn(move || try_lock(&state));
            let deadline = Instant::now() + Duration::from_secs(5);
            while !lock_holder_pids(&lock).contains(&std::process::id()) {
                assert!(Instant::now() < deadline, "never locked");
                std::thread::sleep(Duration::from_millis(5));
            }
            replace(dir.path()).unwrap();
            drop(mutex);
            let guard = locker.join().unwrap().unwrap().expect("nobody holds it");
            assert!(locked_in_place(dir.path(), &guard).unwrap());
            assert!(try_lock(dir.path()).unwrap().is_none(), "locked twice");
        }
    }

    /// The reaper looks who holds `daemon.lock`, then aborts the mounts
    /// recorded: a takeover in between would make them the new daemon's.
    #[cfg(target_os = "linux")]
    #[test]
    fn no_takeover_gets_between_the_reapers_check_and_its_abort() {
        use std::os::unix::fs::OpenOptionsExt;
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let me = std::process::id();
        let _held = try_lock(state).unwrap().unwrap();
        std::fs::create_dir(state.join(MOUNTS_DIR)).unwrap();
        let record = state.join(MOUNTS_DIR).join("1");

        // The abort reads the record: a pipe stops it there.
        let path = std::ffi::CString::new(record.to_str().unwrap()).unwrap();
        // SAFETY: a valid C string.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        std::thread::scope(|threads| {
            let reaper = threads.spawn(|| abort_mounts_of(me, state));
            // (Opens once the abort has the other end open.)
            let deadline = Instant::now() + Duration::from_secs(10);
            let pipe = loop {
                let mut open = std::fs::OpenOptions::new();
                match open
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&record)
                {
                    Ok(pipe) => break pipe,
                    Err(e) => assert!(Instant::now() < deadline, "no abort: {e}"),
                }
                std::thread::sleep(Duration::from_millis(5));
            };
            let mutex = replicix_platform_lite::open_lock_file(&state.join(TAKEOVER_MUTEX));
            let mutex = native().file_lock.try_lock(mutex.unwrap()).unwrap();
            drop(pipe);
            assert!(reaper.join().unwrap().is_some());
            assert!(mutex.is_none(), "a takeover could move the lock now");
        });

        // A takeover under way when the reaper comes to its check.
        std::fs::write(&record, "/new/daemons/mount\nits-name\n").unwrap();
        std::thread::scope(|threads| {
            let takeover = takeover_mutex(state).unwrap();
            let reaper = threads.spawn(|| abort_mounts_of(me, state));
            std::thread::sleep(Duration::from_millis(200));
            std::fs::rename(state.join(LOCK_NAME), state.join("aside")).unwrap();
            std::fs::write(state.join(LOCK_NAME), "").unwrap();
            drop(takeover);
            assert!(reaper.join().unwrap().is_none(), "aborted another's mounts");
        });
        assert!(record.exists(), "dropped another's record");
    }

    /// Wait (up to 10 s) for this process to stop holding the flock on
    /// `lock` after its `File` is dropped; this process's pid if it still
    /// holds it when the wait ends (none: it was released).
    ///
    /// Dropping the `File` closes our descriptor, but a flock belongs to the
    /// open file description, which lives on while any process holds a copy
    /// of the descriptor. A child that a sibling test thread spawns holds
    /// such a copy between its `fork` and its `exec` (the descriptor is
    /// close-on-exec, so the exec drops it; spawning with `vfork` or
    /// `posix_spawn` shares the descriptor table the same way), and
    /// `/proc/locks` goes on naming our pid until then. So the release is
    /// not immediate under a parallel test run, only prompt.
    #[cfg(target_os = "linux")]
    fn wait_released(lock: &Path) -> Vec<u32> {
        let me = std::process::id();
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let holders = lock_holder_pids(lock);
            if !holders.contains(&me) || Instant::now() >= deadline {
                return holders.into_iter().filter(|p| *p == me).collect();
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    /// The flock outlives its `File` while a forked child that has not yet
    /// exec'd holds a copy of the descriptor, and is released once it
    /// execs: [`wait_released`] covers that window, an immediate check does
    /// not.
    #[cfg(target_os = "linux")]
    #[test]
    fn own_flock_is_released_once_a_forked_child_execs() {
        use std::io::Read;
        use std::os::unix::io::{AsRawFd, FromRawFd};
        use std::os::unix::process::CommandExt;
        let _hook = wedged_hook_guard();
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(LOCK_NAME);
        let file = native()
            .file_lock
            .lock(std::fs::File::create(&lock).unwrap())
            .unwrap();
        // The child reports through a pipe that it forked, then sleeps
        // 200 ms before it execs (`status` returns only after the exec, so
        // it runs on a thread).
        let mut fds = [0 as libc::c_int; 2];
        // SAFETY: plain syscall on a two-element array.
        assert_eq!(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
        // SAFETY: the pipe's descriptors are ours and used once each.
        let (mut forked, wfd) = unsafe {
            (
                std::fs::File::from_raw_fd(fds[0]),
                std::fs::File::from_raw_fd(fds[1]),
            )
        };
        let wfd_raw = wfd.as_raw_fd();
        let spawner = std::thread::spawn(move || {
            let mut cmd = std::process::Command::new("true");
            // SAFETY: only async-signal-safe calls (`write`, `usleep`)
            // between the fork and the exec.
            // No log call in this closure (plan 44 §4.4): it runs in the forked
            // child, where the log mutex another thread of the daemon held at the
            // fork stays locked for good.
            unsafe {
                cmd.pre_exec(move || {
                    libc::write(wfd_raw, b"x".as_ptr().cast(), 1);
                    libc::usleep(200_000);
                    Ok(())
                });
            }
            let status = cmd.status().unwrap();
            drop(wfd);
            status
        });
        let mut byte = [0u8; 1];
        forked.read_exact(&mut byte).unwrap();
        drop(file);
        assert_eq!(wait_released(&lock), Vec::<u32>::new());
        assert!(spawner.join().unwrap().success());
    }

    /// The reaper stays while its parent holds the lock and leaves once
    /// it is released — also where `stat`'s device is not the one
    /// `/proc/locks` names (a btrfs subvolume: the build tree of a typical
    /// dev host), where it once read the held lock as released and left
    /// within 1.5 s of its start, so no wedged daemon was ever reaped.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_reaper_stays_while_its_parent_holds_the_lock() {
        let _hook = wedged_hook_guard();
        let dir = build_tree_tmp();
        let lock = dir.path().join(LOCK_NAME);
        let file = native()
            .file_lock
            .lock(std::fs::File::create(&lock).unwrap())
            .unwrap();
        let state = dir.path().to_path_buf();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ =
                tx.send(reaper_main(std::process::id(), &state, &AtomicBool::new(false)).is_ok());
        });
        assert!(
            rx.recv_timeout(REAPER_POLL * (REAPER_RELEASED_POLLS + 3))
                .is_err(),
            "the reaper left while its parent held the lock"
        );
        drop(file);
        assert_eq!(rx.recv_timeout(Duration::from_secs(10)), Ok(true));
        assert!(!dir.path().join(REAPER_LOG).exists(), "nothing was reaped");
    }

    /// A directory under the build's target dir (`target/<profile>/
    /// test-tmp`), for tests that need the build tree's filesystem (a
    /// btrfs subvolume on a typical dev host; `/tmp` is usually a tmpfs).
    fn build_tree_tmp() -> tempfile::TempDir {
        let exe = std::env::current_exe().unwrap();
        // `target/<profile>/deps/<test binary>`
        let dir = exe.parent().unwrap().parent().unwrap().join("test-tmp");
        std::fs::create_dir_all(&dir).unwrap();
        tempfile::tempdir_in(dir).unwrap()
    }

    /// Two btrfs subvolumes, `a` and `b`, under a fresh build-tree temp
    /// dir, each with a `daemon.lock` of the same inode number (every
    /// subvolume numbers its inodes from 257), so `/proc/locks` names the
    /// two alike. `None` where that cannot be made here (not btrfs, no
    /// `btrfs` tool, numbers that differ).
    struct Subvolumes {
        dir: tempfile::TempDir,
    }

    impl Subvolumes {
        fn make() -> Option<Subvolumes> {
            use std::os::unix::fs::MetadataExt;
            let dir = build_tree_tmp();
            for sv in ["a", "b"] {
                let made = std::process::Command::new("btrfs")
                    .args(["subvolume", "create"])
                    .arg(dir.path().join(sv))
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status();
                if !matches!(made, Ok(s) if s.success()) {
                    eprintln!("skipped: `btrfs subvolume create` is unavailable here");
                    return None;
                }
            }
            let subvolumes = Subvolumes { dir };
            let ino = |sv: &str| {
                std::fs::File::create(subvolumes.state(sv).join(LOCK_NAME))
                    .and_then(|f| f.metadata())
                    .map(|m| m.ino())
                    .ok()
            };
            match (ino("a"), ino("b")) {
                (Some(a), Some(b)) if a == b => Some(subvolumes),
                other => {
                    eprintln!("skipped: the two lock files' inodes differ: {other:?}");
                    None
                }
            }
        }

        fn state(&self, sv: &str) -> PathBuf {
            self.dir.path().join(sv)
        }
    }

    impl Drop for Subvolumes {
        fn drop(&mut self) {
            // An empty subvolume is removed by `rmdir` (Linux 4.18+); a
            // `btrfs subvolume delete` would need root.
            for sv in ["a", "b"] {
                let _ = std::fs::remove_dir_all(self.state(sv));
            }
        }
    }

    /// Must-fix of the fuse-inval-hang review: two state dirs in two
    /// subvolumes of one btrfs, whose `daemon.lock`s share an inode number,
    /// look alike in `/proc/locks`. Another process holds `b`'s lock; `a`'s
    /// holder must not be taken for it — not classified (it is no holder
    /// of `a`'s), not taken over (even when it would be wedged), and a
    /// reaper watching `a`'s daemon must not act on it.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_lock_on_another_subvolume_is_not_taken_for_ours() {
        let _hook = wedged_hook_guard();
        let Some(subvolumes) = Subvolumes::make() else {
            return;
        };
        let (a, b) = (subvolumes.state("a"), subvolumes.state("b"));
        // `-o`: only flock(1) itself holds the lock (its `sleep` does not
        // inherit the fd); its own process group, so both go at the end.
        let mut other = {
            use std::os::unix::process::CommandExt;
            std::process::Command::new("flock")
                .arg("-o")
                .arg(b.join(LOCK_NAME))
                .args(["sleep", "60"])
                .process_group(0)
                .spawn()
                .expect("running flock(1)")
        };
        let other_pid = other.id();
        let deadline = Instant::now() + Duration::from_secs(10);
        while !lock_holder_pids(&b.join(LOCK_NAME)).contains(&other_pid) {
            assert!(Instant::now() < deadline, "flock(1) never took b's lock");
            std::thread::sleep(Duration::from_millis(20));
        }
        let outcome = std::panic::catch_unwind(|| {
            // The ambiguity itself: `a`'s unheld lock reads as held by
            // `b`'s holder, which has only `b`'s open.
            assert!(lock_holder_pids(&a.join(LOCK_NAME)).contains(&other_pid));
            assert!(!native().file_lock.opened_by(other_pid, &a.join(LOCK_NAME)));
            assert!(native().file_lock.opened_by(other_pid, &b.join(LOCK_NAME)));
            assert!(
                matches!(holder(&a), Holder::Unknown { .. }),
                "{:?}",
                holder(&a)
            );
            // b's holder is confirmed by its open file (no daemon.pid).
            assert!(
                matches!(holder(&b), Holder::Live { pid, .. } if pid == other_pid),
                "{:?}",
                holder(&b)
            );
            // Even assumed wedged, it is no holder of `a`'s to take over.
            assume_wedged_for_test(other_pid);
            let taken = take_over(&a, other_pid);
            assume_wedged_for_test(0);
            assert!(!matches!(taken, Ok(true)), "took a over from b's holder");
            assert!(a.join(LOCK_NAME).exists());
            // A `daemon.pid` naming it is what confirms a holder.
            std::fs::write(a.join("daemon.pid"), other_pid.to_string()).unwrap();
            assert!(
                matches!(holder(&a), Holder::Live { pid, .. } if pid == other_pid),
                "{:?}",
                holder(&a)
            );
            std::fs::remove_file(a.join("daemon.pid")).unwrap();
            // Our own lock on `a` beside it: the reaper finds its parent
            // among the pids and stays until the lock is released.
            let file = native()
                .file_lock
                .lock(std::fs::File::create(a.join(LOCK_NAME)).unwrap())
                .unwrap();
            assert!(matches!(holder(&a), Holder::Live { pid, .. } if pid == std::process::id()));
            let (tx, rx) = std::sync::mpsc::channel();
            let state = a.clone();
            std::thread::spawn(move || {
                let _ = tx
                    .send(reaper_main(std::process::id(), &state, &AtomicBool::new(false)).is_ok());
            });
            assert!(
                rx.recv_timeout(REAPER_POLL * (REAPER_RELEASED_POLLS + 3))
                    .is_err(),
                "the reaper left while its parent held the lock"
            );
            drop(file);
            assert_eq!(rx.recv_timeout(Duration::from_secs(10)), Ok(true));
            assert!(!a.join(REAPER_LOG).exists(), "nothing was reaped");
        });
        // SAFETY: plain syscall on the process group of our own child.
        unsafe { libc::kill(-(other_pid as libc::pid_t), libc::SIGKILL) };
        let _ = other.wait();
        drop(subvolumes);
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    /// With the holder assumed wedged (the test hook), the takeover moves
    /// the held inode aside and clears the stale socket and pid file;
    /// a fresh lock is then free to take even though the old one is
    /// still held.
    #[cfg(target_os = "linux")]
    #[test]
    fn takeover_rotates_the_held_lock() {
        let _hook = wedged_hook_guard();
        let dir = tempfile::tempdir().unwrap();
        let lock = dir.path().join(LOCK_NAME);
        let file = native()
            .file_lock
            .lock(std::fs::File::create(&lock).unwrap())
            .unwrap();
        std::fs::write(
            dir.path().join("daemon.pid"),
            std::process::id().to_string(),
        )
        .unwrap();
        // The wedged daemon's socket, where its locator says it is.
        let sock = dir.path().join("wedged.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&sock).unwrap();
        constellation_control::transport::record_socket(dir.path(), &sock).unwrap();
        let pid = std::process::id();
        assume_wedged_for_test(pid);
        let outcome = take_over(dir.path(), pid);
        assume_wedged_for_test(0);
        assert!(outcome.unwrap());
        assert!(!lock.exists());
        assert!(dir
            .path()
            .join(format!("daemon.lock.wedged-{pid}"))
            .exists());
        assert!(!sock.exists());
        assert!(constellation_control::transport::locate_socket(dir.path()).is_none());
        assert!(!dir.path().join("daemon.pid").exists());
        // The fresh lock is free while the old inode stays held.
        let fresh = std::fs::File::create(&lock).unwrap();
        assert!(native().file_lock.try_lock(fresh).unwrap().is_some());
        drop(file);
        // A lock that nobody holds isn't moved, whatever its last holder is.
        std::fs::write(dir.path().join("daemon.pid"), pid.to_string()).unwrap();
        assume_wedged_for_test(pid);
        let outcome = take_over(dir.path(), pid);
        assume_wedged_for_test(0);
        assert!(!outcome.unwrap());
        assert!(lock.exists());
    }
}
