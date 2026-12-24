//! Linux: everything from `/proc`, `/sys/fs/fuse`, `fallocate(2)`,
//! `flock(2)` and `fusermount3`, plus the privileged, fusermount3-free
//! FUSE mount ([`fuse_mount_fd`]).
//!
//! The `/proc` text parsers are public free functions ([`parse_mountinfo`],
//! [`parse_process_facts`], [`flock_pids_in`]) so the shapes seen in the
//! field can be tested verbatim, here and by the callers whose decisions
//! depend on them.

use std::ffi::CString;
use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use constellation_types::Rdev;

use crate::lifecycle::ManualLifecycle;
use crate::mounts::{HeldMount, MountEntry, MountOpts, MountTable, UnmountMode};
use crate::process::{Process, ProcessFacts, TaskFacts, ThreadRef};
use crate::secrets::FileSecretStore;
use crate::unix::{ForkDaemon, XdgDirs};
use crate::HostServices;
use replicix_platform_lite::FileLock;

pub(crate) fn host_services() -> HostServices {
    let dirs = Arc::new(XdgDirs);
    let file_lock = file_lock();
    HostServices {
        dirs: dirs.clone(),
        process: Arc::new(LinuxProcess),
        daemon: Arc::new(ForkDaemon),
        file_lock: file_lock.clone(),
        fs: Arc::new(replicix_platform_lite::NativeFs),
        secrets: Arc::new(FileSecretStore::in_config_dir(dirs, file_lock)),
        lifecycle: Arc::new(ManualLifecycle::new()),
        mounts: Arc::new(LinuxMounts),
    }
}

pub(crate) fn file_lock() -> Arc<dyn FileLock> {
    Arc::new(replicix_platform_lite::FlockLock {
        holders: flock_holder_pids,
        opened_by: has_open,
    })
}

fn cstring(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "path contains a NUL byte"))
}

// ---------------------------------------------------------------- locks

/// The pids `/proc/locks` names for an `FLOCK` on `lock`'s inode.
///
/// `/proc/locks` names an inode by its *superblock's* device
/// (`i_sb->s_dev`), which is not always the `st_dev` a `stat(2)` reports:
/// btrfs gives every subvolume an anonymous device of its own (a lock on
/// `/var` of a Fedora host shows as `00:25:<ino>` while `stat` says
/// `0:38`), and overlayfs may report a lower layer's. Looked up by the
/// `stat` device alone, the lock of a live daemon on such a filesystem
/// reads as released — which once made every zombie reaper on a btrfs
/// state dir leave within 1.5 s of its start, so a wedged daemon was never
/// reaped. So the inode is looked for under both devices: `stat`'s and
/// the one mountinfo reports for the mount the file is on (found by the
/// open file's `mnt_id`), which is the superblock's.
///
/// The superblock's key is ambiguous: every subvolume of one btrfs numbers
/// its inodes from 257 under that one device, so two `daemon.lock`s in two
/// subvolumes both show as `00:25:257`. Every matching pid is returned;
/// [`has_open`] tells the one that holds *this* file.
fn flock_holder_pids(lock: &Path) -> Vec<u32> {
    use std::os::unix::fs::MetadataExt;
    // A second open file description of a flock'd file leaves the lock
    // alone when it closes (unlike a POSIX lock's).
    let Ok(file) = File::open(lock) else {
        return Vec::new();
    };
    let Ok(meta) = file.metadata() else {
        return Vec::new();
    };
    let key = |major: u32, minor: u32| format!("{major:02x}:{minor:02x}:{}", meta.ino());
    let dev = meta.dev();
    let mut keys = vec![key(libc::major(dev), libc::minor(dev))];
    if let Some((major, minor)) = superblock_dev(&file) {
        keys.push(key(major, minor));
    }
    // `/proc/locks` is a seq_file: the kernel returns about a page of lines
    // per `read(2)`, holds the list only within one, and resumes the next at
    // a line number. Locks dropped in between by any process of the host
    // move a line that was there throughout back over that boundary, and it
    // is skipped. A lock that reads as absent is therefore looked for again;
    // one that is really released stays absent in every snapshot. A held one
    // can still be skipped in all of them (the kernel offers no larger read):
    // a caller that acts on an absence asks `Process::holds_flock`.
    for first_read in PROC_LOCKS_FIRST_READS {
        let Some(locks) = read_proc_locks(first_read) else {
            return Vec::new();
        };
        let pids = flock_pids_in(&locks, &keys);
        if !pids.is_empty() {
            return pids;
        }
    }
    Vec::new()
}

/// The first `read(2)`'s size in each snapshot of `/proc/locks` taken before
/// a lock is taken as released. Where one read ends and the next begins is
/// where a line can be skipped, and repeating the same reads repeats the same
/// places (a reader's own walk holds up the processes that then drop their
/// locks, so it repeats the skip too). Every other snapshot therefore starts
/// with half a 4 KiB page, which moves those places: a line at one in one
/// snapshot is well inside a read in the next.
const PROC_LOCKS_FIRST_READS: [usize; 4] = [PROC_LOCKS_CAPACITY, 2048, PROC_LOCKS_CAPACITY, 2048];

/// Room for a whole snapshot, so that the reads are as large as they can be.
const PROC_LOCKS_CAPACITY: usize = 1 << 16;

/// `/proc/locks`, its first `read(2)` asking for at most `first_read` bytes
/// and the rest with large buffers: each read is a point where the list may
/// change under the reader.
fn read_proc_locks(first_read: usize) -> Option<String> {
    use std::io::Read;
    let mut file = File::open("/proc/locks").ok()?;
    let mut bytes = Vec::with_capacity(PROC_LOCKS_CAPACITY);
    (&mut file)
        .take(first_read as u64)
        .read_to_end(&mut bytes)
        .ok()?;
    file.read_to_end(&mut bytes).ok()?;
    String::from_utf8(bytes).ok()
}

/// Whether `pid` has `path`'s file open: an fd under any of its threads'
/// `/proc/<pid>/task/<tid>/fd` whose target has `stat(path)`'s device and
/// inode. `stat` through the fd link reports the subvolume's own device,
/// so unlike `/proc/locks`' key this tells two subvolumes' files apart.
/// Every thread is looked at because a zombie thread-group leader (a
/// daemon `kill -9`ed while another thread is stuck in the kernel) has no
/// file table of its own any more; the stuck thread still has it.
fn has_open(pid: u32, path: &Path) -> bool {
    let Ok(want) = std::fs::metadata(path) else {
        return false;
    };
    file_table(pid).any(|fd| is_file(&fd, &want))
}

/// `pid`'s descriptors, as `/proc/<pid>/task/<tid>/fd/<fd>`. Threads share one
/// file table (the daemon never unshares it): those of the first thread that
/// still has one.
fn file_table(pid: u32) -> impl Iterator<Item = PathBuf> {
    let tasks = std::fs::read_dir(format!("/proc/{pid}/task"));
    tasks
        .into_iter()
        .flatten()
        .flatten()
        .find_map(|task| {
            let fds = std::fs::read_dir(task.path().join("fd")).ok()?;
            let mut fds = fds.flatten().map(|fd| fd.path()).peekable();
            fds.peek().is_some().then_some(fds)
        })
        .into_iter()
        .flatten()
}

/// Whether the open file behind `fd` is `want`'s.
fn is_file(fd: &Path, want: &std::fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(fd).is_ok_and(|meta| meta.dev() == want.dev() && meta.ino() == want.ino())
}

/// Whether the open file behind `fd` (a `/proc/.../fd/<fd>`) holds an
/// `flock`: its `fdinfo` lists the open file's own locks, read in one go
/// under the lock of the file's lock list, whatever else the host locks.
fn descriptor_holds_flock(fd: &Path) -> bool {
    let (Some(table), Some(number)) = (fd.parent(), fd.file_name()) else {
        return false;
    };
    std::fs::read_to_string(table.with_file_name("fdinfo").join(number)).is_ok_and(|info| {
        // `lock:\t1: FLOCK  ADVISORY  WRITE 161984 103:01:2098107 0 EOF`
        info.lines()
            .filter_map(|line| line.strip_prefix("lock:"))
            .any(|lock| lock.split_whitespace().nth(1) == Some("FLOCK"))
    })
}

/// The `major:minor` mountinfo reports for the mount `file` is on.
fn superblock_dev(file: &File) -> Option<(u32, u32)> {
    let fdinfo = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", file.as_raw_fd())).ok()?;
    let mnt_id = status_field(&fdinfo, "mnt_id")?;
    let mountinfo = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    mount_device_in(&mountinfo, mnt_id)
}

/// The `major:minor` of mount `mnt_id` in a `/proc/<pid>/mountinfo`.
pub fn mount_device_in(mountinfo: &str, mnt_id: &str) -> Option<(u32, u32)> {
    mountinfo.lines().find_map(|line| {
        // `95 44 0:37 /var /var rw,relatime shared:173 - btrfs /dev/nvme0n1p3 rw`
        let mut fields = line.split(' ');
        if fields.next()? != mnt_id {
            return None;
        }
        let (major, minor) = fields.nth(1)?.split_once(':')?;
        Some((major.parse().ok()?, minor.parse().ok()?))
    })
}

/// The pids of the `FLOCK` lines on any of `inodes` (`maj:min:ino`, as
/// `/proc/locks` prints it) in `locks`, each once, in order.
pub fn flock_pids_in(locks: &str, inodes: &[String]) -> Vec<u32> {
    let mut pids = Vec::new();
    for line in locks.lines() {
        // `1: FLOCK  ADVISORY  WRITE 161984 103:01:2098107 0 EOF`
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() >= 6 && fields[1] == "FLOCK" && inodes.iter().any(|i| fields[5] == i) {
            if let Ok(pid) = fields[4].parse() {
                if !pids.contains(&pid) {
                    pids.push(pid);
                }
            }
        }
    }
    pids
}

// -------------------------------------------------------------- process

struct LinuxProcess;

/// `Key:\tvalue` from a `/proc/<pid>/status`.
pub fn status_field<'a>(status: &'a str, key: &str) -> Option<&'a str> {
    status
        .lines()
        .find_map(|l| l.strip_prefix(key).and_then(|r| r.strip_prefix(':')))
        .map(str::trim)
}

fn sigkill_pending(status: &str) -> bool {
    // Signal 9 is bit 8 of the pending masks.
    ["SigPnd", "ShdPnd"].iter().any(|key| {
        status_field(status, key)
            .and_then(|hex| u64::from_str_radix(hex, 16).ok())
            .is_some_and(|mask| mask & (1 << 8) != 0)
    })
}

/// Whether reading a thread's file in `/proc` failed because the thread has ended.
fn task_is_gone(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ESRCH)
}

/// [`ProcessFacts`] from the leader's `/proc/<pid>/status` and the other
/// threads' `task/<tid>/status`.
pub fn parse_process_facts(status: &str, tasks: &[String]) -> ProcessFacts {
    let state = status_field(status, "State").unwrap_or("?").to_string();
    ProcessFacts {
        name: status_field(status, "Name").unwrap_or("?").to_string(),
        zombie: state.starts_with('Z'),
        dead: state.starts_with('X'),
        released_mm: status_field(status, "State").is_some()
            && status_field(status, "VmSize").is_none(),
        state,
        sigkill_pending: sigkill_pending(status),
        tasks: tasks
            .iter()
            .map(|t| TaskFacts {
                state: status_field(t, "State").unwrap_or("?").to_string(),
                sigkill_pending: sigkill_pending(t),
                has_mm: status_field(t, "VmSize").is_some(),
            })
            .collect(),
    }
}

/// `(Tgid, PPid)` from a `/proc/<pid>/status`.
pub fn parse_lineage(status: &str) -> Option<(u32, u32)> {
    let tgid = status_field(status, "Tgid")?.parse().ok()?;
    let ppid = status_field(status, "PPid")?.parse().ok()?;
    Some((tgid, ppid))
}

/// `starttime` (field 22) from a `/proc/<pid>/stat`; the command name
/// before it may hold spaces and parentheses, so fields count from the
/// last `)`.
pub fn parse_start_time(stat: &str) -> Option<u64> {
    let rest = &stat[stat.rfind(')')? + 1..];
    rest.split_whitespace().nth(19)?.parse().ok()
}

/// pidfs's `statfs` magic (`PID_FS_MAGIC`, Linux >= 6.9).
const PID_FS_MAGIC: i64 = 0x5049_4446;

/// Whether processes are named by their pidfs identity
/// ([`pidfs_identity`]): `Err` says why not. Probed once, on our own pid,
/// and kept for the daemon's life, so the two schemes are never mixed: on
/// a pidfs host a pid that `pidfd_open(2)` refuses later (gone, out of
/// descriptors, not visible from our pid namespace) is unknown — `lineage`
/// answers `Err`, and callers name it by pid alone — never by its start
/// time. Only on 64-bit hosts, where the number is never reused.
fn pidfs() -> Result<(), &'static str> {
    static PIDFS: std::sync::OnceLock<Result<(), &'static str>> = std::sync::OnceLock::new();
    *PIDFS.get_or_init(|| {
        if !cfg!(target_pointer_width = "64") {
            return Err("pidfs inode numbers are reused on 32-bit hosts");
        }
        let Ok(fd) = pidfd_open(std::process::id()) else {
            return Err("pidfd_open(2) failed (kernel < 5.3, or refused by a seccomp filter)");
        };
        // SAFETY: a zeroed statfs is valid; the kernel fills it.
        let mut st: libc::statfs = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is an open descriptor and `st` is ours.
        if unsafe { libc::fstatfs(fd.as_raw_fd(), &mut st) } != 0 {
            return Err("fstatfs(2) of a pidfd failed");
        }
        #[allow(clippy::unnecessary_cast)] // `f_type`'s width differs per arch
        let magic = st.f_type as i64;
        if magic != PID_FS_MAGIC {
            return Err("pidfds are not on pidfs (kernel < 6.9, or CONFIG_FS_PID=n)");
        }
        Ok(())
    })
}

fn pidfd_open(pid: u32) -> io::Result<OwnedFd> {
    // SAFETY: pidfd_open(2) takes a pid and flags and returns a new
    // descriptor or -1.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the descriptor was just returned to us and nothing else owns it.
    Ok(unsafe { <OwnedFd as std::os::fd::FromRawFd>::from_raw_fd(fd as libc::c_int) })
}

/// Process `tgid`'s identity across pid reuse on pidfs: the inode number
/// of its pidfd, its `struct pid`'s number (`pidfd_open(2)`, Linux >= 6.9).
/// On 64-bit hosts it is one per process for the boot, never 0 and never
/// given to another (a 64-bit counter; 32-bit hosts reuse it, so
/// [`pidfs`] is false there). The same from every thread, and kept across
/// an `execve(2)` from a thread that is not the leader (the leader's
/// `struct pid` goes to the exec'ing thread), where the start time changes.
///
/// Not the start time from `/proc/<pid>/stat`, because a FUSE request can
/// come from inside its caller's `execve(2)`, and reading `stat` there can
/// wait for that very exec. Since 6650527444da ("proc: protect
/// ptrace_may_access() with exec_update_lock (part 1)", Linux 7.2-rc1,
/// `Cc: stable`) `/proc/<pid>/stat` and `wchan` take the task's
/// `exec_update_lock`, and until e780259b54e6 ("exec: do_close_on_exec()
/// before taking exec_update_lock", 7.3-rc3, `Cc: stable`) `execve`
/// closes the caller's `O_CLOEXEC` descriptors while it holds that lock
/// for writing: a `FLUSH` for each one on a FUSE mount, waited for without
/// interruption. A daemon reading `stat` to answer that `FLUSH` waited for
/// the exec that waited for the daemon, until the connection was aborted
/// (plan 31's closing gate, on a kernel with the first commit and not the
/// second: every `git` that a process holding an `flock` on the mount
/// forked). A `READ` of a binary stored on the mount can come from the
/// same window (the exec loading it), and a read is fenced, so it names
/// its caller too. `/proc/<pid>/status` and a pidfd wait for nothing the
/// task holds.
fn pidfs_identity(tgid: u32) -> io::Result<u64> {
    let fd = pidfd_open(tgid)?;
    // SAFETY: a zeroed stat is valid; the kernel fills it.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor and `st` is ours.
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(st.st_ino)
}

/// `Groups:` of a `/proc/<pid>/status`.
pub fn parse_groups(status: &str) -> Vec<u32> {
    status_field(status, "Groups")
        .unwrap_or("")
        .split_whitespace()
        .filter_map(|g| g.parse().ok())
        .collect()
}

fn gettid() -> u64 {
    // SAFETY: gettid(2) takes no arguments and cannot fail.
    unsafe { libc::gettid() as u64 }
}

impl Process for LinuxProcess {
    fn hostname(&self) -> io::Result<String> {
        crate::unix::hostname()
    }

    fn is_alive(&self, pid: u32) -> bool {
        Path::new(&format!("/proc/{pid}")).exists()
    }

    fn holds_flock(&self, pid: u32, path: &Path) -> bool {
        let Ok(want) = std::fs::metadata(path) else {
            return false;
        };
        // (No other descriptor is asked for its file: a dead daemon's can be on
        // a mount of its own, where the question waits for good.)
        file_table(pid).any(|fd| descriptor_holds_flock(&fd) && is_file(&fd, &want))
    }

    fn facts(&self, pid: u32) -> io::Result<ProcessFacts> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))
            .map_err(|e| io::Error::new(e.kind(), format!("/proc/{pid}/status: {e}")))?;
        let mut tasks = Vec::new();
        // (A thread that can't be read may be a running one; only one that is gone
        // doesn't count.)
        for entry in std::fs::read_dir(format!("/proc/{pid}/task"))? {
            let entry = entry?;
            if entry.file_name().to_string_lossy() == pid.to_string() {
                continue;
            }
            match std::fs::read_to_string(entry.path().join("status")) {
                Ok(s) => tasks.push(s),
                Err(e) if task_is_gone(&e) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(parse_process_facts(&status, &tasks))
    }

    fn supplementary_groups(&self, pid: u32) -> io::Result<Vec<u32>> {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
        Ok(parse_groups(&status))
    }

    fn lineage_waits_for_exec(&self) -> Option<String> {
        pidfs().err().map(|why| {
            format!(
                "processes are named by their start time from /proc/<pid>/stat: {why}; on a \
                 kernel with 6650527444da and without e780259b54e6 a close a process sends from \
                 inside its execve(2) can hang while this node holds a cluster lock"
            )
        })
    }

    fn lineage(&self, pid: u32) -> io::Result<crate::Lineage> {
        // `status` names no lock the task can hold; see `pidfs_identity`
        // for why the start time is not read where pidfs exists.
        let status = std::fs::read_to_string(format!("/proc/{pid}/status"))?;
        let (tgid, ppid) = parse_lineage(&status).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "no Tgid/PPid in the status")
        })?;
        if pidfs().is_ok() {
            let start = pidfs_identity(tgid)?;
            return Ok(crate::Lineage { tgid, ppid, start });
        }
        let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
        let start = parse_start_time(&stat).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "no starttime in the stat")
        })?;
        Ok(crate::Lineage { tgid, ppid, start })
    }

    fn effective_ids(&self) -> (u32, u32) {
        crate::unix::effective_ids()
    }

    fn thread_count(&self) -> Option<u64> {
        std::fs::read_to_string("/proc/self/status")
            .ok()?
            .lines()
            .find_map(|l| l.strip_prefix("Threads:"))
            .and_then(|v| v.trim().parse().ok())
    }

    fn memory_budget(&self) -> Option<u64> {
        let contents = std::fs::read_to_string("/proc/meminfo").ok()?;
        let host_kib = contents
            .lines()
            .find_map(|line| line.strip_prefix("MemTotal:"))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        let host = host_kib.checked_mul(1024)?;
        let cgroup = [
            "/sys/fs/cgroup/memory.max",
            "/sys/fs/cgroup/memory/memory.limit_in_bytes",
        ]
        .into_iter()
        .filter_map(|path| std::fs::read_to_string(path).ok())
        .filter_map(|value| value.trim().parse::<u64>().ok())
        .filter(|value| *value < u64::MAX / 2)
        .min();
        Some(cgroup.map_or(host, |limit| limit.min(host)))
    }

    fn allowed_cpus(&self) -> io::Result<Vec<usize>> {
        // SAFETY: a zeroed set is valid; the kernel fills it.
        let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
        // SAFETY: our own affinity, into a set of the right size.
        let rc = unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok((0..libc::CPU_SETSIZE as usize)
            // SAFETY: `cpu` is below CPU_SETSIZE.
            .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
            .collect())
    }

    fn current_thread(&self) -> ThreadRef {
        let tid = gettid();
        ThreadRef { tid, handle: tid }
    }

    fn enable_backtraces(&self, label: &'static str) -> io::Result<()> {
        crate::unix::enable_backtraces(label, gettid)
    }

    fn request_backtrace(&self, thread: ThreadRef) -> io::Result<()> {
        // `tgkill` rather than `pthread_kill`: a tid that has exited
        // meanwhile fails with ESRCH instead of being undefined behaviour.
        // SAFETY: tgkill(2) with this process's pid and a thread id.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_tgkill,
                libc::getpid(),
                thread.handle as libc::pid_t,
                libc::SIGUSR2,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    fn die_with_parent(&self, cmd: &mut Command) -> io::Result<()> {
        use std::os::unix::process::CommandExt;
        // SAFETY: only async-signal-safe calls (prctl, getppid, _exit) run
        // in the forked child before exec.
        // No log call in this closure (plan 44 §4.4): it runs in the forked
        // child, where the log mutex another thread of the daemon held at the
        // fork stays locked for good.
        unsafe {
            let parent = libc::getpid();
            cmd.pre_exec(move || {
                if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM as libc::c_ulong) != 0 {
                    return Err(io::Error::last_os_error());
                }
                // The parent may have died between fork and prctl.
                if libc::getppid() != parent {
                    libc::_exit(1);
                }
                Ok(())
            });
        }
        Ok(())
    }

    fn suspend(&self, pid: u32) -> io::Result<()> {
        crate::unix::signal_process(pid, libc::SIGSTOP)
    }

    fn resume(&self, pid: u32) -> io::Result<()> {
        crate::unix::signal_process(pid, libc::SIGCONT)
    }

    fn kill(&self, pid: u32) -> io::Result<()> {
        crate::unix::signal_process(pid, libc::SIGKILL)
    }
}

// --------------------------------------------------------------- mounts

struct LinuxMounts;

/// Without the `\040`-style escapes of a mountinfo field.
fn unescape_mountinfo(field: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut i = 0;
    while i < field.len() {
        let octal = match field[i] {
            b'\\' => field.get(i + 1..i + 4).and_then(|octal| {
                let octal = std::str::from_utf8(octal).ok()?;
                u8::from_str_radix(octal, 8).ok()
            }),
            _ => None,
        };
        out.push(octal.unwrap_or(field[i]));
        i += if octal.is_some() { 4 } else { 1 };
    }
    out
}

/// The mounts in a `/proc/<pid>/mountinfo`: bytes, as a path can be any.
pub fn parse_mountinfo(text: &[u8]) -> Vec<MountEntry> {
    text.split(|b| *b == b'\n')
        .filter_map(parse_mount)
        .collect()
}

/// `36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw,errors=continue`
fn parse_mount(line: &[u8]) -> Option<MountEntry> {
    let fields: Vec<&[u8]> = line.split(|b| *b == b' ').collect();
    // (After the six fixed fields come optional ones, up to the separator.)
    let separator = fields.iter().skip(6).position(|f| *f == b"-")? + 6;
    let (fstype, source) = (fields.get(separator + 1)?, fields.get(separator + 2)?);
    let device = std::str::from_utf8(fields[2]).ok()?;
    let (major, minor) = device.split_once(':')?;
    let text = |field: &[u8]| String::from_utf8_lossy(field).into_owned();
    Some(MountEntry {
        mountpoint: std::ffi::OsString::from_vec(unescape_mountinfo(fields[4])).into(),
        fstype: text(fstype),
        source: text(&unescape_mountinfo(source)),
        device: Some(Rdev::new(major.parse().ok()?, minor.parse().ok()?)),
        id: text(fields[0]).parse().ok(),
    })
}

fn fusectl(connection: u32, file: &str) -> PathBuf {
    PathBuf::from(format!("/sys/fs/fuse/connections/{connection}/{file}"))
}

fn umount2(path: &Path, flags: libc::c_int) -> io::Result<()> {
    let c = cstring(path)?;
    // SAFETY: `c` is a valid NUL-terminated path for the call.
    if unsafe { libc::umount2(c.as_ptr(), flags) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// The connection's number and its `abort` file in fusectl: that is made with the
/// connection, and its inode number and change time don't come twice. (A chmod of it, or
/// fusectl mounted anew, changes them: the connection is then not known any more.)
fn fuse_key(connection: u32, abort: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    let (ino, s, ns) = (abort.ino(), abort.ctime(), abort.ctime_nsec());
    format!("{connection} {ino} {s}.{ns:09}")
}

impl HeldMount {
    /// Ask the mounted file system for its root's attributes, never the kernel's cache.
    /// Waits for as long as it doesn't answer.
    pub fn ask(&self) -> io::Result<()> {
        // SAFETY: an all-zero `statx` is a valid value.
        let mut stat: libc::statx = unsafe { std::mem::zeroed() };
        // SAFETY: an open descriptor, an empty path, and a `statx` for the call to fill.
        let rc = unsafe {
            libc::statx(
                self.root.as_raw_fd(),
                c"".as_ptr(),
                libc::AT_EMPTY_PATH | libc::AT_STATX_FORCE_SYNC,
                libc::STATX_BASIC_STATS,
                &raw mut stat,
            )
        };
        match rc {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }

    /// Unmount it lazily, unless something else is on top at its place.
    ///
    /// The kernel can't be told to leave alone what is on top: also by the descriptor it
    /// goes to that, so the look comes immediately before. What is left is a mount made on
    /// top between the two. One that came after this one was unmounted is safe by the
    /// descriptor, but not without the privilege: `fusermount3` takes a path (and only a
    /// mount of the same user).
    pub fn detach(&self) -> io::Result<()> {
        let place = &self.entry.mountpoint;
        let top = LinuxMounts.hold(place)?;
        if top.is_none_or(|top| top.entry.id != self.entry.id) {
            return Err(io::Error::other("something else is mounted there now"));
        }
        let root = PathBuf::from(format!("/proc/self/fd/{}", self.root.as_raw_fd()));
        match umount2(&root, libc::MNT_DETACH) {
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {}
            done => return done,
        }
        LinuxMounts.unmount(place, UnmountMode::Lazy)
    }
}

impl MountTable for LinuxMounts {
    fn list(&self) -> io::Result<Vec<MountEntry>> {
        Ok(parse_mountinfo(&std::fs::read("/proc/self/mountinfo")?))
    }

    fn unique_id(&self, path: &Path) -> Option<u64> {
        /// `STATX_MNT_ID_UNIQUE` (Linux 6.8).
        const MNT_ID_UNIQUE: libc::c_uint = 0x4000;
        let path = cstring(path).ok()?;
        // SAFETY: an all-zero `statx` is a valid value.
        let mut stat: libc::statx = unsafe { std::mem::zeroed() };
        let flags = libc::AT_STATX_DONT_SYNC | libc::AT_SYMLINK_NOFOLLOW | libc::AT_NO_AUTOMOUNT;
        // SAFETY: a valid path, and a `statx` for the call to fill.
        let rc = unsafe {
            libc::statx(
                libc::AT_FDCWD,
                path.as_ptr(),
                flags,
                MNT_ID_UNIQUE,
                &raw mut stat,
            )
        };
        let id = (rc == 0 && stat.stx_mask & MNT_ID_UNIQUE != 0).then_some(stat.stx_mnt_id)?;
        // (`statmount` is as old, but a container may forbid it.)
        self.exists(id).is_ok_and(|exists| exists).then_some(id)
    }

    fn exists(&self, unique_id: u64) -> io::Result<bool> {
        /// `statmount(2)`, one number on every architecture we build for.
        const STATMOUNT: libc::c_long = 457;
        /// `struct mnt_id_req`, its first version.
        #[repr(C)]
        struct Request {
            size: u32,
            spare: u32,
            unique_id: u64,
            wanted: u64,
        }
        let request = Request {
            size: std::mem::size_of::<Request>() as u32,
            spare: 0,
            unique_id,
            wanted: 0,
        };
        // (Larger than the fixed part of the answer, which is all we ask for.)
        let mut answer = [0u64; 128];
        // SAFETY: `request` has the size it says, `answer` the size passed.
        let rc = unsafe {
            libc::syscall(
                STATMOUNT,
                &raw const request,
                answer.as_mut_ptr(),
                std::mem::size_of_val(&answer),
                0,
            )
        };
        if rc == 0 {
            return Ok(true);
        }
        match io::Error::last_os_error() {
            e if e.raw_os_error() == Some(libc::ENOENT) => Ok(false),
            e => Err(e),
        }
    }

    fn unmount_unaided(&self, path: &Path, lazy: bool) -> io::Result<()> {
        fuse_unmount(path, lazy)
    }

    fn unmount(&self, path: &Path, mode: UnmountMode) -> io::Result<()> {
        let args: &[&str] = match mode {
            UnmountMode::Normal => &["-u"],
            UnmountMode::Lazy => &["-uz"],
            UnmountMode::Force => return umount2(path, libc::MNT_FORCE),
        };
        // `fusermount3` (setuid) is how an unprivileged user unmounts
        // their own FUSE mount.
        let mut last: Option<String> = None;
        for bin in fusermounts() {
            let named = bin.display();
            match Command::new(&bin).args(args).arg(path).output() {
                Ok(done) if done.status.success() => return Ok(()),
                Ok(done) => {
                    let why = String::from_utf8_lossy(&done.stderr);
                    let (args, status) = (args.join(" "), done.status);
                    last = Some(format!("{named} {args}: {status}: {}", why.trim()));
                    break;
                }
                Err(e) => last = last.or(Some(format!("{named}: {e}"))),
            }
        }
        // Root without either helper installed can still do it directly.
        if crate::unix::effective_ids().0 == 0 {
            let flags = if mode == UnmountMode::Lazy {
                libc::MNT_DETACH
            } else {
                0
            };
            return umount2(path, flags);
        }
        Err(io::Error::other(format!(
            "could not unmount {}: {}",
            path.display(),
            last.unwrap_or_default()
        )))
    }

    fn fuse_waiting(&self, connection: u32) -> io::Result<u64> {
        std::fs::read_to_string(fusectl(connection, "waiting"))?
            .trim()
            .parse()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    fn abort_fuse(&self, connection: u32) -> io::Result<()> {
        // `echo 1 > /sys/fs/fuse/connections/<n>/abort`.
        std::fs::write(fusectl(connection, "abort"), "1\n")
    }

    fn fuse_key(&self, connection: u32) -> Option<String> {
        let abort = std::fs::metadata(fusectl(connection, "abort")).ok()?;
        Some(fuse_key(connection, &abort))
    }

    fn abort_fuse_key(&self, key: &str) -> io::Result<()> {
        let connection = key.split(' ').next().and_then(|n| n.parse().ok());
        let connection = connection.ok_or(io::ErrorKind::InvalidInput)?;
        // (Its connection's only, for as long as it is open: once that is gone, a write
        // to it does nothing.)
        let mut abort = std::fs::OpenOptions::new()
            .write(true)
            .open(fusectl(connection, "abort"))?;
        if fuse_key(connection, &abort.metadata()?) != key {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "the connection is gone, and its number is another's",
            ));
        }
        io::Write::write_all(&mut abort, b"1\n")
    }

    fn hold(&self, path: &Path) -> io::Result<Option<HeldMount>> {
        use std::os::unix::fs::OpenOptionsExt;
        let root = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_PATH | libc::O_NOFOLLOW)
            .open(path)?;
        let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", root.as_raw_fd()))?;
        let id = info.lines().find_map(|l| l.strip_prefix("mnt_id:"));
        let id: Option<u64> = id.and_then(|id| id.trim().parse().ok());
        let id = id.ok_or(io::ErrorKind::InvalidData)?;
        let entry = self.list()?.into_iter().find(|m| m.id == Some(id));
        // (Else it is the mount that `path` is a directory of.)
        let entry = entry.filter(|m| m.mountpoint == path);
        Ok(entry.map(|entry| HeldMount { entry, root }))
    }
}

/// Where the setuid helper may be: what `FUSERMOUNT_PATH` names, else
/// `fusermount3`, or `fusermount` on older systems, off the `PATH` too. The
/// first that runs is the one.
fn fusermounts() -> Vec<PathBuf> {
    if let Some(path) = std::env::var_os("FUSERMOUNT_PATH") {
        return vec![path.into()];
    }
    let places = ["", "/sbin/", "/bin/"].into_iter();
    let names = |place| ["fusermount3", "fusermount"].map(|name| format!("{place}{name}").into());
    places.flat_map(names).collect()
}

// ------------------------------------------------------ the FUSE mount

/// A mount made by [`fuse_mount`].
pub struct FuseMount {
    /// What serves it.
    pub fd: OwnedFd,
    /// Made with `mount(2)` ([`fuse_mount_fd`]), so it is unmounted with
    /// `umount2` ([`MountTable::unmount_unaided`]); else through `fusermount3`.
    pub unaided: bool,
}

/// Mount a FUSE filesystem at `target`: with `mount(2)` where this process may,
/// else through `fusermount3`.
pub fn fuse_mount(target: &Path, opts: &MountOpts) -> io::Result<FuseMount> {
    let made = |unaided| move |fd| FuseMount { fd, unaided };
    match fuse_mount_fd(target, opts) {
        Err(e)
            if e.kind() == io::ErrorKind::PermissionDenied
                && crate::unix::effective_ids().0 != 0 =>
        {
            fusermount_fd(target, opts).map(made(false))
        }
        mounted => mounted.map(made(true)),
    }
}

/// [`fuse_mount_fd`] by `fusermount3`: it mounts for this process's user
/// (`user_id`, `group_id` are not asked for), always `nosuid,nodev`, and sends
/// the descriptor over the socket that `_FUSE_COMMFD` names.
fn fusermount_fd(target: &Path, opts: &MountOpts) -> io::Result<OwnedFd> {
    let escaped = |s: &str| s.replace('\\', "\\\\").replace(',', "\\,");
    let mut options = vec![format!("fsname={}", escaped(&opts.fsname))];
    if let Some(subtype) = &opts.subtype {
        options.push(format!("subtype={}", escaped(subtype)));
    }
    if let Some(max_read) = opts.max_read {
        options.push(format!("max_read={max_read}"));
    }
    for (asked, option) in [
        (opts.allow_other, "allow_other"),
        (opts.default_permissions, "default_permissions"),
        (opts.read_only, "ro"),
    ] {
        if asked {
            options.push(option.to_string());
        }
    }
    let options = options.join(",");
    let mut missing = None;
    for bin in fusermounts() {
        let (ours, theirs) = UnixStream::pair()?;
        // As its stdin the socket needs no hook between `fork` and `exec`, so
        // the helper is spawned without a fork, which would write-protect
        // every page of a large daemon.
        let child = Command::new(&bin)
            .args(["-o", &options, "--"])
            .arg(target)
            .env("_FUSE_COMMFD", "0")
            .stdin(OwnedFd::from(theirs))
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn();
        let child = match child {
            Ok(child) => child,
            Err(e) => {
                let why = || io::Error::new(e.kind(), format!("{}: {e}", bin.display()));
                missing.get_or_insert_with(why);
                continue;
            }
        };
        // (The helper holds the other end alone: it ends without a message if
        // it fails.)
        let sent = receive_fd(&ours);
        let done = child.wait_with_output()?;
        return match sent? {
            Some(fd) => Ok(fd),
            None => {
                let why = String::from_utf8_lossy(&done.stderr);
                let kind = match why.contains("user_allow_other") {
                    true => io::ErrorKind::PermissionDenied,
                    false => io::ErrorKind::Other,
                };
                let (bin, target) = (bin.display(), target.display());
                let why = format!(
                    "mounting FUSE at {target}: {bin}: {}: {}",
                    done.status,
                    why.trim()
                );
                Err(io::Error::new(kind, why))
            }
        };
    }
    Err(missing.unwrap_or_else(|| io::Error::other("no fusermount3")))
}

/// The descriptor of the next message on `sock`; `None` at its end.
fn receive_fd(sock: &UnixStream) -> io::Result<Option<OwnedFd>> {
    let mut byte = 0u8;
    let mut iov = libc::iovec {
        iov_base: (&raw mut byte).cast(),
        iov_len: 1,
    };
    // (Aligned as a `cmsghdr` has to be, and ample for one descriptor.)
    let mut control = [0u64; 8];
    // SAFETY: an all-zero `msghdr` is a valid empty one.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_iov = &raw mut iov;
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = std::mem::size_of_val(&control) as _;
    loop {
        // SAFETY: every pointer in `message` is valid for the call.
        let n =
            unsafe { libc::recvmsg(sock.as_raw_fd(), &raw mut message, libc::MSG_CMSG_CLOEXEC) };
        match n {
            0 => return Ok(None),
            n if n > 0 => break,
            _ => {
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
        }
    }
    // SAFETY: the kernel filled `control`; the header, if there is one, lies
    // within it, and with this level and type its data is a descriptor that is
    // ours from here on.
    unsafe {
        let header = libc::CMSG_FIRSTHDR(&message);
        if header.is_null()
            || (*header).cmsg_level != libc::SOL_SOCKET
            || (*header).cmsg_type != libc::SCM_RIGHTS
        {
            return Err(io::Error::other("fusermount sent no descriptor"));
        }
        let fd = std::ptr::read_unaligned(libc::CMSG_DATA(header).cast::<RawFd>());
        Ok(Some(OwnedFd::from_raw_fd(fd)))
    }
}

/// Mount a FUSE filesystem at `target` with `mount(2)` directly and return
/// the `/dev/fuse` descriptor that serves it — no `fusermount3`, so it
/// needs `CAP_SYS_ADMIN` (root, or a privileged container such as plan
/// 37's CSI node plugin). The descriptor is close-on-exec; whoever serves
/// the mount reads requests from it (C4's in-place upgrade hands it to the
/// new process, plan 37's node plugin passes it over `SCM_RIGHTS`).
///
/// The kernel options are fuser's own direct-mount ones (`fuse_pure.rs`,
/// `fuse_mount_sys`): `fd=<n>,rootmode=<type bits of target>,
/// user_id=<uid>,group_id=<gid>`, then `allow_other`,
/// `default_permissions` and `max_read=` as `opts` asks. The source is
/// `opts.fsname`, the type `fuse` (or `fuse.<subtype>`), and the flags
/// `MS_NOSUID|MS_NODEV` by default, plus `MS_RDONLY` for a read-only
/// mount.
///
/// The kernel sends `FUSE_INIT` at once and every access to the mount
/// waits for an answer on the returned descriptor: do not `stat` the
/// mountpoint from the thread that is going to serve it before it does.
pub fn fuse_mount_fd(target: &Path, opts: &MountOpts) -> io::Result<OwnedFd> {
    use std::os::unix::fs::MetadataExt;
    let rootmode = std::fs::metadata(target)?.mode() & libc::S_IFMT;
    let dev = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/fuse")?;
    let (euid, egid) = crate::unix::effective_ids();
    let mut data = format!(
        "fd={},rootmode={rootmode:o},user_id={},group_id={}",
        dev.as_raw_fd(),
        opts.user_id.unwrap_or(euid),
        opts.group_id.unwrap_or(egid),
    );
    if opts.allow_other {
        data.push_str(",allow_other");
    }
    if opts.default_permissions {
        data.push_str(",default_permissions");
    }
    if let Some(max_read) = opts.max_read {
        data.push_str(&format!(",max_read={max_read}"));
    }
    let mut flags: libc::c_ulong = 0;
    if opts.nosuid {
        flags |= libc::MS_NOSUID;
    }
    if opts.nodev {
        flags |= libc::MS_NODEV;
    }
    if opts.read_only {
        flags |= libc::MS_RDONLY;
    }
    let fstype = match &opts.subtype {
        Some(subtype) => format!("fuse.{subtype}"),
        None => "fuse".to_string(),
    };
    let invalid = |what: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} contains a NUL byte"),
        )
    };
    let source = CString::new(opts.fsname.as_str()).map_err(|_| invalid("fsname"))?;
    let fstype = CString::new(fstype).map_err(|_| invalid("subtype"))?;
    let data = CString::new(data).map_err(|_| invalid("mount options"))?;
    let target_c = cstring(target)?;
    // SAFETY: every pointer is a valid NUL-terminated string that outlives
    // the call; `dev` stays open across it (the kernel takes its own
    // reference to the file from `fd=`).
    let rc = unsafe {
        libc::mount(
            source.as_ptr(),
            target_c.as_ptr(),
            fstype.as_ptr(),
            flags,
            data.as_ptr().cast(),
        )
    };
    if rc != 0 {
        let e = io::Error::last_os_error();
        return Err(io::Error::new(
            e.kind(),
            format!("mounting FUSE at {}: {e}", target.display()),
        ));
    }
    Ok(OwnedFd::from(dev))
}

/// Unmount a FUSE mount made by [`fuse_mount_fd`] (`umount2`; `lazy`:
/// `MNT_DETACH`, which also works while requests are pending). Privileged,
/// like the mount.
pub fn fuse_unmount(target: &Path, lazy: bool) -> io::Result<()> {
    umount2(target, if lazy { libc::MNT_DETACH } else { 0 })
}

#[cfg(test)]
mod tests {
    use super::*;
    use replicix_platform_lite::open_lock_file;

    #[test]
    fn a_stat_line_yields_the_start_time_whatever_the_command_name() {
        let stat = "4242 (a (weird) name) S 1 4242 4242 0 -1 4194560 100 0 0 0 \
                    1 2 0 0 20 0 1 0 987654 1000 10 18446744073709551615";
        assert_eq!(parse_start_time(stat), Some(987654));
        assert_eq!(parse_start_time("4242 (cut) S 1"), None);
        assert_eq!(parse_start_time("no parenthesis"), None);
    }

    /// A path in any encoding is one more mount, and no line hides the others.
    #[test]
    fn a_mountinfo_of_any_bytes_is_read() {
        let mut text = b"36 35 0:9 / /caf\\351 rw - ext4 \xff rw\n\xff\n1 2 3\n".to_vec();
        text.extend(b"37 35 0:x / /x rw - ext4 x rw\n");
        text.extend(b"38 35 0:10 / /\xff\\04 rw shared:1 - fuse fs rw\n");
        let table = parse_mountinfo(&text);
        let paths: Vec<&[u8]> = table
            .iter()
            .map(|m| m.mountpoint.as_os_str().as_bytes())
            .collect();
        assert_eq!(paths, [&b"/caf\xe9"[..], b"/\xff\\04"]);
        assert_eq!(table[1].id, Some(38));
    }

    /// An unaided mount goes the way it came, also without `fusermount3`; its
    /// unique id is one mount's, while the kernel reuses id and device.
    #[test]
    fn a_unique_id_is_one_mounts() {
        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().canonicalize().unwrap();
        let mount = || match fuse_mount(&place, &MountOpts::new("x")) {
            Ok(mount) => Some(mount),
            Err(e) => {
                eprintln!("skipping: no FUSE mount here ({e})");
                None
            }
        };
        let mut before = Vec::new();
        for _ in 0..3 {
            let Some(mount) = mount() else { return };
            let id = LinuxMounts.unique_id(&place);
            match mount.unaided {
                true => LinuxMounts.unmount_unaided(&place, true).unwrap(),
                false => LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap(),
            }
            let Some(id) = id else {
                eprintln!("skipping: a kernel before 6.8");
                return;
            };
            assert!(!LinuxMounts.exists(id).unwrap(), "exists after its unmount");
            assert!(!before.contains(&id), "{id} again");
            before.push(id);
        }
    }

    #[test]
    fn mountinfo_lines_yield_the_device_type_source_and_unescaped_mountpoint() {
        let text = "\
36 35 98:0 /mnt1 /mnt2 rw,noatime master:1 - ext3 /dev/root rw,errors=continue
1207 30 0:48 / /mnt/cbench/mnt6/c6daws rw,nosuid,nodev,relatime - fuse c6daws rw,user_id=1000,group_id=1000,default_permissions
1208 30 0:49 / /tmp/with\\040space rw - fuse my\\011fs rw
garbage line without the separator
";
        let got = parse_mountinfo(text.as_bytes());
        assert_eq!(
            got,
            vec![
                MountEntry {
                    mountpoint: PathBuf::from("/mnt2"),
                    fstype: "ext3".into(),
                    source: "/dev/root".into(),
                    device: Some(Rdev::new(98, 0)),
                    id: Some(36),
                },
                MountEntry {
                    mountpoint: PathBuf::from("/mnt/cbench/mnt6/c6daws"),
                    fstype: "fuse".into(),
                    source: "c6daws".into(),
                    device: Some(Rdev::new(0, 48)),
                    id: Some(1207),
                },
                MountEntry {
                    mountpoint: PathBuf::from("/tmp/with space"),
                    fstype: "fuse".into(),
                    source: "my\tfs".into(),
                    device: Some(Rdev::new(0, 49)),
                    id: Some(1208),
                },
            ]
        );
        assert_eq!(got[0].fuse_connection(), None);
        assert_eq!(got[1].fuse_connection(), Some(48));
    }

    #[test]
    fn this_hosts_mount_table_has_a_root() {
        let mounts = LinuxMounts;
        assert!(mounts
            .list()
            .unwrap()
            .iter()
            .any(|m| m.mountpoint == Path::new("/")));
        assert!(mounts.is_mountpoint(Path::new("/")).unwrap());
        let dir = tempfile::tempdir().unwrap();
        assert!(!mounts.is_mountpoint(dir.path()).unwrap());
    }

    #[test]
    fn proc_locks_lookup_matches_the_inode() {
        let locks = "1: POSIX  ADVISORY  WRITE 1234 fd:01:5678 0 EOF\n\
                     2: FLOCK  ADVISORY  WRITE 161984 103:01:2098107 0 EOF\n\
                     3: FLOCK  ADVISORY  WRITE 999 103:01:42 0 EOF\n\
                     4: FLOCK  ADVISORY  WRITE 777 00:25:257 0 EOF\n\
                     5: FLOCK  ADVISORY  WRITE 888 00:25:257 0 EOF\n\
                     6: FLOCK  ADVISORY  WRITE 777 00:25:257 0 EOF\n";
        let find = |keys: &[&str]| {
            flock_pids_in(
                locks,
                &keys.iter().map(|k| k.to_string()).collect::<Vec<_>>(),
            )
        };
        assert_eq!(find(&["103:01:2098107"]), vec![161984]);
        assert_eq!(find(&["103:01:42"]), vec![999]);
        assert_eq!(find(&["fd:01:5678"]), Vec::<u32>::new());
        assert_eq!(find(&["103:01:1"]), Vec::<u32>::new());
        // btrfs: `stat` names the subvolume's anonymous device, the lock
        // line the superblock's; either key finds it.
        assert_eq!(find(&["00:38:42", "103:01:42"]), vec![999]);
        // Two subvolumes' `daemon.lock`s, both inode 257 under the one
        // superblock device: every holder is named, each once.
        assert_eq!(find(&["00:38:257", "00:25:257"]), vec![777, 888]);
    }

    #[test]
    fn a_mounts_device_is_found_by_its_id() {
        let mountinfo = "44 1 0:37 /root / rw,relatime shared:1 - btrfs /dev/nvme0n1p3 rw\n\
                         95 44 0:37 /var /var rw,relatime shared:173 - btrfs /dev/nvme0n1p3 rw\n\
                         96 44 259:2 / /boot rw,relatime shared:2 - ext4 /dev/nvme0n1p2 rw\n";
        assert_eq!(mount_device_in(mountinfo, "95"), Some((0, 37)));
        assert_eq!(mount_device_in(mountinfo, "96"), Some((259, 2)));
        assert_eq!(mount_device_in(mountinfo, "9"), None);
    }

    /// The real thing: a lock this process holds is attributed to this
    /// process through `/proc/locks`, and a released one to nobody.
    #[test]
    fn own_flock_is_found_in_proc_locks() {
        let locks = file_lock();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("daemon.lock");
        let guard = locks.lock(open_lock_file(&path).unwrap()).unwrap();
        assert!(locks.holder_pids(&path).contains(&std::process::id()));
        assert!(locks.opened_by(std::process::id(), &path));
        drop(guard);
        assert!(!locks.holder_pids(&path).contains(&std::process::id()));
        assert!(!locks.opened_by(std::process::id(), &path));
    }

    /// While other locks come and go (here four threads taking and dropping
    /// their own), a lock held throughout is seen every time its holder is
    /// asked. (`/proc/locks`, which the kernel hands out piecemeal, can
    /// overlook it: 1 of 2,000 reads did on a loaded host.)
    #[test]
    fn a_held_flock_is_found_while_other_locks_churn() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let locks = file_lock();
        let dir = tempfile::tempdir().unwrap();
        let held = dir.path().join("held.lock");
        let guard = locks.lock(open_lock_file(&held).unwrap()).unwrap();
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for n in 0..4 {
                let (locks, stop, path) = (&locks, &stop, dir.path().join(format!("{n}.lock")));
                scope.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        drop(locks.lock(open_lock_file(&path).unwrap()).unwrap());
                    }
                });
            }
            let mut missed = 0;
            for _ in 0..2000 {
                if !LinuxProcess.holds_flock(std::process::id(), &held) {
                    missed += 1;
                }
            }
            stop.store(true, Ordering::Relaxed);
            assert_eq!(missed, 0, "a held lock read as released");
        });
        drop(guard);
    }

    /// The holder is the process whose own open file has the lock: not one
    /// that has the file open beside it, and nobody once it is released.
    #[test]
    fn a_flock_is_its_holders_alone() {
        let me = std::process::id();
        let locks = file_lock();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("daemon.lock");
        let guard = locks.lock(open_lock_file(&path).unwrap()).unwrap();
        // The child inherits an open file of its own on `path`, without a lock.
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .stdin(std::process::Stdio::from(open_lock_file(&path).unwrap()))
            .spawn()
            .unwrap();
        let child_has_it_open = locks.opened_by(child.id(), &path);
        let held_by = (
            LinuxProcess.holds_flock(me, &path),
            LinuxProcess.holds_flock(child.id(), &path),
        );
        let _ = child.kill();
        let _ = child.wait();
        assert!(child_has_it_open);
        assert_eq!(held_by, (true, false));
        // (Another test's child may hold a copy of the descriptor between its
        // fork and its exec, so the release is prompt, not immediate.)
        drop(guard);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while LinuxProcess.holds_flock(me, &path) {
            assert!(std::time::Instant::now() < deadline, "still held");
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
    }

    /// The same with a list longer than one `read(2)` returns (a page), of
    /// the locks that are hardest to see: those whose lines start a later
    /// read just now, each skipped if a lock before it is dropped between
    /// that read and the one before.
    #[test]
    fn a_flock_where_one_read_ends_is_found_while_other_locks_churn() {
        use std::io::Read;
        use std::os::unix::fs::MetadataExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let locks = file_lock();
        let dir = tempfile::tempdir().unwrap();
        // Lines for more than two 4 KiB pages, so that reads end among
        // them whatever else the host has locked.
        let held: Vec<_> = (0..200)
            .map(|n| {
                let path = dir.path().join(format!("held{n}.lock"));
                let guard = locks.lock(open_lock_file(&path).unwrap()).unwrap();
                let ino = std::fs::metadata(&path).unwrap().ino();
                (format!(":{ino}"), path, guard)
            })
            .collect();
        // The held locks that a `read(2)` after the first starts with.
        let at_boundaries = || {
            let mut file = File::open("/proc/locks").unwrap();
            let mut chunk = vec![0; 1 << 16];
            let mut found = Vec::new();
            let mut n = file.read(&mut chunk).unwrap();
            while n > 0 {
                n = file.read(&mut chunk).unwrap();
                let text = String::from_utf8_lossy(&chunk[..n]);
                let first = text.lines().next().unwrap_or_default();
                if let Some(inode) = first.split_whitespace().nth(5) {
                    found.extend(held.iter().find(|(ino, ..)| inode.ends_with(ino.as_str())));
                }
            }
            found
        };
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for n in 0..4 {
                let (locks, stop, path) = (&locks, &stop, dir.path().join(format!("{n}.lock")));
                scope.spawn(move || {
                    while !stop.load(Ordering::Relaxed) {
                        drop(locks.lock(open_lock_file(&path).unwrap()).unwrap());
                    }
                });
            }
            let (mut asked, mut missed) = (0, 0);
            for _ in 0..300 {
                for (_, path, _) in at_boundaries() {
                    asked += 1;
                    if !locks.holder_pids(path).contains(&std::process::id()) {
                        missed += 1;
                    }
                }
            }
            stop.store(true, Ordering::Relaxed);
            // SAFETY: `sysconf` reads a constant of the system.
            let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            assert!(asked > 0 || page != 4096, "no held lock started a read");
            assert_eq!(missed, 0, "of {asked}: a held lock read as released");
        });
    }

    /// A directory under the build's target dir (`target/<profile>/
    /// test-tmp`), for tests that need the build tree's filesystem.
    fn build_tree_tmp() -> tempfile::TempDir {
        let exe = std::env::current_exe().unwrap();
        // `target/<profile>/deps/<test binary>`
        let dir = exe.parent().unwrap().parent().unwrap().join("test-tmp");
        std::fs::create_dir_all(&dir).unwrap();
        tempfile::tempdir_in(dir).unwrap()
    }

    /// The same in the build tree, which is where a filesystem whose
    /// `stat` device differs from its superblock's (btrfs subvolumes) is
    /// most likely on a dev host — `/tmp` is usually a tmpfs.
    #[test]
    fn own_flock_is_found_in_proc_locks_in_the_build_tree() {
        let locks = file_lock();
        let dir = build_tree_tmp();
        let path = dir.path().join("daemon.lock");
        let guard = locks.lock(open_lock_file(&path).unwrap()).unwrap();
        assert!(locks.holder_pids(&path).contains(&std::process::id()));
        drop(guard);
        assert!(!locks.holder_pids(&path).contains(&std::process::id()));
    }

    /// `opened_by` tells which file another process has open: a child
    /// that holds one of two files has that one open and not the other.
    #[test]
    fn another_process_is_seen_to_have_its_file_open() {
        let locks = file_lock();
        let dir = build_tree_tmp();
        let held = dir.path().join("held.lock");
        let other = dir.path().join("other.lock");
        std::fs::write(&other, "").unwrap();
        let file = open_lock_file(&held).unwrap();
        // The child inherits the open file (`sleep` holds it).
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .stdin(std::process::Stdio::from(file))
            .spawn()
            .unwrap();
        let pid = child.id();
        let seen = (locks.opened_by(pid, &held), locks.opened_by(pid, &other));
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(seen, (true, false));
        assert!(
            !locks.opened_by(pid, &held),
            "a reaped process has nothing open"
        );
    }

    #[test]
    fn status_text_becomes_facts() {
        let leader = "Name:\tconstellation-2\nState:\tZ (zombie)\nTgid:\t161984\n\
                      SigPnd:\t0000000000000000\nShdPnd:\t0000000000000100\n\
                      Groups:\t4 24 27 1000 \n";
        let task = "Name:\tconstellation-2\nState:\tD (disk sleep)\nVmSize:\t  593048 kB\n\
                    SigPnd:\t0000000000000000\nShdPnd:\t0000000000000000\n"
            .to_string();
        let facts = parse_process_facts(leader, &[task]);
        assert_eq!(
            facts,
            ProcessFacts {
                name: "constellation-2".into(),
                state: "Z (zombie)".into(),
                zombie: true,
                dead: false,
                released_mm: true,
                sigkill_pending: true,
                tasks: vec![TaskFacts {
                    state: "D (disk sleep)".into(),
                    sigkill_pending: false,
                    has_mm: true,
                }],
            }
        );
        assert_eq!(parse_groups(leader), vec![4, 24, 27, 1000]);
        assert_eq!(parse_groups("Name:\tx\n"), Vec::<u32>::new());
        let empty = parse_process_facts("", &[]);
        assert_eq!((empty.name.as_str(), empty.state.as_str()), ("?", "?"));
        assert!(!empty.released_mm, "nothing was read");
    }

    #[test]
    fn only_a_thread_that_has_ended_is_left_out() {
        let gone = |code| task_is_gone(&io::Error::from_raw_os_error(code));
        assert!(gone(libc::ENOENT) && gone(libc::ESRCH));
        assert!(!gone(libc::EMFILE) && !gone(libc::EACCES) && !gone(libc::EIO));
    }

    #[test]
    fn this_process_is_alive_running_and_threaded() {
        let p = LinuxProcess;
        let me = std::process::id();
        assert!(p.is_alive(me));
        assert!(!p.is_alive(u32::MAX));
        let facts = p.facts(me).unwrap();
        assert!(
            !facts.zombie && !facts.dead && !facts.released_mm,
            "{facts:?}"
        );
        assert!(p
            .facts(u32::MAX)
            .unwrap_err()
            .to_string()
            .starts_with("/proc/"));
        assert!(p.thread_count().unwrap() >= 1);
        assert!(p.memory_budget().unwrap() > 0);
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        assert_eq!(p.supplementary_groups(me).unwrap(), parse_groups(&status));
        // A thread names its process; the process's parent is ours.
        let mine = p.lineage(me).unwrap();
        assert_eq!(mine.tgid, me);
        assert_eq!(mine.ppid, std::os::unix::process::parent_id());
        assert!(mine.start > 0);
        assert_eq!(p.lineage(me).unwrap(), mine, "a start time is stable");
        let of_thread = std::thread::spawn(|| LinuxProcess.lineage(gettid() as u32).unwrap())
            .join()
            .unwrap();
        assert_eq!((of_thread.tgid, of_thread.ppid), (me, mine.ppid));
        assert!(of_thread.start >= mine.start);
        if pidfs().is_ok() {
            assert_eq!(of_thread.start, mine.start, "one identity per process");
        }
        assert_eq!(p.lineage_waits_for_exec().is_none(), pidfs().is_ok());
        let t = p.current_thread();
        let other = std::thread::spawn(|| LinuxProcess.current_thread())
            .join()
            .unwrap();
        assert_ne!(t, other);
        assert!(
            Path::new(&format!("/proc/self/task/{}", t.tid)).exists(),
            "{t:?}"
        );
    }

    /// Where pidfs exists a lineage's identity is the process's pidfd
    /// inode, so naming a process reads nothing an `execve(2)` holds
    /// (`pidfs_identity`); every process has its own, whichever way it
    /// is read.
    #[test]
    fn a_lineage_names_each_process_apart() {
        let p = LinuxProcess;
        let me = p.lineage(std::process::id()).unwrap();
        let mut child = std::process::Command::new("sleep")
            .arg("30")
            .spawn()
            .unwrap();
        let theirs = p.lineage(child.id()).unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(theirs.tgid, child.id());
        assert_eq!(theirs.ppid, std::process::id());
        assert!(theirs.start > 0);
        assert_ne!(theirs.start, me.start, "two processes, two identities");
        if pidfs().is_ok() {
            let fd = pidfd_open(std::process::id()).unwrap();
            // SAFETY: a zeroed stat is valid; the kernel fills it.
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: an open descriptor and our own buffer.
            assert_eq!(unsafe { libc::fstat(fd.as_raw_fd(), &mut st) }, 0);
            assert_eq!(me.start, st.st_ino);
        }
        assert!(p.lineage(u32::MAX).is_err());
    }

    /// A thread asked for its backtrace gets the signal and survives it.
    /// Frames a dump must hold to show the walk crossed the signal frame
    /// into the thread's code. Static musl builds (LLVM libunwind) stop at
    /// the signal trampoline: measured, two frames (handler, trampoline).
    #[cfg(not(target_env = "musl"))]
    const MIN_FRAMES: usize = 4;
    #[cfg(target_env = "musl")]
    const MIN_FRAMES: usize = 2;

    #[test]
    fn a_thread_can_be_asked_for_its_backtrace() {
        let p = LinuxProcess;
        p.enable_backtraces("platform-test").unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let worker = std::thread::spawn(move || {
            tx.send(LinuxProcess.current_thread()).unwrap();
            // Parked in a futex wait, as a stalled request would be.
            let _ = done_rx.recv();
        });
        let thread = rx.recv().unwrap();
        // Wait until the worker sleeps in its futex, not merely until it
        // has sent its tid, so the dump shows a parked thread.
        let task = format!("/proc/self/task/{}", thread.tid);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let stat = std::fs::read_to_string(format!("{task}/stat")).unwrap_or_default();
            // `pid (comm) S ...`: the state follows the last `)`.
            let sleeping = stat
                .rsplit(')')
                .next()
                .and_then(|rest| rest.split_whitespace().next())
                == Some("S");
            let wchan = std::fs::read_to_string(format!("{task}/wchan")).unwrap_or_default();
            // wchan may be hidden (`0`) without privilege: state `S` then suffices.
            if sleeping && (wchan.starts_with("futex") || wchan.trim() == "0" || wchan.is_empty()) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the worker never parked: stat={stat:?} wchan={wchan:?}"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let first = crate::unix::BT_DUMPS.lock().unwrap().len();
        p.request_backtrace(thread).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let depth = loop {
            let found = crate::unix::BT_DUMPS.lock().unwrap()[first..]
                .iter()
                .find(|(tid, _)| *tid == thread.tid)
                .map(|&(_, n)| n);
            if let Some(n) = found {
                break n;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "no dump of the parked thread"
            );
            std::thread::sleep(std::time::Duration::from_millis(5));
        };
        assert!(depth >= MIN_FRAMES, "the dump has only {depth} frames");
        done_tx.send(()).unwrap();
        // A regression that wedges the worker fails the test, not the run.
        let (joined_tx, joined_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = joined_tx.send(worker.join());
        });
        joined_rx
            .recv_timeout(std::time::Duration::from_secs(30))
            .expect("the worker hung after the backtrace signal")
            .unwrap();
        // A thread that no longer exists is an error, not a crash.
        assert!(p
            .request_backtrace(ThreadRef {
                tid: 0,
                handle: i32::MAX as u64
            })
            .is_err());
    }

    /// The handler is async-signal-safe: signalled over and over while the
    /// target thread hammers the allocator, the process survives (the old
    /// allocating handler corrupted the heap here), the handler itself
    /// allocates nothing, and dumps of the worker's own thread reach past
    /// the handler into its code.
    #[test]
    fn backtrace_signal_survives_a_busy_allocator() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        let p = LinuxProcess;
        p.enable_backtraces("platform-test").unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let s2 = stop.clone();
        let worker = std::thread::spawn(move || {
            tx.send(LinuxProcess.current_thread()).unwrap();
            let mut keep: Vec<Vec<u8>> = Vec::new();
            while !s2.load(Ordering::Relaxed) {
                for i in 0..64usize {
                    keep.push(vec![i as u8; 16 + i * 8]);
                }
                keep.clear();
            }
        });
        let thread = rx.recv().unwrap();
        let first = crate::unix::BT_DUMPS.lock().unwrap().len();
        let end = std::time::Instant::now() + std::time::Duration::from_secs(3);
        let mut sent = 0u32;
        while std::time::Instant::now() < end {
            p.request_backtrace(ThreadRef {
                tid: thread.tid,
                handle: thread.handle,
            })
            .unwrap();
            sent += 1;
            // Fail fast: an allocating handler can deadlock the worker in
            // `malloc`, which would hang the join below.
            if crate::unix::BT_HANDLER_ALLOCS.load(Ordering::Relaxed) > 0 {
                // No panic machinery: it allocates, and the worker may hold
                // the allocator lock inside the stuck handler.
                let msg = b"FAIL: the backtrace handler allocated\n";
                // SAFETY: write(2) of a static buffer, then abort.
                unsafe { libc::write(2, msg.as_ptr().cast(), msg.len()) };
                std::process::abort();
            }
            std::thread::sleep(std::time::Duration::from_micros(200));
        }
        stop.store(true, Ordering::Relaxed);
        worker.join().unwrap();
        assert_eq!(
            crate::unix::BT_HANDLER_ALLOCS.load(Ordering::Relaxed),
            0,
            "the handler allocated"
        );
        // The writer thread logs asynchronously: wait for a dump of the worker.
        let deepest = || {
            crate::unix::BT_DUMPS.lock().unwrap()[first..]
                .iter()
                .filter(|(tid, _)| *tid == thread.tid)
                .map(|&(_, n)| n)
                .max()
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while deepest().is_none() && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(sent > 100, "only {sent} signals sent");
        let n = deepest().expect("no dump of the worker's own thread");
        assert!(
            n >= MIN_FRAMES,
            "the dump has only {n} frames: the walk stopped early"
        );
    }

    #[test]
    fn allowed_cpus_are_a_nonempty_ascending_list() {
        let cpus = LinuxProcess.allowed_cpus().unwrap();
        assert!(!cpus.is_empty());
        assert!(cpus.windows(2).all(|w| w[0] < w[1]));
    }

    /// A child tied to its parent gets `SIGTERM` when the thread that
    /// forked it exits (not when the process does, which is why the
    /// harness forks from one long-lived thread).
    #[test]
    fn a_tied_child_is_terminated_with_its_forking_thread() {
        use std::os::unix::process::ExitStatusExt;
        let mut child = std::thread::spawn(|| {
            let mut cmd = std::process::Command::new("sleep");
            cmd.arg("30");
            LinuxProcess.die_with_parent(&mut cmd).unwrap();
            cmd.spawn().unwrap()
        })
        .join()
        .unwrap();
        // Bounded, so a regression fails in seconds instead of waiting
        // out the child.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the child outlived the thread that forked it");
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        assert_eq!(status.signal(), Some(libc::SIGTERM));
    }

    #[test]
    fn host_services_are_the_linux_ones() {
        let host = host_services();
        assert!(host.dirs.config_dir().is_ok() || std::env::var_os("HOME").is_none());
        assert!(!host.process.hostname().unwrap().is_empty());
    }

    /// What [`fusermount_fd`] asks for arrives, a name with the options' own
    /// separator in it too; a refusal says why.
    #[test]
    fn fusermount_mounts_with_the_options_asked_for() {
        let missing = fusermount_fd(Path::new("/nonexistent/m"), &MountOpts::new("x"));
        let missing = missing.expect_err("mounted at a place that does not exist");
        if missing.kind() == io::ErrorKind::NotFound || !Path::new("/dev/fuse").exists() {
            eprintln!("skipping: needs /dev/fuse and fusermount3 ({missing})");
            return;
        }
        assert!(missing.to_string().contains("nonexistent"), "{missing}");

        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().canonicalize().unwrap();
        let mut opts = MountOpts::new(r"a,b\c");
        opts.read_only = true;
        let fd = fusermount_fd(&place, &opts).expect("mount");
        let table = LinuxMounts.list().unwrap();
        let text = std::fs::read_to_string("/proc/self/mountinfo").unwrap();
        LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap();
        // SAFETY: F_GETFD on an fd we own.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
        assert!(flags & libc::FD_CLOEXEC != 0);
        drop(fd);
        let made = table.iter().find(|m| m.mountpoint == place).unwrap();
        assert_eq!(made.source, r"a,b\c");
        let line = format!(" {} ro,", place.display());
        assert!(text.contains(&line), "{text}");
        assert!(text.contains("default_permissions"), "{text}");
    }

    /// The privileged direct mount, end to end: needs root and
    /// `/dev/fuse` (skipped otherwise). Nothing serves the connection, so
    /// the test never touches the mountpoint itself — only the mount
    /// table — and detaches it before closing the descriptor.
    #[test]
    fn fuse_mount_fd_mounts_without_fusermount() {
        if crate::unix::effective_ids().0 != 0 || !Path::new("/dev/fuse").exists() {
            eprintln!("skipping: needs root and /dev/fuse");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().canonicalize().unwrap();
        let mut opts = MountOpts::new("constellation-platform-test");
        opts.allow_other = true;
        let fd = match fuse_mount_fd(&target, &opts) {
            Ok(fd) => fd,
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
                eprintln!("skipping: mount(2) refused in this container ({e})");
                return;
            }
            Err(e) => panic!("fuse_mount_fd: {e}"),
        };
        let mounts = LinuxMounts.list().unwrap();
        let entry = mounts
            .iter()
            .find(|m| m.mountpoint == target)
            .unwrap_or_else(|| panic!("{} not in mountinfo: {mounts:?}", target.display()));
        assert_eq!(entry.fstype, "fuse");
        assert_eq!(entry.source, "constellation-platform-test");
        let connection = entry
            .fuse_connection()
            .expect("an anonymous-device FUSE mount");
        // The FUSE_INIT the kernel sent on mount is waiting for us, if
        // fusectl is mounted here to say so.
        if let Ok(waiting) = LinuxMounts.fuse_waiting(connection) {
            assert!(waiting <= 1, "waiting {waiting}");
        }
        let fd_raw = fd.as_raw_fd();
        // SAFETY: F_GETFD on an fd we own.
        let flags = unsafe { libc::fcntl(fd_raw, libc::F_GETFD) };
        assert!(flags & libc::FD_CLOEXEC != 0);
        fuse_unmount(&target, true).unwrap();
        drop(fd);
        assert!(!LinuxMounts
            .list()
            .unwrap()
            .iter()
            .any(|m| m.mountpoint == target));
    }

    /// The kernel gives a connection's number out again at once: the key says which one
    /// is meant. And what was held is what is unmounted, not what is mounted there now.
    #[test]
    #[ignore = "needs FUSE"]
    fn a_connection_and_a_mount_are_not_mistaken_for_later_ones() {
        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().canonicalize().unwrap();
        let number = || {
            let held = LinuxMounts.hold(&place).unwrap();
            held.and_then(|held| held.entry.fuse_connection())
        };
        assert_eq!(number(), None, "a directory of another mount");
        let mount = || fuse_mount(&place, &MountOpts::new("held")).unwrap();
        let first = mount();
        let n = number().unwrap();
        let old = LinuxMounts.fuse_key(n).unwrap();
        drop(first);
        LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap();
        // (Others mount here, too: until it gets the same number.)
        let second = (0..1000).find_map(|_| {
            let second = mount();
            if number() == Some(n) {
                return Some(second);
            }
            drop(second);
            LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap();
            None
        });
        let second = second.expect("the number came again");
        let new = LinuxMounts.fuse_key(n).unwrap();
        assert_ne!(old, new);
        assert!(LinuxMounts.abort_fuse_key(&old).is_err());
        assert!(LinuxMounts.fuse_waiting(n).is_ok(), "it goes on");
        LinuxMounts.abort_fuse_key(&new).unwrap();
        let held = LinuxMounts.hold(&place).unwrap().unwrap();
        let error = held.ask().unwrap_err();
        // (Nobody had answered its first request.)
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);

        // It goes, and another one comes.
        LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap();
        let third = mount();
        let on_top = number();
        assert!(on_top.is_some());
        assert!(held.detach().is_err());
        assert_eq!(number(), on_top);
        drop((second, third));
        LinuxMounts.unmount(&place, UnmountMode::Lazy).unwrap();
        assert_eq!(number(), None);
    }

    /// The kernel takes a descriptor of a covered mount for the one on top of it.
    #[test]
    #[ignore = "needs root and FUSE"]
    fn a_mount_on_top_of_the_held_one_stays() {
        let dir = tempfile::tempdir().unwrap();
        let place = dir.path().canonicalize().unwrap();
        drop(fuse_mount(&place, &MountOpts::new("held")).unwrap());
        let held = LinuxMounts.hold(&place).unwrap().unwrap();
        let (tmpfs, at) = (c"tmpfs", cstring(&place).unwrap());
        // SAFETY: valid strings, and no data.
        let rc = unsafe {
            let (source, kind) = (tmpfs.as_ptr(), tmpfs.as_ptr());
            libc::mount(source, at.as_ptr(), kind, 0, std::ptr::null())
        };
        assert_eq!(rc, 0, "{}", io::Error::last_os_error());
        let done = held.detach();
        let top = LinuxMounts.hold(&place).unwrap().map(|m| m.entry.fstype);
        while LinuxMounts.hold(&place).unwrap().is_some() {
            umount2(&place, libc::MNT_DETACH).unwrap();
        }
        assert_eq!(top.as_deref(), Some("tmpfs"));
        assert!(done.is_err());
    }

    /// `suspend`/`resume`/`kill` against a real child: `/proc` shows the
    /// stop and the continue, and the kill is a `SIGKILL` the child's exit
    /// status reports.
    #[test]
    fn a_process_can_be_frozen_thawed_and_killed() {
        use std::os::unix::process::ExitStatusExt;
        use std::time::{Duration, Instant};
        let process = LinuxProcess;
        let mut child = std::process::Command::new("sleep")
            .arg("60")
            .spawn()
            .unwrap();
        let pid = child.id();
        let state = || {
            let status = std::fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
            status_field(&status, "State").unwrap().chars().next()
        };
        let wait_for = |want: char| {
            let deadline = Instant::now() + Duration::from_secs(5);
            while state() != Some(want) {
                assert!(Instant::now() < deadline, "never reached state {want}");
                std::thread::sleep(Duration::from_millis(10));
            }
        };
        process.suspend(pid).unwrap();
        wait_for('T');
        process.resume(pid).unwrap();
        wait_for('S');
        process.kill(pid).unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
        // Nothing to signal any more, and pids that name no single process
        // are refused before the syscall.
        assert!(process.kill(pid).is_err());
        assert_eq!(
            process.suspend(0).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            process.resume(u32::MAX).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
}
