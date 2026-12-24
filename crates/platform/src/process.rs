//! Facts about processes and threads on this host: the hostname, whether
//! a pid is alive and what state it is in (the `daemon.lock` takeover's
//! evidence), a process's supplementary groups (the permission check of a
//! create that found its name existing), this process's thread count and
//! memory budget (startup diagnostics, thread sizing), the CPUs it may run
//! on, tying a child's life to its parent's, and asking a thread for its
//! backtrace (the stalled-request watchdog,
//! `CONSTELLATION_FUSE_STALL_BACKTRACE`, plan 31 §6.8).
//!
//! What a *decision* made from these facts should be (take a state dir
//! over, report a stall) is the caller's policy, not the host's: this
//! module only reports.

use std::io;
use std::path::Path;
use std::process::Command;

/// One thread, as [`Process::current_thread`] saw it: an id for people
/// (logs, `status`) and whatever this host needs to signal that thread.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ThreadRef {
    /// The OS thread id: the kernel tid on Linux, `pthread_threadid_np`
    /// on macOS.
    pub tid: u64,
    /// The signal target: the tid again on Linux (`tgkill`), the
    /// `pthread_t` on macOS (`pthread_kill`).
    pub(crate) handle: u64,
}

impl ThreadRef {
    /// A thread reference for hosts that cannot name threads (the stubs),
    /// and for tests.
    pub const fn unknown() -> ThreadRef {
        ThreadRef { tid: 0, handle: 0 }
    }
}

/// What the kernel says about one process, as far as the `daemon.lock`
/// takeover needs it (plan 30's EC2 campaign 6, finding B-1): the
/// thread-group leader's state and name, whether SIGKILL is pending on it,
/// and the same for every other thread of the group.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProcessFacts {
    pub name: String,
    /// The state as the host prints it (Linux: `Z (zombie)`, `S
    /// (sleeping)`, ...), kept verbatim for messages.
    pub state: String,
    /// The thread-group leader has exited but the group has not been
    /// reaped (Linux state `Z`).
    pub zombie: bool,
    /// The process is dead and about to vanish (Linux state `X`).
    pub dead: bool,
    /// SIGKILL is pending on the leader or on the thread group.
    pub sigkill_pending: bool,
    /// The leader has no address space any more (see [`TaskFacts::has_mm`]).
    pub released_mm: bool,
    /// Every thread but the leader.
    pub tasks: Vec<TaskFacts>,
}

/// One non-leader thread of a [`ProcessFacts`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TaskFacts {
    pub state: String,
    pub sigkill_pending: bool,
    /// The thread still has an address space (Linux: `VmSize` present in
    /// its status); a thread past `exit_mm` has none and can never return
    /// to user space.
    pub has_mm: bool,
}

/// A task's place in the process tree ([`Process::lineage`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lineage {
    /// Its thread group: the process a thread belongs to (a process's
    /// own id for its main thread).
    pub tgid: u32,
    /// The parent of its process.
    pub ppid: u32,
    /// What tells it from a task that later gets its id (0: unknown):
    /// with the id it names the task across pid reuse. Opaque, only ever
    /// compared for equality, and never compared across daemons. On a
    /// 64-bit Linux host with pidfs (>= 6.9) its process's pidfd inode
    /// number, one per process for the boot and never reused, read without
    /// waiting for an `execve(2)` the process is in; else when the task
    /// started (clock ticks since boot). Which one is decided once per
    /// process: a pid the pidfs scheme cannot name has no lineage (`Err`),
    /// never a start time.
    pub start: u64,
}

pub trait Process: Send + Sync {
    /// This host's name, as `uname -n` prints it.
    fn hostname(&self) -> io::Result<String>;

    /// Whether `pid` still has an entry in the process table (a zombie
    /// does).
    fn is_alive(&self, pid: u32) -> bool;

    /// The kernel's view of `pid` (see [`ProcessFacts`]). The error names
    /// what could not be read.
    fn facts(&self, pid: u32) -> io::Result<ProcessFacts>;

    /// Whether `pid` has `path`'s file open and holds an `flock` on it. The
    /// host's word on this one process: unlike
    /// [`FileLock::holder_pids`](replicix_platform_lite::FileLock::holder_pids)
    /// it never overlooks a held lock. `false` too when it can't be seen
    /// (no `/proc`, another user's process).
    fn holds_flock(&self, _pid: u32, _path: &Path) -> bool {
        false
    }

    /// The supplementary group ids of process `pid`.
    fn supplementary_groups(&self, pid: u32) -> io::Result<Vec<u32>>;

    /// Task `pid`'s place in the process tree (a thread id names its
    /// process; the parent is the process's parent): to tell whether a
    /// request comes from a given process or one it started.
    fn lineage(&self, pid: u32) -> io::Result<Lineage>;

    /// `Some(why)` when [`Self::lineage`] can wait for an `execve(2)` the
    /// task is in, which a request sent from inside it then waits for (a
    /// Linux host without pidfs: the start time is read from
    /// `/proc/<pid>/stat`). `None`: it never waits, or there is no lineage.
    fn lineage_waits_for_exec(&self) -> Option<String> {
        None
    }

    /// This process's effective `(uid, gid)`: the owner a file this
    /// process creates on its own behalf gets.
    fn effective_ids(&self) -> (u32, u32);

    /// How many threads this process has.
    fn thread_count(&self) -> Option<u64>;

    /// The memory this process may use: host RAM, capped by a
    /// container/cgroup limit when there is one.
    fn memory_budget(&self) -> Option<u64>;

    /// The CPUs this process may run on, ascending: its scheduling
    /// affinity mask (Linux `sched_getaffinity`), which a `taskset` or a
    /// cgroup `cpuset` narrows. Hosts that have no such mask (macOS does
    /// not let a process choose its CPUs) answer
    /// [`io::ErrorKind::Unsupported`].
    fn allowed_cpus(&self) -> io::Result<Vec<usize>> {
        Err(crate::unsupported("CPU affinity"))
    }

    /// The calling thread.
    fn current_thread(&self) -> ThreadRef;

    /// Arrange for [`Process::request_backtrace`] to work: a signal
    /// handler that has the receiving thread's backtrace written to stderr
    /// between `=== <label>: backtrace of stalled thread tid=<tid> ===`
    /// and `=== end ===`. Process-wide and idempotent; the first label
    /// wins.
    fn enable_backtraces(&self, label: &'static str) -> io::Result<()>;

    /// Ask `thread` (of this process) to write its backtrace to stderr
    /// (after [`Process::enable_backtraces`]). A diagnostic: the handler
    /// allocates nothing and takes no lock of its own (raw frames into a
    /// preallocated ring, a writer thread formats them), so the thread may
    /// be anywhere, even inside `malloc`. Limits: the unwinder takes the
    /// loader lock where libgcc is built against glibc older than 2.35, and
    /// a static musl build may not unwind past the signal frame.
    fn request_backtrace(&self, thread: ThreadRef) -> io::Result<()>;

    /// Arrange for the child `cmd` spawns to be sent `SIGTERM` when its
    /// parent dies (Linux `PR_SET_PDEATHSIG`), so a test harness killed
    /// by a `timeout` does not leave its daemons running. The kernel
    /// delivers it when the *thread* that forked the child exits, not the
    /// process, so the caller spawns from a thread that lives as long as
    /// the process. Hosts with no death signal answer
    /// [`io::ErrorKind::Unsupported`]: the child simply is not tied, which
    /// is a leak to clean up afterwards, not a failure to spawn.
    fn die_with_parent(&self, _cmd: &mut Command) -> io::Result<()> {
        Err(crate::unsupported("a parent-death signal"))
    }

    /// Freeze process `pid` (Unix `SIGSTOP`): it stays alive, with its
    /// mounts and memory, but runs nothing until [`Process::resume`]. The
    /// fault-injection harness's "unreachable holder". Hosts that cannot
    /// signal another process answer [`io::ErrorKind::Unsupported`].
    fn suspend(&self, _pid: u32) -> io::Result<()> {
        Err(crate::unsupported("suspending a process"))
    }

    /// Thaw a process [`Process::suspend`] froze (Unix `SIGCONT`).
    fn resume(&self, _pid: u32) -> io::Result<()> {
        Err(crate::unsupported("resuming a process"))
    }

    /// Kill process `pid` without giving it a chance to clean up (Unix
    /// `SIGKILL`): a crash, for the harness's kill-and-recover scenarios.
    fn kill(&self, _pid: u32) -> io::Result<()> {
        Err(crate::unsupported("killing a process"))
    }
}
