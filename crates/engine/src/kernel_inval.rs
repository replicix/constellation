//! Kernel cache invalidation for another node's writes (plan 30 §M7).
//!
//! The FUSE mounts answer lookups and attributes with a 1 s TTL
//! (`crate::view::TTL`), so the kernel keeps serving what it cached — a
//! negative dentry, a file's old size, its old pages — for up to a second
//! after the replica underneath has applied another node's change. The
//! `visibility-after-burst` scenario measured exactly that: a marker file
//! whose create and data happened to ship in different segments was
//! listed, read back as empty, and then stayed empty for a whole TTL even
//! though its data arrived ~100 ms later — so cross-node visibility had a
//! ~1.1 s tail that no amount of faster log delivery could remove.
//!
//! Every foreign segment the replica applies is therefore turned into
//! `FUSE_NOTIFY_INVAL_*` notifications for what its records touched: the
//! dentries it created or removed, the parents whose listing and times
//! changed, and the inodes whose attributes or content changed.
//!
//! Only a replica's *foreign* applies are reported (a local write went
//! through this kernel already) — and, just as foreign to this kernel,
//! another node's op executed here as the holder, a delegate or from the
//! inbox, a delegate's transaction appended here as the root, and a
//! transaction streamed here ahead of the log (`Replica::
//! note_foreign_executed`; EC2 campaign 4 B-1: a holder served another
//! node's `rename` over git's `refs/heads/master` from its caches for up
//! to the TTL). Views mounted on a subtree translate their root; snapshot
//! views are frozen and never registered.
//! `CONSTELLATION_KERNEL_INVALIDATE=0` turns it off (the TTL bound then
//! applies as before).
//!
//! # A notification can wedge in the kernel
//!
//! A notification is a `write(2)` on `/dev/fuse` that the kernel serves
//! synchronously: `FUSE_NOTIFY_INVAL_ENTRY` takes the parent directory's
//! `i_rwsem` (`fuse_reverse_inval_entry`: `inode_lock_nested`, a plain
//! `down_write` — not interruptible, not killable) under `fc->killsb`;
//! `FUSE_NOTIFY_INVAL_INODE` with a byte range locks the file's pages
//! (`invalidate_inode_pages2_range`). The VFS holds that very `i_rwsem`
//! while a `lookup`, `create`, `mkdir`, `unlink`, `rename`, `readdir` or a
//! directory `setattr` is *in flight* — from before the request is queued
//! to this daemon until this daemon answers it — and a `read`/`write`
//! keeps its pages locked the same way. So a notification for a directory
//! with a request in flight blocks until that request is answered:
//!
//! - **Never answered from a thread that waits on the notification.** The
//!   answer comes from a FUSE worker, possibly by way of the sync task, so
//!   neither may ever wait for this thread. Notifications are sent from
//!   one dedicated thread, fed through a queue nothing blocks on. The
//!   send happens with no lock of this module held, so a FUSE worker's
//!   `InFlightGuard` never queues behind a notification in the kernel.
//! - **A lock grant's go out from threads of their own** ([`lock_lane`],
//!   ADR-116): the grant waits until its file's pages are gone, and nothing
//!   else waits behind it.
//! - **Not issued while a request on the same inode is known to be in
//!   flight** (`InFlight`, maintained by the views' ops): the
//!   notification is held back and sent as soon as the last such request
//!   is answered, so the thread spends almost no time blocked in the
//!   kernel. What it cannot see is a request the kernel has queued that no
//!   FUSE worker has read yet (all workers busy) — that residual window is
//!   the request's queueing delay, not its service time.
//! - **Dropped once older than the TTL.** A held-back notification only
//!   matters for what the kernel cached *before* the apply that queued it,
//!   and every entry and attribute cached before then has expired one TTL
//!   later. So a notification held back past `DEFER_MAX` is dropped, not
//!   sent — the TTL bound has done its job for those, and sending it would
//!   only park this thread behind a request for that request's whole
//!   service time. **Pages have no TTL** (plan 42 F3): a dropped *data*
//!   notification leaves the file's pages as they were until the next
//!   open that drops them. Before plan 42 every open dropped them, which
//!   hid this; since an open may keep a file's pages
//!   (`FOPEN_KEEP_CACHE`), the frontend is told of every drop
//!   ([`FrontendEvents::undelivered`]) and stops treating that file's
//!   pages as current, so its next open drops them.
//!
//! Why this matters beyond latency (EC2 campaign 6, finding B-1): a
//! daemon `kill -9`ed while this thread was blocked inside such a write
//! became a zombie forever. The kernel ends a dead daemon's requests only
//! when its last `/dev/fuse` descriptor closes, the descriptors close only
//! when the last thread exits, and the blocked thread cannot exit until
//! the in-flight request it waits on ends — a cycle only an explicit
//! `/sys/fs/fuse/connections/<n>/abort` breaks (`daemon_lock::
//! abort_stale_mounts` does that at takeover). Keeping this thread out of
//! the kernel keeps the window for that cycle to the queueing delay.
//!
//! The residual window is not small under load. The kernel takes a
//! directory's `i_rwsem` *before* it queues the request (so a request
//! still queued in the kernel holds it unseen), and one syscall holds it
//! across all of its requests (`unlink` is a `LOOKUP` and an `UNLINK`,
//! `getdents` several `READDIR`s), with nothing in flight between them.
//! Under a storm in one directory the thread was parked on its lock much
//! of the time, and the `fuse-inval-storm` scenario's `kill -9` kept
//! landing there (seen on Linux 7.3-rc4: the killed holder's
//! `kernel-inval` in `D` at `fuse_reverse_inval_entry+0x5b` — the
//! `inode_lock_nested` — behind a worker's `getdents` whose `READDIR` the
//! dead daemon had read; leader `Z`, `waiting=2`). Two things keep it
//! rare and short:
//!
//! - **The frontend writes an entry invalidation only for a name its
//!   kernel can hold a valid dentry for** (`constellation-frontend-fuse`'s
//!   `KernelEntries`): every reply that hands the kernel a name is
//!   recorded with its TTL, and a name another node changed that this
//!   kernel was never handed — or not within the TTL — has nothing to
//!   drop. That is every foreign name in a storm, so the thread rarely
//!   waits for a directory lock at all.
//! - **The zombie reaper** (`constellation zombie-reaper`, a separate
//!   process) aborts the connection of a daemon the kernel reports dead
//!   but wedged, within a few seconds of the kill. Nothing inside the dead
//!   process can: every thread but the wedged one is gone, and the
//!   descriptors close only after that one exits. (It once never did on
//!   btrfs: it looked the lock up by `stat`'s device, which on btrfs is
//!   the subvolume's and not the superblock's `/proc/locks` names, read
//!   the live daemon's lock as released and left at once.)
//!
//! What the kernel does is by design, not a bug to wait out: the lock is
//! uninterruptible, and a connection ends only when its last device
//! descriptor is released (`fuse_dev_release` ends the requests read
//! through *that* descriptor, and aborts the connection when it was the
//! last) — so a server can never end its own connection while one of its
//! threads waits in a notification, however it dies.
//!
//! A watchdog logs a notification blocked in the kernel longer than
//! `CONSTELLATION_KERNEL_INVAL_STALL_S` (default 5 s).
//!
//! # Engine-side, frontend-agnostic (plan 31 C4)
//!
//! This lived in the FUSE adapter (`cli/src/kernel_inval.rs`) until plan
//! 31 C4. Nothing in it is FUSE-specific except the sink, so the
//! machinery — the queue, the dedicated `kernel-inval` thread and its
//! `kernel-inval-watchdog`, the TTL drop, the in-flight hold-back registry
//! the views' ops maintain, and the bounded waits of the lock path — is the engine's: it maps the
//! replica's log records (`constellation_meta::LogRecord`) and the views'
//! root renumbering, both engine concepts, and every frontend inherits the
//! three rules above instead of re-deriving them. A view's frontend only
//! supplies the sink: its `constellation_vfs::FrontendEvents`, which this
//! thread calls with one notification at a time, so the watchdog names
//! the exact notification stuck in a kernel. (FUSE's is a 1:1 rename of
//! the `NotifySink` impl on `fuser::Notifier`: `constellation-frontend-
//! fuse`'s `FuseNotifySink`.) One such thread per node serves every
//! mounted view, as it always did, beside those of the lock grants.

use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::Ino;
use constellation_meta::locks::GrantId;
use constellation_meta::LogRecord;
use constellation_vfs::{FrontendEvents, Invalidation, LaunderPurpose, Laundered, NameBuf};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// How long a notification is held back for a request in flight on its
/// inode before it is dropped as redundant: one lookup/attribute TTL
/// (every entry and attribute the kernel cached before the apply has
/// expired by then) plus a margin for the apply-to-queue delay. Not
/// redundant for pages, which never expire (plan 42 F3): a dropped data
/// notification is reported to the frontend
/// ([`FrontendEvents::undelivered`]), whose next open then drops them.
pub const DEFER_MAX: Duration = Duration::from_millis(crate::view::TTL.as_millis() as u64 + 500);

/// Most threads that drop files' pages for lock grants ([`lock_lane`]).
const LOCK_THREADS: usize = 16;

/// How often a lock grant that waits for its file's pages to be dropped looks
/// at its request's cancellation and bound.
const LOCK_WAIT_SLICE: Duration = Duration::from_millis(50);

/// The watchdog's period.
const WATCHDOG_TICK: Duration = Duration::from_secs(1);

/// The watchdog repeats its warning about one stalled notification this
/// often.
const WATCHDOG_REPEAT: Duration = Duration::from_secs(30);

/// A drop is logged at most this often; the ones in between are counted
/// (`Stats::dropped`) and the next line says how many it stands for.
const DROP_WARN_EVERY: Duration = Duration::from_secs(5);

/// Rate limiter for the drop warning: `Some(n)` when a line is due now, `n`
/// being the drops since the last line that it does not report separately.
fn drop_warning(last: &mut Option<Instant>, suppressed: &mut u64, now: Instant) -> Option<u64> {
    if last.is_some_and(|at| now.duration_since(at) < DROP_WARN_EVERY) {
        *suppressed += 1;
        return None;
    }
    *last = Some(now);
    Some(std::mem::take(suppressed))
}

/// One thing to invalidate, in replica inode numbers.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Inval {
    /// A name in a directory (created, removed, renamed).
    Entry { parent: Ino, name: String },
    /// An inode's attributes, and with `data` its cached pages too.
    Inode { ino: Ino, data: bool },
}

impl Inval {
    /// The inode whose in-flight requests can block this notification in
    /// the kernel — `None` when nothing can (an attribute-only
    /// invalidation takes no sleeping lock).
    fn gate(&self) -> Option<Ino> {
        match self {
            Inval::Entry { parent, .. } => Some(*parent),
            Inval::Inode { ino, data: true } => Some(*ino),
            Inval::Inode { data: false, .. } => None,
        }
    }
}

impl std::fmt::Display for Inval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Inval::Entry { parent, name } => write!(f, "entry {name:?} in directory {parent}"),
            Inval::Inode { ino, data: true } => write!(f, "attributes and pages of inode {ino}"),
            Inval::Inode { ino, data: false } => write!(f, "attributes of inode {ino}"),
        }
    }
}

impl Inval {
    /// This notification as the frontend of a view rooted at `view_root`
    /// numbers it (`None`: that view cannot see it).
    fn for_view(&self, view_root: Ino) -> Option<Invalidation> {
        Some(match self {
            Inval::Entry { parent, name } => Invalidation::Entry {
                parent: in_view(*parent, view_root)?,
                name: NameBuf::new(constellation_vfs::name::wire_bytes(name).into_owned()),
            },
            Inval::Inode { ino, data: false } => Invalidation::Attr {
                ino: in_view(*ino, view_root)?,
            },
            Inval::Inode { ino, data: true } => Invalidation::Data {
                ino: in_view(*ino, view_root)?,
                range: None,
            },
        })
    }
}

enum Msg {
    Batch(Vec<Inval>),
    /// Plan 42 §5.1.5 (Q3): a batch for every view but the one numbered
    /// here — a commit through that view changed what the others' kernels
    /// may hold, while its own kernel holds what it wrote.
    BatchExcept(u64, Vec<Inval>),
    /// The replica was replaced as a whole, and nobody lists what changed:
    /// every page a frontend keeps is suspect. With it, the notifications of
    /// the files open now, whose descriptors no next open comes to.
    Replaced(Vec<Inval>),
    /// ADR-92: write back and drop every page of one inode, answering what
    /// the views' frontends reached. Never merged with another message.
    Launder(Ino, LaunderPurpose, mpsc::Sender<Laundered>),
}

impl Msg {
    /// The batch this message queues, if it is one.
    fn batch(&self) -> Option<&[Inval]> {
        match self {
            Msg::Batch(b) | Msg::BatchExcept(_, b) | Msg::Replaced(b) => Some(b),
            Msg::Launder(..) => None,
        }
    }
}

struct State {
    queue: Vec<Msg>,
    /// Requests in flight per replica inode (`InFlight`).
    inflight: HashMap<Ino, u32>,
    /// The invalidation thread holds something back for an inode with
    /// requests in flight: an `InFlightGuard` that brings a count to zero
    /// wakes it.
    gated: bool,
    /// Everything queued so far has been sent or dropped: the thread has
    /// seen an empty queue and nothing pending ([`KernelInvalidator::
    /// wait_idle`]). Cleared by every [`Shared::push`].
    idle: bool,
    /// Plan 42 §5.1.1: data notifications not yet delivered, per replica
    /// inode — queued, merged into a pending one, held back, or being
    /// written. Raised by [`Shared::push`], lowered by the thread when one
    /// coalesces into a notification already pending, once it has been
    /// written to the last view's sink, and when it is dropped; never
    /// lowered by a thread that panicked in a sink, so a stuck pipeline
    /// leaves every later change pending ([`InFlight::data_pending`]).
    data_pending: HashMap<Ino, u32>,
    /// [`Msg::Replaced`]s that the frontends have not heard of yet, those
    /// about to be queued included: until then every inode counts as pending.
    replaced: u32,
    /// ADR-92: page writebacks (`FUSE_WRITE_CACHE` writes) in flight per
    /// inode: what a launder's walk is waiting on and being answered by.
    wb_inflight: HashMap<Ino, u32>,
    /// The registered views.
    views: Vec<ViewSink>,
    /// ADR-116: lock grants waiting for their file's pages to be dropped, the
    /// number of the last request, and the threads that serve the grants
    /// ([`lock_lane`]): how many run, and how many of those have nothing to do.
    lock_waits: Vec<LockWait>,
    lock_round: u64,
    lock_threads: usize,
    lock_idle: usize,
}

/// ADR-116: a lock grant that waits for its file's pages to be dropped. Its
/// notification goes out once the requests that were in flight on the file when
/// it began have been answered: not behind the later ones, or overlapping reads
/// of the file would hold it back for ever.
struct LockWait {
    round: u64,
    ino: Ino,
    grant: GrantId,
    /// The tables' sequence number that the last of its requests read before it
    /// went out ([`InodeInvalidator::drop_pages_for_lock`]).
    since: u64,
    /// Of the requests in flight when it began, those not answered yet.
    older: u32,
    /// When a thread began to write it.
    writing: Option<Instant>,
    /// The lock requests under the grant, by their number: one notification
    /// answers them all, as each saw the replica at the grant's position before.
    requests: Vec<(u64, mpsc::Sender<Laundered>)>,
}

impl State {
    /// The next lock grant to serve: one at a time for each file.
    fn next_lock_wait(&mut self) -> Option<&mut LockWait> {
        let writing: Vec<Ino> = self
            .lock_waits
            .iter()
            .filter(|w| w.writing.is_some())
            .map(|w| w.ino)
            .collect();
        self.lock_waits
            .iter_mut()
            .find(|w| w.older == 0 && !writing.contains(&w.ino))
    }

    fn end_lock_wait(&mut self, round: u64) -> Option<LockWait> {
        let i = self.lock_waits.iter().position(|w| w.round == round)?;
        Some(self.lock_waits.swap_remove(i))
    }

    fn data_pending_add(&mut self, ino: Ino, by: i64) {
        let c = self.data_pending.entry(ino).or_insert(0);
        *c = (*c as i64 + by).max(0) as u32;
        if *c == 0 {
            self.data_pending.remove(&ino);
        }
    }
}

/// The inode of a data notification (what [`State::data_pending`] counts).
fn data_ino(inval: &Inval) -> Option<Ino> {
    match inval {
        Inval::Inode { ino, data: true } => Some(*ino),
        _ => None,
    }
}

/// Counters, for the log and the tests.
#[derive(Default)]
pub struct Stats {
    pub sent: AtomicU64,
    pub deferred: AtomicU64,
    pub dropped: AtomicU64,
    /// Plan 42 §5.1.5: uncommitted-session invalidations pushed.
    pub uncommitted: AtomicU64,
    /// Plan 42 §5.1.5 (Q3): commits reported to the other views.
    pub other_views: AtomicU64,
    /// Plan 42 §5.1.5: rolled-back records' invalidations pushed.
    pub rollbacks: AtomicU64,
}

struct Shared {
    state: Mutex<State>,
    wake: Condvar,
    /// Wakes the threads of [`lock_lane`].
    lock_wake: Condvar,
    /// Signalled when [`State::idle`] becomes true.
    idle: Condvar,
    /// The notification being written to the kernel right now, and since
    /// when (the watchdog's view).
    busy: Mutex<Option<(Instant, Inval)>>,
    closed: AtomicBool,
    stats: Stats,
    defer_max: Duration,
    /// ADR-92: page writebacks answered per inode, kept only while a
    /// launder waits on the inode (the waiter's progress signal).
    progress: Mutex<HashMap<Ino, (u32, u64)>>,
    /// Inodes in [`Self::progress`]: the writeback path's fast check.
    watching: std::sync::atomic::AtomicUsize,
    /// ADR-92: files a release is laundering now (node-wide: the walk writes
    /// into every view), with the count.
    phase: Mutex<HashMap<Ino, u32>>,
    phase_n: std::sync::atomic::AtomicUsize,
}

impl Shared {
    fn wb_inflight_of(&self, ino: Ino) -> u32 {
        self.state
            .lock()
            .unwrap()
            .wb_inflight
            .get(&ino)
            .copied()
            .unwrap_or(0)
    }

    /// A page writeback of `ino` was answered.
    fn writeback_answered(&self, ino: Ino) {
        if self.watching.load(Ordering::Relaxed) == 0 {
            return;
        }
        if let Some(e) = self.progress.lock().unwrap().get_mut(&ino) {
            e.1 += 1;
        }
    }

    fn push(&self, msg: Msg) {
        let mut st = self.state.lock().unwrap();
        if let Some(batch) = msg.batch() {
            for ino in batch.iter().filter_map(data_ino) {
                st.data_pending_add(ino, 1);
            }
        }
        st.queue.push(msg);
        st.idle = false;
        drop(st);
        self.wake.notify_one();
    }

    /// How long the oldest notification in the kernel has been blocked there,
    /// and what it is.
    fn stalled_for(&self) -> Option<(Duration, Inval)> {
        let busy = self.busy.lock().unwrap().clone();
        let st = self.state.lock().unwrap();
        let of_locks = st.lock_waits.iter().filter_map(|w| {
            let what = Inval::Inode {
                ino: w.ino,
                data: true,
            };
            Some((w.writing?, what))
        });
        let oldest = busy.into_iter().chain(of_locks).min_by_key(|(at, _)| *at);
        oldest.map(|(since, what)| (since.elapsed(), what))
    }

    /// Have a thread serve the lock grants that are ready: one that has nothing
    /// to do, or one more.
    fn serve_locks(self: &Arc<Self>, st: &mut State) {
        if st.lock_idle > 0 {
            self.lock_wake.notify_one();
        } else if st.lock_threads < LOCK_THREADS {
            let shared = self.clone();
            let spawned = std::thread::Builder::new()
                .name("kernel-inval-lock".into())
                .spawn(move || lock_lane(shared));
            match spawned {
                Ok(_) => st.lock_threads += 1,
                // Nobody serves them: their requests try again.
                Err(_) if st.lock_threads == 0 => {
                    st.lock_waits.iter_mut().for_each(|w| w.requests.clear())
                }
                Err(_) => {}
            }
        }
    }

    fn inflight_of(&self, ino: Ino) -> u32 {
        self.state
            .lock()
            .unwrap()
            .inflight
            .get(&ino)
            .copied()
            .unwrap_or(0)
    }
}

/// The node's invalidation thread (one for every mounted view).
pub struct KernelInvalidator {
    shared: Arc<Shared>,
}

/// `CONSTELLATION_KERNEL_INVALIDATE` (default on).
pub fn enabled() -> bool {
    !matches!(
        std::env::var("CONSTELLATION_KERNEL_INVALIDATE")
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "0" | "off" | "false"
    )
}

/// `CONSTELLATION_KERNEL_INVAL_STALL_S`: a notification blocked in the
/// kernel longer than this is logged (default 5 s).
fn stall_warn_after() -> Duration {
    Duration::from_secs(
        std::env::var("CONSTELLATION_KERNEL_INVAL_STALL_S")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .filter(|s| *s > 0)
            .unwrap_or(5),
    )
}

impl KernelInvalidator {
    pub fn start() -> Self {
        Self::start_with(DEFER_MAX)
    }

    /// [`Self::start`] with the hold-back bound of the tests.
    pub fn start_with(defer_max: Duration) -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                queue: Vec::new(),
                inflight: HashMap::new(),
                gated: false,
                idle: true,
                data_pending: HashMap::new(),
                replaced: 0,
                wb_inflight: HashMap::new(),
                views: Vec::new(),
                lock_waits: Vec::new(),
                lock_round: 0,
                lock_threads: 0,
                lock_idle: 0,
            }),
            wake: Condvar::new(),
            lock_wake: Condvar::new(),
            idle: Condvar::new(),
            busy: Mutex::new(None),
            closed: AtomicBool::new(false),
            stats: Stats::default(),
            defer_max,
            progress: Mutex::new(HashMap::new()),
            watching: std::sync::atomic::AtomicUsize::new(0),
            phase: Mutex::new(HashMap::new()),
            phase_n: std::sync::atomic::AtomicUsize::new(0),
        });
        {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("kernel-inval".into())
                .spawn(move || run(shared))
                .expect("spawning the kernel invalidation thread");
        }
        {
            let shared = shared.clone();
            std::thread::Builder::new()
                .name("kernel-inval-watchdog".into())
                .spawn(move || watchdog(shared))
                .expect("spawning the kernel invalidation watchdog");
        }
        Self { shared }
    }

    /// A view mounted with `view_root` as its root directory, whose
    /// frontend's cache `sink` drops.
    pub fn register(&self, id: u64, sink: Arc<dyn FrontendEvents>, view_root: Ino) {
        self.shared.state.lock().unwrap().views.push(ViewSink {
            id,
            sink,
            view_root,
        });
    }

    pub fn unregister(&self, id: u64) {
        let mut st = self.shared.state.lock().unwrap();
        st.views.retain(|v| v.id != id);
    }

    /// Plan 30 §M14: a handle for the lock path, which drops one file's
    /// pages and attributes after a lock grant.
    pub fn inodes(&self) -> InodeInvalidator {
        InodeInvalidator {
            shared: self.shared.clone(),
        }
    }

    /// Wait until every notification queued so far has been delivered to
    /// the views' sinks (or dropped as redundant): `true` then, `false`
    /// when `timeout` ran out first — a notification held back for a
    /// request in flight on its inode counts as undelivered, so this can
    /// take up to [`DEFER_MAX`]. A barrier for tests and for a host that
    /// must know a frontend's cache has been told (the conformance
    /// kit's `settle`); the notifications queued by an apply are in the
    /// queue before the apply returns, so waiting after one covers it.
    pub fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut st = self.shared.state.lock().unwrap();
        while !st.idle {
            // A thread that is gone (it panicked in a sink) will never
            // deliver what is queued.
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() || self.shared.closed.load(Ordering::SeqCst) {
                return false;
            }
            st = self.shared.idle.wait_timeout(st, left).unwrap().0;
        }
        true
    }

    /// The views' registry of ops in flight.
    pub fn inflight(&self) -> InFlight {
        InFlight(Some(self.shared.clone()))
    }

    /// The hook for `Meta::set_foreign_apply_hook`.
    pub fn hook(&self) -> constellation_meta::ForeignApplyHook {
        let shared = self.shared.clone();
        Box::new(move |records: &[LogRecord]| {
            let batch = invalidations(records);
            if !batch.is_empty() {
                shared.push(Msg::Batch(batch));
            }
        })
    }

    /// Plan 42 §5.1.5: the hook for `Meta::set_rollback_hook` — what a
    /// stranding pass rolled back from its before-images, invalidated in
    /// every view as a foreign apply of the same records would have been
    /// (the row returned to a value an earlier open may have seen, while
    /// this node's kernels hold what the rolled-back transaction wrote).
    ///
    /// A replaced namespace names no rows. The files that `open` lists, those
    /// this node's views have open, are then invalidated, and the pages the
    /// frontends keep of all others are marked suspect. (Names and attributes
    /// expire within the TTL.)
    pub fn rollback_hook(
        &self,
        open: impl Fn() -> HashSet<Ino> + Send + Sync + 'static,
    ) -> constellation_meta::RollbackHook {
        let shared = self.shared.clone();
        Box::new(move |rows: &[constellation_meta::RolledBack]| {
            if rows.contains(&constellation_meta::RolledBack::Everything) {
                // Raised before the listing: an open that is not listed yet asks
                // for its stamp (`InFlight::data_pending`) after this, and
                // keeps no page.
                shared.state.lock().unwrap().replaced += 1;
                let open = open().into_iter();
                shared.push(Msg::Replaced(
                    open.map(|ino| Inval::Inode { ino, data: true }).collect(),
                ));
            }
            let batch = rollback_invalidations(rows);
            if !batch.is_empty() {
                shared.stats.rollbacks.fetch_add(1, Ordering::Relaxed);
                shared.push(Msg::Batch(batch));
            }
        })
    }

    /// The counters (the node's status reports them).
    pub fn stats(&self) -> &Stats {
        &self.shared.stats
    }

    /// How long the current notification has been blocked in the kernel.
    #[cfg(test)]
    fn stalled_for(&self) -> Option<(Duration, Inval)> {
        self.shared.stalled_for()
    }
}

impl Drop for KernelInvalidator {
    fn drop(&mut self) {
        // Under the state lock, so a thread between its check and its wait
        // cannot miss the wake-up.
        let _st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.wake.notify_all();
        self.shared.lock_wake.notify_all();
    }
}

/// Plan 30 §M14: invalidates one file (by replica inode) in every view,
/// waiting — bounded — for the notifications to be sent. A lock grant
/// must not be answered while the kernel may still serve pages written
/// before the previous holder's flush; the bound keeps a notification
/// held back for a request in flight on the file from holding the lock
/// up indefinitely (the lock request itself is not counted: it holds no
/// page).
#[derive(Clone)]
pub struct InodeInvalidator {
    shared: Arc<Shared>,
}

impl InodeInvalidator {
    /// Queue the invalidation of one file without waiting for it.
    pub fn invalidate(&self, ino: Ino) {
        self.shared
            .push(Msg::Batch(vec![Inval::Inode { ino, data: true }]));
    }

    /// Plan 42 §5.1.5 (Q3): queue the invalidation of one file in every
    /// view but `view` (the engine's view number) — a commit through
    /// `view` changed it under the others' kernels.
    pub fn invalidate_others(&self, view: u64, ino: Ino) {
        self.shared
            .stats
            .other_views
            .fetch_add(1, Ordering::Relaxed);
        self.shared.push(Msg::BatchExcept(
            view,
            vec![Inval::Inode { ino, data: true }],
        ));
    }

    /// ADR-92: write back and drop every page of `ino` in every view, and
    /// wait for the answer. The result is the worst over the views; with no
    /// view registered nothing in a kernel holds pages ([`Laundered::
    /// Delivered`]). Never called from a FUSE worker or the invalidation
    /// thread (the walk waits for workers to answer the pages' writebacks).
    ///
    /// The wait is progress-based: while the kernel writes pages back
    /// through the daemon ([`InFlight::enter_page_writeback`] counts their
    /// answers) or an op of `ino` is in flight, it goes on; it gives up
    /// ([`Laundered::NotDelivered`]; the notification stays queued or in the
    /// kernel) after [`crate::locks::INVAL_WAIT`] with neither. The walk is
    /// finite (one launder per folio), so the wait is bounded by the file's
    /// size.
    pub fn launder_and_wait(&self, ino: Ino, purpose: LaunderPurpose) -> Laundered {
        let (done, wait) = mpsc::channel();
        let watch = ProgressWatch::new(&self.shared, ino);
        self.shared.push(Msg::Launder(ino, purpose, done));
        let mut seen = watch.value();
        let mut extended = false;
        // A hard bound on the whole wait, whatever moves: answers of other
        // writebacks of the file (a non-holder storing and syncing other
        // pages) are progress of the file, not of this walk, and a walk stuck
        // behind a folio held by an op that waits for this release's own
        // session would never end. Past it the answer is `NotDelivered`: the
        // flush that follows frees what the walk waits for, and the next
        // attempt launders again.
        let hard_stop = Instant::now() + DEFER_MAX * 8;
        loop {
            match wait.recv_timeout(crate::locks::INVAL_WAIT) {
                Ok(answer) => return answer,
                Err(mpsc::RecvTimeoutError::Disconnected) => return Laundered::NotDelivered,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    // A thread that is gone (a sink panicked) answers nothing.
                    if self.shared.closed.load(Ordering::SeqCst) {
                        return Laundered::NotDelivered;
                    }
                    if Instant::now() >= hard_stop {
                        return Laundered::NotDelivered;
                    }
                    let now = watch.value();
                    if now != seen {
                        seen = now;
                        extended = false;
                        continue;
                    }
                    // Only a page writeback in flight is the walk's own: it
                    // gets one more wait. Any other op of the file (an
                    // unlocked `write(2)` the walk waits behind, held in the
                    // view's staging admission by the release's own session)
                    // is no progress, and waiting for it would wait for
                    // oneself: not delivered, the release's flush then frees
                    // what it waits for.
                    if !extended && self.shared.wb_inflight_of(ino) > 0 {
                        extended = true;
                        continue;
                    }
                    return Laundered::NotDelivered;
                }
            }
        }
    }

    /// ADR-92: a release is laundering `ino` until the guard drops. Node-wide
    /// (every view's page writebacks are exempt from its staging admission:
    /// the walk writes into all of them).
    pub fn launder_phase(&self, ino: Ino) -> LaunderPhase {
        let mut m = self.shared.phase.lock().unwrap();
        *m.entry(ino).or_insert(0) += 1;
        self.shared.phase_n.store(m.len(), Ordering::Relaxed);
        LaunderPhase {
            shared: self.shared.clone(),
            ino,
        }
    }

    /// ADR-116: have every view's kernel drop its pages of `ino` for the lock
    /// `grant`, whose position this replica has reached, waiting for the answer
    /// as long as `go_on` says. Only [`Laundered::Delivered`] means that they are
    /// gone.
    ///
    /// `since`: `LockTables::kq_seq`, read before. A notification that is out
    /// already answers this request too, unless something changed between the two
    /// that it may have missed: a quarantine set, a view added.
    pub fn drop_pages_for_lock(
        &self,
        ino: Ino,
        grant: GrantId,
        since: u64,
        go_on: &dyn Fn() -> bool,
    ) -> Laundered {
        let (done, answer) = mpsc::channel();
        let mut st = self.shared.state.lock().unwrap();
        if self.shared.closed.load(Ordering::SeqCst) {
            return Laundered::NotDelivered;
        }
        st.lock_round += 1;
        let me = st.lock_round;
        let shared = |w: &&mut LockWait| {
            (w.ino, w.grant) == (ino, grant) && (w.writing.is_none() || w.since == since)
        };
        if let Some(under_way) = st.lock_waits.iter_mut().find(shared) {
            under_way.since = since;
            under_way.requests.push((me, done));
        } else {
            let older = st.inflight.get(&ino).copied().unwrap_or(0);
            st.lock_waits.push(LockWait {
                round: me,
                ino,
                grant,
                since,
                older,
                writing: None,
                requests: vec![(me, done)],
            });
        }
        self.shared.serve_locks(&mut st);
        drop(st);
        let answer = loop {
            match answer.recv_timeout(LOCK_WAIT_SLICE) {
                Ok(answer) => break answer,
                Err(mpsc::RecvTimeoutError::Disconnected) => break Laundered::NotDelivered,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if self.shared.closed.load(Ordering::SeqCst) || !go_on() {
                        break Laundered::NotDelivered;
                    }
                }
            }
        };
        let mut st = self.shared.state.lock().unwrap();
        for w in &mut st.lock_waits {
            w.requests.retain(|(request, _)| *request != me);
        }
        st.lock_waits
            .retain(|w| w.writing.is_some() || !w.requests.is_empty());
        answer
    }
}

/// A release is laundering a file ([`InodeInvalidator::launder_phase`]);
/// cleared on every exit.
pub struct LaunderPhase {
    shared: Arc<Shared>,
    ino: Ino,
}

impl Drop for LaunderPhase {
    fn drop(&mut self) {
        let mut m = self.shared.phase.lock().unwrap();
        if let Some(n) = m.get_mut(&self.ino) {
            *n -= 1;
            if *n == 0 {
                m.remove(&self.ino);
            }
        }
        self.shared.phase_n.store(m.len(), Ordering::Relaxed);
    }
}

/// A launder waiter's registration in [`Shared::progress`].
struct ProgressWatch<'a> {
    shared: &'a Shared,
    ino: Ino,
}

impl<'a> ProgressWatch<'a> {
    fn new(shared: &'a Shared, ino: Ino) -> Self {
        let mut m = shared.progress.lock().unwrap();
        let e = m.entry(ino).or_insert((0, 0));
        e.0 += 1;
        shared.watching.store(m.len(), Ordering::Relaxed);
        Self { shared, ino }
    }

    fn value(&self) -> u64 {
        self.shared
            .progress
            .lock()
            .unwrap()
            .get(&self.ino)
            .map_or(0, |e| e.1)
    }
}

impl Drop for ProgressWatch<'_> {
    fn drop(&mut self) {
        let mut m = self.shared.progress.lock().unwrap();
        if let Some(e) = m.get_mut(&self.ino) {
            e.0 -= 1;
            if e.0 == 0 {
                m.remove(&self.ino);
            }
        }
        self.shared.watching.store(m.len(), Ordering::Relaxed);
    }
}

/// The views' registry of ops in flight, by replica inode:
/// a notification for an inode with a request in flight is held back
/// (module doc). Cheap to clone; `disabled` counts nothing.
#[derive(Clone, Default)]
pub struct InFlight(Option<Arc<Shared>>);

impl InFlight {
    pub fn disabled() -> Self {
        Self(None)
    }

    /// A request on `inos` (one, or the two directories of a `rename`
    /// or `link`) is in flight until the guard drops. Only requests
    /// during which the kernel holds a lock a notification needs are
    /// registered: those holding the directory's `i_rwsem` (`lookup`,
    /// `readdir`, every namespace mutation, `setattr`) and those holding
    /// pages (`read`, `write`, `setattr`, `fallocate`).
    pub fn enter(&self, inos: &[Ino]) -> InFlightGuard {
        let mut held = [0 as Ino; 2];
        let n = inos.len().min(2);
        held[..n].copy_from_slice(&inos[..n]);
        let mut lock_round = 0;
        if let Some(shared) = &self.0 {
            let mut st = shared.state.lock().unwrap();
            lock_round = st.lock_round;
            for ino in &held[..n] {
                *st.inflight.entry(*ino).or_insert(0) += 1;
            }
        }
        InFlightGuard {
            shared: self.0.clone(),
            inos: held,
            n,
            lock_round,
            answers_writeback: false,
        }
    }

    /// [`Self::enter`] for a page writeback of `ino` (a `FUSE_WRITE_CACHE`
    /// write): its answer is also a launder waiter's progress.
    pub fn enter_page_writeback(&self, ino: Ino) -> InFlightGuard {
        let mut guard = self.enter(&[ino]);
        guard.answers_writeback = true;
        if let Some(shared) = &self.0 {
            *shared
                .state
                .lock()
                .unwrap()
                .wb_inflight
                .entry(ino)
                .or_insert(0) += 1;
        }
        guard
    }

    /// ADR-92: whether a release is laundering `ino` (one relaxed load
    /// otherwise): its page writebacks skip the view's staging admission.
    pub fn in_launder_phase(&self, ino: Ino) -> bool {
        let Some(shared) = &self.0 else {
            return false;
        };
        shared.phase_n.load(Ordering::Relaxed) != 0
            && shared.phase.lock().unwrap().contains_key(&ino)
    }

    #[cfg(test)]
    pub(crate) fn count(&self, ino: Ino) -> u32 {
        self.0.as_ref().map_or(0, |s| s.inflight_of(ino))
    }

    /// Whether the views' kernels are told of changes at all: an
    /// invalidator runs (`CONSTELLATION_KERNEL_INVALIDATE` is not off).
    /// Without one a frontend's kernel learns of nothing, and no open may
    /// keep pages (plan 42 §5.1.1).
    pub fn enabled(&self) -> bool {
        self.0.is_some()
    }

    /// Plan 42 §5.1.1: whether a data notification for `ino` (replica
    /// numbering) is queued, held back or being written. Always `true`
    /// without an invalidator (nothing will ever tell the kernel), and
    /// once the thread has gone (a sink panicked: nothing queued is ever
    /// delivered).
    pub fn data_pending(&self, ino: Ino) -> bool {
        let Some(shared) = &self.0 else {
            return true;
        };
        if shared.closed.load(Ordering::SeqCst) {
            return true;
        }
        let st = shared.state.lock().unwrap();
        st.replaced > 0 || st.data_pending.get(&ino).is_some_and(|c| *c > 0)
    }

    /// Plan 42 §5.1.5: drop every view's pages of `ino` (replica
    /// numbering) — a write session retired or dropped without becoming
    /// the row, whose bytes a kernel holds. Not waited for: the caller
    /// may be a FUSE request handler the notification queues behind.
    pub fn invalidate_uncommitted(&self, ino: Ino) {
        if let Some(shared) = &self.0 {
            shared.stats.uncommitted.fetch_add(1, Ordering::Relaxed);
            shared.push(Msg::Batch(vec![Inval::Inode { ino, data: true }]));
        }
    }

    /// Have every kernel look `name` in `parent` up again: this node gave it
    /// another inode on its own. Not waited for, as above.
    pub fn forget_name(&self, parent: Ino, name: String) {
        if let Some(shared) = &self.0 {
            shared.push(Msg::Batch(vec![Inval::Entry { parent, name }]));
        }
    }

    /// Plan 42 §5.1.5 (Q3): [`InodeInvalidator::invalidate_others`].
    pub fn invalidate_others(&self, view: u64, ino: Ino) {
        if let Some(shared) = &self.0 {
            InodeInvalidator {
                shared: shared.clone(),
            }
            .invalidate_others(view, ino);
        }
    }
}

/// One request in flight (`InFlight::enter`).
pub struct InFlightGuard {
    shared: Option<Arc<Shared>>,
    inos: [Ino; 2],
    n: usize,
    /// [`State::lock_round`] when it began.
    lock_round: u64,
    /// A page writeback: counted as a launder's progress when it ends.
    answers_writeback: bool,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        let Some(shared) = &self.shared else {
            return;
        };
        if self.answers_writeback {
            shared.writeback_answered(self.inos[0]);
        }
        let mut st = shared.state.lock().unwrap();
        if self.answers_writeback {
            if let Some(c) = st.wb_inflight.get_mut(&self.inos[0]) {
                *c -= 1;
                if *c == 0 {
                    st.wb_inflight.remove(&self.inos[0]);
                }
            }
        }
        let (mut idle, mut lock_ready) = (false, false);
        for ino in &self.inos[..self.n] {
            if let Some(c) = st.inflight.get_mut(ino) {
                *c -= 1;
                if *c == 0 {
                    st.inflight.remove(ino);
                    idle = true;
                }
            }
            for w in &mut st.lock_waits {
                if w.ino == *ino && w.round > self.lock_round {
                    w.older -= 1;
                    lock_ready |= w.older == 0;
                }
            }
        }
        if lock_ready {
            shared.serve_locks(&mut st);
        }
        if idle && st.gated {
            drop(st);
            shared.wake.notify_one();
        }
    }
}

/// What `records` make stale in a kernel's caches.
fn invalidations(records: &[LogRecord]) -> Vec<Inval> {
    let mut out = BTreeSet::new();
    let entry = |out: &mut BTreeSet<Inval>, parent: Ino, name: &str| {
        out.insert(Inval::Entry {
            parent,
            name: name.to_string(),
        });
        out.insert(Inval::Inode {
            ino: parent,
            data: true,
        });
    };
    for rec in records {
        match rec {
            LogRecord::Mkdir { parent, name, .. }
            | LogRecord::Create { parent, name, .. }
            | LogRecord::Symlink { parent, name, .. }
            | LogRecord::Mknod { parent, name, .. }
            | LogRecord::Unlink { parent, name, .. }
            | LogRecord::Rmdir { parent, name, .. } => entry(&mut out, *parent, name),
            LogRecord::Link {
                ino, parent, name, ..
            } => {
                entry(&mut out, *parent, name);
                out.insert(Inval::Inode {
                    ino: *ino,
                    data: false,
                });
            }
            LogRecord::Rename {
                parent,
                name,
                new_parent,
                new_name,
                ..
            }
            | LogRecord::Exchange {
                parent,
                name,
                new_parent,
                new_name,
                ..
            } => {
                entry(&mut out, *parent, name);
                entry(&mut out, *new_parent, new_name);
            }
            LogRecord::Setattr { ino, size, .. } => {
                out.insert(Inval::Inode {
                    ino: *ino,
                    data: size.is_some(),
                });
            }
            LogRecord::WriteManifest { ino, .. } => {
                out.insert(Inval::Inode {
                    ino: *ino,
                    data: true,
                });
            }
            LogRecord::SetXattr { ino, .. } | LogRecord::RemoveXattr { ino, .. } => {
                out.insert(Inval::Inode {
                    ino: *ino,
                    data: false,
                });
            }
            // Atime is best effort and order free; the rest carry no
            // namespace change a kernel could have cached.
            _ => {}
        }
    }
    out.into_iter().collect()
}

/// What rolled-back namespace rows make stale (plan 42 §5.1.5): an
/// inode's attributes and pages, a name and its directory's listing and
/// attributes — what a foreign apply touching the same rows would have
/// produced.
fn rollback_invalidations(rows: &[constellation_meta::RolledBack]) -> Vec<Inval> {
    let mut out = BTreeSet::new();
    for row in rows {
        match row {
            constellation_meta::RolledBack::Inode(ino) => {
                out.insert(Inval::Inode {
                    ino: *ino,
                    data: true,
                });
            }
            constellation_meta::RolledBack::Dentry { parent, name } => {
                out.insert(Inval::Entry {
                    parent: *parent,
                    name: name.clone(),
                });
                out.insert(Inval::Inode {
                    ino: *parent,
                    data: true,
                });
            }
            // `Msg::Replaced` (`KernelInvalidator::rollback_hook`).
            constellation_meta::RolledBack::Everything => {}
        }
    }
    out.into_iter().collect()
}

/// A replica inode as `view_root`'s view numbers it (`View::real_ino`'s
/// inverse), or `None` when the view cannot see it.
fn in_view(ino: Ino, view_root: Ino) -> Option<Ino> {
    if ino == view_root {
        Some(ROOT_INO)
    } else if ino == ROOT_INO {
        None
    } else {
        Some(ino)
    }
}

/// One registered view: its frontend's sink, and its root.
#[derive(Clone)]
struct ViewSink {
    id: u64,
    sink: Arc<dyn FrontendEvents>,
    view_root: Ino,
}

/// A notification not sent yet: since when (the latest apply that asked
/// for it — what the kernel cached before then is what it is for).
struct Pending {
    since: Instant,
    /// The one view it is not for (`Msg::BatchExcept`); `None`: every
    /// view. Merging widens it: one queued for every view, or for every
    /// view but another, is sent to every view.
    except: Option<u64>,
}

/// Merge `batch` into `pending` (`except`: the view it is not for). A data
/// notification already pending absorbs the new one, which no longer
/// counts as pending by itself ([`State::data_pending`]).
fn merge(
    st: &mut State,
    pending: &mut BTreeMap<Inval, Pending>,
    batch: Vec<Inval>,
    now: Instant,
    except: Option<u64>,
) {
    for inval in batch {
        let data = data_ino(&inval);
        match pending.entry(inval) {
            std::collections::btree_map::Entry::Occupied(mut o) => {
                if let Some(ino) = data {
                    st.data_pending_add(ino, -1);
                }
                let p = o.get_mut();
                p.since = now;
                if p.except != except {
                    p.except = None;
                }
            }
            std::collections::btree_map::Entry::Vacant(v) => {
                v.insert(Pending { since: now, except });
            }
        }
    }
}

/// A launder not sent yet: since when, and who waits.
struct PendingLaunder {
    ino: Ino,
    purpose: LaunderPurpose,
    since: Instant,
    done: mpsc::Sender<Laundered>,
}

/// ADR-92: the answer over the views: the worst of what each frontend
/// reached; no view that can see `ino` means no kernel holds its pages.
fn launder_views(views: &[ViewSink], ino: Ino, purpose: LaunderPurpose) -> Laundered {
    let mut worst = Laundered::Clean;
    let mut any = false;
    for view in views {
        let Some(in_view) = in_view(ino, view.view_root) else {
            continue;
        };
        any = true;
        match view.sink.launder(in_view, purpose) {
            Laundered::NotDelivered => return Laundered::NotDelivered,
            Laundered::Delivered => worst = Laundered::Delivered,
            Laundered::Clean => {}
        }
    }
    if any {
        worst
    } else {
        Laundered::Delivered
    }
}

/// Marks the node's invalidation thread gone, however it ends (a sink
/// that panics included), and wakes what waits for it to go idle.
struct ThreadExit(Arc<Shared>);

impl Drop for ThreadExit {
    fn drop(&mut self) {
        // Under the state lock, so a waiter between its check and its wait
        // cannot miss the wake-up.
        let _st = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        self.0.closed.store(true, Ordering::SeqCst);
        self.0.idle.notify_all();
    }
}

fn run(shared: Arc<Shared>) {
    let _exit = ThreadExit(shared.clone());
    let mut views: Vec<ViewSink>;
    let mut pending: BTreeMap<Inval, Pending> = BTreeMap::new();
    let mut to_send: Vec<Inval> = Vec::new();
    let mut to_drop: Vec<Inval> = Vec::new();
    let mut launders: Vec<PendingLaunder> = Vec::new();
    let mut to_launder: Vec<PendingLaunder> = Vec::new();
    let mut launders_dropped: Vec<PendingLaunder> = Vec::new();
    let mut last_drop_warn: Option<Instant> = None;
    let mut drops_unlogged: u64 = 0;
    loop {
        // Decide under the lock, act outside it: a FUSE worker's
        // `InFlightGuard` must never wait behind a notification that is
        // itself waiting for that worker's answer.
        let mut replaced = 0;
        {
            let mut st = shared.state.lock().unwrap();
            loop {
                if shared.closed.load(Ordering::SeqCst) {
                    return;
                }
                let now = Instant::now();
                let queued = std::mem::take(&mut st.queue);
                for msg in queued {
                    match msg {
                        Msg::Batch(batch) => merge(&mut st, &mut pending, batch, now, None),
                        Msg::BatchExcept(view, batch) => {
                            merge(&mut st, &mut pending, batch, now, Some(view))
                        }
                        Msg::Replaced(batch) => {
                            merge(&mut st, &mut pending, batch, now, None);
                            replaced += 1;
                        }
                        Msg::Launder(ino, purpose, done) => launders.push(PendingLaunder {
                            ino,
                            purpose,
                            since: now,
                            done,
                        }),
                    }
                }
                to_send.clear();
                to_drop.clear();
                let mut next_deadline: Option<Instant> = None;
                st.gated = false;
                for (inval, p) in &pending {
                    let busy = inval
                        .gate()
                        .is_some_and(|ino| st.inflight.get(&ino).is_some_and(|c| *c > 0));
                    if !busy {
                        to_send.push(inval.clone());
                    } else if now.duration_since(p.since) >= shared.defer_max {
                        to_drop.push(inval.clone());
                    } else {
                        st.gated = true;
                        let deadline = p.since + shared.defer_max;
                        next_deadline = Some(next_deadline.map_or(deadline, |d| d.min(deadline)));
                    }
                }
                for l in std::mem::take(&mut launders) {
                    let busy = st.inflight.get(&l.ino).is_some_and(|c| *c > 0);
                    if !busy {
                        to_launder.push(l);
                    } else if now.duration_since(l.since) >= shared.defer_max {
                        launders_dropped.push(l);
                    } else {
                        st.gated = true;
                        let deadline = l.since + shared.defer_max;
                        next_deadline = Some(next_deadline.map_or(deadline, |d| d.min(deadline)));
                        launders.push(l);
                    }
                }
                if replaced > 0
                    || !to_send.is_empty()
                    || !to_drop.is_empty()
                    || !to_launder.is_empty()
                    || !launders_dropped.is_empty()
                {
                    views = st.views.clone();
                    break;
                }
                if pending.is_empty() && launders.is_empty() && !st.idle {
                    st.idle = true;
                    shared.idle.notify_all();
                }
                st = match next_deadline {
                    Some(deadline) => {
                        let wait = deadline.saturating_duration_since(Instant::now());
                        shared.wake.wait_timeout(st, wait).unwrap().0
                    }
                    None => shared.wake.wait(st).unwrap(),
                };
            }
        }
        if replaced > 0 {
            for view in &views {
                view.sink.suspect_all();
            }
            shared.state.lock().unwrap().replaced -= replaced;
        }
        for inval in to_send.drain(..) {
            // Checked again right before the write: the decision is as old
            // as the writes before this one, each of which may have waited
            // in the kernel. One gone busy meanwhile stays pending, for
            // the next decision to hold back or drop.
            if inval.gate().is_some_and(|ino| shared.inflight_of(ino) > 0) {
                continue;
            }
            let Some(p) = pending.remove(&inval) else {
                continue;
            };
            *shared.busy.lock().unwrap() = Some((Instant::now(), inval.clone()));
            send(&views, &inval, p.except);
            *shared.busy.lock().unwrap() = None;
            // After the last view's sink returned: counted per view, a
            // multi-view node would call it delivered while a later view's
            // write is still to come.
            if let Some(ino) = data_ino(&inval) {
                shared.state.lock().unwrap().data_pending_add(ino, -1);
            }
            shared.stats.sent.fetch_add(1, Ordering::Relaxed);
        }
        for l in to_launder.drain(..) {
            // Checked again right before the write, as above: one gone busy
            // meanwhile waits for the next decision.
            if shared.inflight_of(l.ino) > 0 {
                launders.push(l);
                continue;
            }
            let what = Inval::Inode {
                ino: l.ino,
                data: true,
            };
            *shared.busy.lock().unwrap() = Some((Instant::now(), what));
            let answer = launder_views(&views, l.ino, l.purpose);
            *shared.busy.lock().unwrap() = None;
            shared.stats.sent.fetch_add(1, Ordering::Relaxed);
            let _ = l.done.send(answer);
        }
        for l in launders_dropped.drain(..) {
            shared.stats.dropped.fetch_add(1, Ordering::Relaxed);
            // The frontend learns its pages were not dropped (S2).
            undelivered(
                &views,
                &Inval::Inode {
                    ino: l.ino,
                    data: true,
                },
                None,
            );
            let _ = l.done.send(Laundered::NotDelivered);
        }
        for inval in to_drop.drain(..) {
            let Some(p) = pending.remove(&inval) else {
                continue;
            };
            shared.stats.dropped.fetch_add(1, Ordering::Relaxed);
            // A warning, not a debug line: the kernel may now hold an entry
            // or attribute the replica no longer has (DESIGN invariant 1:
            // kernel caches are never staler than the replica) until its TTL
            // runs out. Rare in practice; rate-limited all the same.
            if let Some(also) =
                drop_warning(&mut last_drop_warn, &mut drops_unlogged, Instant::now())
            {
                tracing::warn!(
                    target: "constellation::kernel_inval",
                    what = %inval,
                    ino = ?inval.gate(),
                    in_flight_for = ?now_since(p.since),
                    defer_max = ?shared.defer_max,
                    also_dropped_since_last_line = also,
                    "kernel cache invalidation dropped: a request was in flight on its inode \
                     for the whole TTL, so no entry or attribute the kernel cached before it \
                     is left to drop (its pages are: the frontend is told)"
                );
            }
            // Pages have no TTL (module doc): the frontend learns that
            // this one never reached its kernel.
            undelivered(&views, &inval, p.except);
            if let Some(ino) = data_ino(&inval) {
                shared.state.lock().unwrap().data_pending_add(ino, -1);
            }
        }
        if !pending.is_empty() || !launders.is_empty() {
            shared.stats.deferred.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// ADR-116: a thread that has the kernel drop the pages of files for lock
/// grants. Not the thread of the other notifications: a grant's may sit in the
/// kernel behind a slow read, and a release's launder (ADR-92) that waited
/// behind it would give up. Several, so that one slow file does not keep the
/// locks of the others back.
fn lock_lane(shared: Arc<Shared>) {
    /// The bookkeeping, however the thread ends (a sink that panics).
    struct Exit {
        shared: Arc<Shared>,
        round: Option<u64>,
    }
    impl Drop for Exit {
        fn drop(&mut self) {
            let mut st = self.shared.state.lock().unwrap_or_else(|e| e.into_inner());
            st.lock_threads -= 1;
            if let Some(round) = self.round {
                drop(st.end_lock_wait(round));
            }
        }
    }
    let mut exit = Exit {
        shared: shared.clone(),
        round: None,
    };
    let mut st = shared.state.lock().unwrap();
    while !shared.closed.load(Ordering::SeqCst) {
        let Some(wait) = st.next_lock_wait() else {
            if st.lock_idle > 0 {
                // One that waits is enough.
                break;
            }
            st.lock_idle += 1;
            st = shared.lock_wake.wait(st).unwrap();
            st.lock_idle -= 1;
            continue;
        };
        wait.writing = Some(Instant::now());
        let (round, ino) = (wait.round, wait.ino);
        exit.round = Some(round);
        if st.next_lock_wait().is_some() {
            shared.serve_locks(&mut st);
        }
        let views = st.views.clone();
        drop(st);
        let answer = launder_views(&views, ino, LaunderPurpose::Clear);
        shared.stats.sent.fetch_add(1, Ordering::Relaxed);
        st = shared.state.lock().unwrap();
        exit.round = None;
        for (_, done) in st.end_lock_wait(round).into_iter().flat_map(|w| w.requests) {
            let _ = done.send(answer);
        }
    }
    drop(st);
}

fn now_since(t: Instant) -> Duration {
    Instant::now().saturating_duration_since(t)
}

fn send(views: &[ViewSink], inval: &Inval, except: Option<u64>) {
    for view in views.iter().filter(|v| Some(v.id) != except) {
        // One notification per call, in the view's numbering. The sink
        // ignores failures: ENOENT (nothing cached) is the common answer,
        // and every error only means there was nothing to drop.
        if let Some(inv) = inval.for_view(view.view_root) {
            view.sink.invalidate(std::slice::from_ref(&inv));
        }
    }
}

/// Plan 42 §5.1.3 (S2): tell each view a notification for it was dropped.
fn undelivered(views: &[ViewSink], inval: &Inval, except: Option<u64>) {
    for view in views.iter().filter(|v| Some(v.id) != except) {
        if let Some(inv) = inval.for_view(view.view_root) {
            view.sink.undelivered(std::slice::from_ref(&inv));
        }
    }
}

/// The watchdog's verdict on one tick: a warning is due when the
/// notification has been in the kernel longer than `after` and none was
/// logged for it in the last `WATCHDOG_REPEAT`.
fn stall_warning(
    stalled: Option<(Duration, Inval)>,
    after: Duration,
    last_warned: &mut Option<(Inval, Instant)>,
    now: Instant,
) -> Option<(Duration, Inval)> {
    let (for_how_long, what) = stalled?;
    if for_how_long < after {
        *last_warned = None;
        return None;
    }
    if let Some((warned_what, at)) = last_warned {
        if *warned_what == what && now.duration_since(*at) < WATCHDOG_REPEAT {
            return None;
        }
    }
    *last_warned = Some((what.clone(), now));
    Some((for_how_long, what))
}

fn watchdog(shared: Arc<Shared>) {
    let after = stall_warn_after();
    let mut last_warned: Option<(Inval, Instant)> = None;
    loop {
        std::thread::sleep(WATCHDOG_TICK);
        if shared.closed.load(Ordering::SeqCst) {
            return;
        }
        if let Some((for_how_long, what)) = stall_warning(
            shared.stalled_for(),
            after,
            &mut last_warned,
            Instant::now(),
        ) {
            let inflight = what.gate().map(|ino| shared.inflight_of(ino));
            tracing::warn!(
                target: "constellation::kernel_inval",
                what = %what,
                blocked_for = ?for_how_long,
                requests_in_flight_on_it = ?inflight,
                "a kernel cache invalidation has been blocked in the kernel: a FUSE request on \
                 that inode is holding the lock it needs and has not been answered yet"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    /// A sink that records what it was told, optionally blocking every
    /// call until released.
    #[derive(Clone, Default)]
    struct Recorder {
        got: Arc<StdMutex<Vec<String>>>,
        block: Option<Arc<(StdMutex<bool>, Condvar)>>,
    }

    impl Recorder {
        fn blocking() -> Self {
            Self {
                got: Default::default(),
                block: Some(Arc::new((StdMutex::new(true), Condvar::new()))),
            }
        }

        fn release(&self) {
            if let Some(b) = &self.block {
                *b.0.lock().unwrap() = false;
                b.1.notify_all();
            }
        }

        fn wait_if_blocked(&self) {
            if let Some(b) = &self.block {
                let mut blocked = b.0.lock().unwrap();
                while *blocked {
                    blocked = b.1.wait(blocked).unwrap();
                }
            }
        }

        fn got(&self) -> Vec<String> {
            self.got.lock().unwrap().clone()
        }

        fn wait_for(&self, n: usize, within: Duration) -> Vec<String> {
            let start = Instant::now();
            while self.got.lock().unwrap().len() < n && start.elapsed() < within {
                std::thread::sleep(Duration::from_millis(5));
            }
            self.got()
        }
    }

    impl FrontendEvents for Recorder {
        fn invalidate(&self, batch: &[Invalidation]) {
            for inv in batch {
                self.wait_if_blocked();
                let line = match inv {
                    Invalidation::Entry { parent, name } => {
                        format!(
                            "entry {parent} {}",
                            String::from_utf8_lossy(name.as_bytes())
                        )
                    }
                    Invalidation::Attr { ino } => format!("inode {ino} data=false"),
                    Invalidation::Data { ino, range: None } => format!("inode {ino} data=true"),
                    other => panic!("not produced: {other:?}"),
                };
                self.got.lock().unwrap().push(line);
            }
        }

        fn suspect_all(&self) {
            self.wait_if_blocked();
            self.got.lock().unwrap().push("all suspect".into());
        }

        fn undelivered(&self, batch: &[Invalidation]) {
            for inv in batch {
                let line = match inv {
                    Invalidation::Data { ino, range: None } => format!("undelivered {ino}"),
                    Invalidation::Entry { parent, name } => format!(
                        "undelivered entry {parent} {}",
                        String::from_utf8_lossy(name.as_bytes())
                    ),
                    other => panic!("not produced: {other:?}"),
                };
                self.got.lock().unwrap().push(line);
            }
        }
    }

    fn started(defer_max: Duration) -> (KernelInvalidator, Recorder) {
        let k = KernelInvalidator::start_with(defer_max);
        let rec = Recorder::default();
        k.register(1, Arc::new(rec.clone()), ROOT_INO);
        (k, rec)
    }

    fn entry(parent: Ino, name: &str) -> Inval {
        Inval::Entry {
            parent,
            name: name.into(),
        }
    }

    #[test]
    fn a_create_and_its_data_invalidate_the_entry_the_parent_and_the_file() {
        let got = invalidations(&[
            LogRecord::Create {
                parent: 5,
                name: "m1".into(),
                ino: 9,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::WriteManifest {
                ino: 9,
                base_manifest: None,
                manifest: Vec::new(),
                size: 8,
                time_ns: 2,
                mtime_ns: 2,
            },
        ]);
        assert_eq!(
            got,
            vec![
                Inval::Entry {
                    parent: 5,
                    name: "m1".into()
                },
                Inval::Inode { ino: 5, data: true },
                Inval::Inode { ino: 9, data: true },
            ]
        );
    }

    /// `wait_idle` returns only once what was queued has reached the
    /// sinks: with a sink blocked in its first call, it times out; once
    /// released, it returns with every notification delivered.
    #[test]
    fn wait_idle_returns_once_what_was_queued_is_delivered() {
        let k = KernelInvalidator::start_with(DEFER_MAX);
        assert!(k.wait_idle(Duration::from_secs(5)), "nothing queued");
        let rec = Recorder::blocking();
        k.register(1, Arc::new(rec.clone()), ROOT_INO);
        k.shared
            .push(Msg::Batch(vec![entry(ROOT_INO, "a"), entry(ROOT_INO, "b")]));
        assert!(
            !k.wait_idle(Duration::from_millis(200)),
            "a sink is still holding the first notification"
        );
        rec.release();
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert_eq!(rec.got().len(), 2, "idle only after both were delivered");
        // A notification held back for a request in flight is undelivered.
        let inflight = k.inflight();
        let guard = inflight.enter(&[7]);
        k.shared.push(Msg::Batch(vec![entry(7, "held")]));
        assert!(!k.wait_idle(Duration::from_millis(200)));
        drop(guard);
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert_eq!(rec.got().len(), 3);
    }

    /// A sink that panics ends the invalidation thread; what is queued
    /// will never be delivered, so `wait_idle` says so at once instead of
    /// burning its timeout.
    #[test]
    fn wait_idle_gives_up_at_once_when_the_thread_is_gone() {
        struct Panics;
        impl FrontendEvents for Panics {
            fn invalidate(&self, _: &[Invalidation]) {
                panic!("a sink that fails (expected by the test)");
            }
        }
        let k = KernelInvalidator::start_with(DEFER_MAX);
        k.register(1, Arc::new(Panics), ROOT_INO);
        k.shared.push(Msg::Batch(vec![entry(ROOT_INO, "a")]));
        let started = Instant::now();
        assert!(!k.wait_idle(Duration::from_secs(60)));
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn a_subtree_view_renumbers_its_root_and_hides_the_real_root() {
        assert_eq!(in_view(42, 42), Some(ROOT_INO));
        assert_eq!(in_view(ROOT_INO, 42), None);
        assert_eq!(in_view(7, 42), Some(7));
        assert_eq!(in_view(ROOT_INO, ROOT_INO), Some(ROOT_INO));
    }

    #[test]
    fn a_batch_is_sent_to_every_view_in_its_numbering() {
        let (k, rec) = started(DEFER_MAX);
        let sub = Recorder::default();
        k.register(2, Arc::new(sub.clone()), 42);
        k.shared.push(Msg::Batch(vec![
            entry(42, "x"),
            Inval::Inode {
                ino: 42,
                data: true,
            },
        ]));
        assert_eq!(
            rec.wait_for(2, Duration::from_secs(5)),
            vec!["entry 42 x", "inode 42 data=true"]
        );
        assert_eq!(
            sub.wait_for(2, Duration::from_secs(5)),
            vec!["entry 1 x", "inode 1 data=true"]
        );
        assert_eq!(k.stats().sent.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn a_notification_is_held_back_while_a_request_is_in_flight_on_its_inode_and_sent_after() {
        let (k, rec) = started(DEFER_MAX);
        let inflight = k.inflight();
        let guard = inflight.enter(&[7]);
        assert_eq!(inflight.count(7), 1);
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        // Something unrelated goes through meanwhile.
        k.shared.push(Msg::Batch(vec![entry(8, "b")]));
        assert_eq!(rec.wait_for(1, Duration::from_secs(5)), vec!["entry 8 b"]);
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(rec.got(), vec!["entry 8 b"]);
        drop(guard);
        assert_eq!(inflight.count(7), 0);
        assert_eq!(
            rec.wait_for(2, Duration::from_secs(5)),
            vec!["entry 8 b", "entry 7 a"]
        );
    }

    #[test]
    fn two_requests_on_one_inode_hold_it_back_until_the_last_one_leaves() {
        let (k, rec) = started(DEFER_MAX);
        let inflight = k.inflight();
        let g1 = inflight.enter(&[7]);
        let g2 = inflight.enter(&[7, 7]);
        assert_eq!(inflight.count(7), 3);
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        drop(g1);
        std::thread::sleep(Duration::from_millis(100));
        assert!(rec.got().is_empty());
        drop(g2);
        assert_eq!(rec.wait_for(1, Duration::from_secs(5)), vec!["entry 7 a"]);
    }

    #[test]
    fn an_attribute_only_invalidation_is_never_held_back() {
        let (k, rec) = started(DEFER_MAX);
        let _guard = k.inflight().enter(&[7]);
        k.shared.push(Msg::Batch(vec![Inval::Inode {
            ino: 7,
            data: false,
        }]));
        assert_eq!(
            rec.wait_for(1, Duration::from_secs(5)),
            vec!["inode 7 data=false"]
        );
    }

    #[test]
    fn every_dropped_notification_is_counted_and_the_warning_is_rate_limited() {
        let (k, _rec) = started(Duration::from_millis(100));
        let _guard = k.inflight().enter(&[7, 8]);
        for ino in [7, 8] {
            k.inodes().invalidate(ino);
            assert!(k.wait_idle(Duration::from_secs(5)));
        }
        assert_eq!(k.stats().dropped.load(Ordering::Relaxed), 2);

        let t0 = Instant::now();
        let (mut last, mut n) = (None, 0);
        assert_eq!(drop_warning(&mut last, &mut n, t0), Some(0));
        assert_eq!(
            drop_warning(&mut last, &mut n, t0 + Duration::from_secs(1)),
            None
        );
        assert_eq!(
            drop_warning(&mut last, &mut n, t0 + Duration::from_secs(2)),
            None
        );
        assert_eq!(
            drop_warning(&mut last, &mut n, t0 + DROP_WARN_EVERY),
            Some(2)
        );
    }

    #[test]
    fn a_notification_held_back_past_the_bound_is_dropped_and_the_frontend_told() {
        let (k, rec) = started(Duration::from_millis(200));
        let _guard = k.inflight().enter(&[7]);
        let t = Instant::now();
        k.inodes().invalidate(7);
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert!(t.elapsed() >= Duration::from_millis(200));
        assert!(t.elapsed() < Duration::from_secs(4));
        // Not delivered; reported as such (plan 42: pages have no TTL).
        assert_eq!(
            rec.wait_for(1, Duration::from_secs(5)),
            vec!["undelivered 7"]
        );
        assert_eq!(k.stats().dropped.load(Ordering::Relaxed), 1);
        assert_eq!(k.stats().sent.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn a_re_queued_notification_keeps_one_pending_entry_and_the_latest_deadline() {
        let (k, rec) = started(Duration::from_millis(300));
        let guard = k.inflight().enter(&[7]);
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        std::thread::sleep(Duration::from_millis(200));
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        std::thread::sleep(Duration::from_millis(200));
        // 400 ms after the first, 200 ms after the second: not dropped.
        assert_eq!(k.stats().dropped.load(Ordering::Relaxed), 0);
        drop(guard);
        assert_eq!(rec.wait_for(1, Duration::from_secs(5)), vec!["entry 7 a"]);
        assert_eq!(k.stats().sent.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn duplicates_across_batches_coalesce_while_held_back() {
        let (k, rec) = started(DEFER_MAX);
        let guard = k.inflight().enter(&[7]);
        for _ in 0..50 {
            k.shared.push(Msg::Batch(vec![
                entry(7, "a"),
                Inval::Inode { ino: 7, data: true },
            ]));
        }
        std::thread::sleep(Duration::from_millis(100));
        drop(guard);
        let got = rec.wait_for(2, Duration::from_secs(5));
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(got, vec!["entry 7 a", "inode 7 data=true"]);
        assert_eq!(rec.got().len(), 2);
    }

    #[test]
    fn a_notification_blocked_in_the_kernel_blocks_no_request_and_is_visible_to_the_watchdog() {
        let k = KernelInvalidator::start_with(DEFER_MAX);
        let rec = Recorder::blocking();
        k.register(1, Arc::new(rec.clone()), ROOT_INO);
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        let start = Instant::now();
        while k.stalled_for().is_none() && start.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(50));
        let (for_how_long, what) = k.stalled_for().expect("a notification in the kernel");
        assert!(for_how_long >= Duration::from_millis(50));
        assert_eq!(what, entry(7, "a"));
        // FUSE workers come and go freely meanwhile.
        let inflight = k.inflight();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let g = inflight.enter(&[7]);
            drop(g);
            let _ = tx.send(());
        });
        rx.recv_timeout(Duration::from_secs(1))
            .expect("a request on the inode in flight neither queues behind the notification");
        // And so do producers.
        k.inodes().invalidate(7);
        rec.release();
        assert_eq!(
            rec.wait_for(2, Duration::from_secs(5)),
            vec!["entry 7 a", "inode 7 data=true"]
        );
        assert!(k.stalled_for().is_none());
    }

    #[test]
    fn the_watchdog_warns_once_past_the_bound_and_again_after_the_repeat_period() {
        let now = Instant::now();
        let mut last = None;
        let a = entry(7, "a");
        assert!(stall_warning(None, Duration::from_secs(5), &mut last, now).is_none());
        assert!(stall_warning(
            Some((Duration::from_secs(4), a.clone())),
            Duration::from_secs(5),
            &mut last,
            now
        )
        .is_none());
        assert!(stall_warning(
            Some((Duration::from_secs(6), a.clone())),
            Duration::from_secs(5),
            &mut last,
            now
        )
        .is_some());
        assert!(stall_warning(
            Some((Duration::from_secs(7), a.clone())),
            Duration::from_secs(5),
            &mut last,
            now + Duration::from_secs(1)
        )
        .is_none());
        assert!(stall_warning(
            Some((Duration::from_secs(40), a.clone())),
            Duration::from_secs(5),
            &mut last,
            now + WATCHDOG_REPEAT + Duration::from_secs(1)
        )
        .is_some());
        // A different notification stalled: its own warning.
        assert!(stall_warning(
            Some((Duration::from_secs(6), entry(8, "b"))),
            Duration::from_secs(5),
            &mut last,
            now + WATCHDOG_REPEAT + Duration::from_secs(2)
        )
        .is_some());
    }

    #[test]
    fn unregistering_a_view_stops_its_notifications() {
        let (k, rec) = started(DEFER_MAX);
        k.unregister(1);
        k.shared.push(Msg::Batch(vec![entry(7, "a")]));
        std::thread::sleep(Duration::from_millis(100));
        assert!(rec.got().is_empty());
        assert_eq!(k.stats().sent.load(Ordering::Relaxed), 1);
    }

    /// Plan 42 §5.1.1: a data notification counts as pending from its push
    /// until the last view's sink returned — queued, held back for a
    /// request in flight, blocked in a sink — and not after it was sent,
    /// dropped, or merged into one already pending. (Checked to fail with
    /// the decrement moved before the sink call: `pending while blocked`.)
    #[test]
    fn a_data_notification_is_pending_until_delivered_or_dropped() {
        let k = KernelInvalidator::start_with(Duration::from_millis(300));
        let rec = Recorder::blocking();
        k.register(1, Arc::new(rec.clone()), ROOT_INO);
        let inflight = k.inflight();
        assert!(!inflight.data_pending(7));
        // Held back for a request in flight.
        let guard = inflight.enter(&[7]);
        k.inodes().invalidate(7);
        assert!(inflight.data_pending(7), "pending while held back");
        assert!(!inflight.data_pending(8), "per inode");
        drop(guard);
        // Now blocked in the sink.
        let start = Instant::now();
        while k.stalled_for().is_none() && start.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(inflight.data_pending(7), "pending while blocked in a sink");
        rec.release();
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert!(!inflight.data_pending(7), "delivered");
        // Fifty duplicates held back coalesce into one, counted once.
        let guard = inflight.enter(&[7]);
        for _ in 0..50 {
            k.inodes().invalidate(7);
        }
        assert!(inflight.data_pending(7));
        drop(guard);
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert!(!inflight.data_pending(7), "after coalescing 50 duplicates");
        // Dropped past the bound.
        let _guard = inflight.enter(&[7]);
        k.inodes().invalidate(7);
        assert!(inflight.data_pending(7));
        let start = Instant::now();
        while k.stats().dropped.load(Ordering::Relaxed) == 0
            && start.elapsed() < Duration::from_secs(5)
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(!inflight.data_pending(7), "after the drop");
        // Attribute-only invalidations are not data.
        k.shared.push(Msg::Batch(vec![Inval::Inode {
            ino: 9,
            data: false,
        }]));
        assert!(!inflight.data_pending(9));
    }

    /// Plan 42 §5.1.3 (S2): a dropped data notification is reported to
    /// every view it was for, once, in that view's numbering.
    #[test]
    fn a_dropped_notification_is_reported_undelivered_to_each_view() {
        let (k, rec) = started(Duration::from_millis(200));
        let sub = Recorder::default();
        k.register(2, Arc::new(sub.clone()), 42);
        let _guard = k.inflight().enter(&[42]);
        k.inodes().invalidate(42);
        assert_eq!(
            rec.wait_for(1, Duration::from_secs(5)),
            vec!["undelivered 42"]
        );
        assert_eq!(
            sub.wait_for(1, Duration::from_secs(5)),
            vec!["undelivered 1"],
            "the subtree view's numbering"
        );
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(rec.got().len(), 1, "once");
        assert_eq!(k.stats().sent.load(Ordering::Relaxed), 0);
    }

    /// A sink that panics ends the thread: everything queued after stays
    /// pending for good, so no open keeps pages of a file changed since.
    #[test]
    fn a_panicking_sink_leaves_the_counter_up() {
        struct Panics;
        impl FrontendEvents for Panics {
            fn invalidate(&self, _: &[Invalidation]) {
                panic!("a sink that fails (expected by the test)");
            }
        }
        let k = KernelInvalidator::start_with(DEFER_MAX);
        k.register(1, Arc::new(Panics), ROOT_INO);
        let inflight = k.inflight();
        k.inodes().invalidate(7);
        assert!(!k.wait_idle(Duration::from_secs(10)));
        assert!(inflight.data_pending(7));
        assert!(
            inflight.data_pending(8),
            "the thread is gone: nothing is delivered"
        );
    }

    /// Plan 42 §5.1.5 (Q3): a commit through one view is told to every
    /// other view, not to the committing one; merged with a plain
    /// notification for the same file it reaches every view.
    #[test]
    fn a_commit_is_told_to_every_view_but_the_committing_one() {
        let (k, rec) = started(DEFER_MAX);
        let other = Recorder::default();
        k.register(2, Arc::new(other.clone()), ROOT_INO);
        k.inflight().invalidate_others(1, 7);
        assert_eq!(
            other.wait_for(1, Duration::from_secs(5)),
            vec!["inode 7 data=true"]
        );
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert!(
            rec.got().is_empty(),
            "the committing view holds what it wrote"
        );
        // Held back, then merged with one for every view.
        let guard = k.inflight().enter(&[7]);
        k.inflight().invalidate_others(1, 7);
        k.inodes().invalidate(7);
        drop(guard);
        assert_eq!(
            rec.wait_for(1, Duration::from_secs(5)),
            vec!["inode 7 data=true"]
        );
        assert_eq!(other.wait_for(2, Duration::from_secs(5)).len(), 2);
        assert_eq!(k.stats().other_views.load(Ordering::Relaxed), 2);
    }

    /// Plan 42 §5.1.5: what a stranding pass restored becomes the
    /// notifications a foreign apply of the same rows would have produced.
    #[test]
    fn rolled_back_rows_invalidate_what_they_touched() {
        use constellation_meta::RolledBack;
        let got = rollback_invalidations(&[
            RolledBack::Inode(9),
            RolledBack::Dentry {
                parent: 5,
                name: "m1".into(),
            },
        ]);
        assert_eq!(
            got,
            vec![
                Inval::Entry {
                    parent: 5,
                    name: "m1".into()
                },
                Inval::Inode { ino: 5, data: true },
                Inval::Inode { ino: 9, data: true },
            ]
        );
        let (k, rec) = started(DEFER_MAX);
        (k.rollback_hook(HashSet::new))(&[RolledBack::Inode(9)]);
        assert_eq!(
            rec.wait_for(1, Duration::from_secs(5)),
            vec!["inode 9 data=true"]
        );
    }

    /// The namespace was replaced: the pages of the open files are dropped, each
    /// once its requests are answered, and those of all others are suspect. No
    /// open keeps a page before the frontends know. The caller waits for nothing.
    #[test]
    fn a_replaced_namespace_drops_open_files_and_suspects_all() {
        let k = KernelInvalidator::start_with(Duration::from_secs(60));
        let rec = Recorder::blocking();
        k.register(1, Arc::new(rec.clone()), ROOT_INO);
        let inflight = k.inflight();
        let reading = inflight.enter(&[8]);
        let hook = k.rollback_hook(|| HashSet::from([7, 8]));
        hook(&[constellation_meta::RolledBack::Everything]);
        assert!(inflight.data_pending(9), "a file nobody named");
        rec.release();
        let told = rec.wait_for(2, Duration::from_secs(5));
        assert_eq!(told, ["all suspect", "inode 7 data=true"]);
        assert!(inflight.data_pending(8), "a read is in flight");
        drop(reading);
        let told = rec.wait_for(3, Duration::from_secs(5));
        assert_eq!(told[2..], ["inode 8 data=true"]);
        assert!(k.wait_idle(Duration::from_secs(5)));
        assert!(!inflight.data_pending(9));
    }

    /// Without an invalidator nothing reaches a kernel: every inode counts
    /// as pending (no open may keep pages), and the uncommitted-session
    /// event is a no-op.
    #[test]
    fn a_disabled_registry_reports_everything_pending() {
        let inflight = InFlight::disabled();
        assert!(!inflight.enabled());
        assert!(inflight.data_pending(7));
        inflight.invalidate_uncommitted(7);
        inflight.invalidate_others(1, 7);
    }

    #[test]
    fn a_disabled_registry_counts_nothing() {
        let inflight = InFlight::disabled();
        let g = inflight.enter(&[7, 8]);
        assert_eq!(inflight.count(7), 0);
        drop(g);
    }

    /// ADR-92: a sink whose `launder` answers what it is told (and may
    /// block, as a kernel walk waiting for the daemon does).
    struct Launderer {
        answer: Laundered,
        calls: std::sync::atomic::AtomicUsize,
        block: Arc<(StdMutex<bool>, Condvar)>,
    }

    impl Launderer {
        fn new(answer: Laundered, blocked: bool) -> Arc<Self> {
            Arc::new(Self {
                answer,
                calls: Default::default(),
                block: Arc::new((StdMutex::new(blocked), Condvar::new())),
            })
        }

        fn release(&self) {
            *self.block.0.lock().unwrap() = false;
            self.block.1.notify_all();
        }
    }

    impl FrontendEvents for Launderer {
        fn invalidate(&self, _batch: &[Invalidation]) {}

        fn launder(&self, _ino: Ino, _purpose: LaunderPurpose) -> Laundered {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let mut blocked = self.block.0.lock().unwrap();
            while *blocked {
                blocked = self.block.1.wait(blocked).unwrap();
            }
            self.answer
        }
    }

    #[test]
    fn a_launder_is_the_worst_answer_over_the_views_and_delivered_when_none_can_hold_pages() {
        let k = KernelInvalidator::start_with(Duration::from_secs(5));
        let inodes = k.inodes();
        assert_eq!(
            inodes.launder_and_wait(7, LaunderPurpose::Release),
            Laundered::Delivered,
            "no view registered: no kernel holds pages"
        );
        k.register(1, Launderer::new(Laundered::Clean, false), ROOT_INO);
        assert_eq!(
            inodes.launder_and_wait(7, LaunderPurpose::Release),
            Laundered::Clean
        );
        k.register(2, Launderer::new(Laundered::Delivered, false), ROOT_INO);
        assert_eq!(
            inodes.launder_and_wait(7, LaunderPurpose::Release),
            Laundered::Delivered
        );
        let never = Launderer::new(Laundered::NotDelivered, false);
        k.register(3, never.clone(), ROOT_INO);
        assert_eq!(
            inodes.launder_and_wait(7, LaunderPurpose::Clear),
            Laundered::NotDelivered
        );
        assert_eq!(never.calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_launder_held_back_for_a_request_in_flight_is_not_delivered_past_the_bound() {
        let k = KernelInvalidator::start_with(Duration::from_millis(100));
        let sink = Launderer::new(Laundered::Delivered, false);
        k.register(1, sink.clone(), ROOT_INO);
        let inflight = k.inflight();
        let guard = inflight.enter(&[7]);
        let began = Instant::now();
        assert_eq!(
            k.inodes().launder_and_wait(7, LaunderPurpose::Release),
            Laundered::NotDelivered
        );
        assert!(
            began.elapsed() < Duration::from_millis(900),
            "the bound, not the wait"
        );
        assert_eq!(sink.calls.load(Ordering::SeqCst), 0, "never written");
        drop(guard);
        assert_eq!(
            k.inodes().launder_and_wait(7, LaunderPurpose::Release),
            Laundered::Delivered,
            "nothing in flight: written"
        );
    }

    fn grant(seq: u64) -> GrantId {
        GrantId { node: 1, seq }
    }

    /// ADR-116: the requests under one grant share one launder, those under the
    /// next one another, after it. A file whose pages the kernel does not let go
    /// keeps no thread but one from the other files, however many ask for it,
    /// and the watchdog sees it.
    #[test]
    fn the_locks_of_a_grant_share_one_launder_and_leave_the_other_files_theirs() {
        /// Files below 100 are stuck.
        struct Stuck {
            calls: StdMutex<Vec<Ino>>,
            block: StdMutex<bool>,
            changed: Condvar,
        }
        impl FrontendEvents for Stuck {
            fn invalidate(&self, _batch: &[Invalidation]) {}
            fn launder(&self, ino: Ino, _purpose: LaunderPurpose) -> Laundered {
                self.calls.lock().unwrap().push(ino);
                let mut block = self.block.lock().unwrap();
                while ino < 100 && *block {
                    block = self.changed.wait(block).unwrap();
                }
                Laundered::Delivered
            }
        }
        let k = KernelInvalidator::start_with(Duration::from_millis(50));
        let sink = Arc::new(Stuck {
            calls: Default::default(),
            block: StdMutex::new(true),
            changed: Condvar::new(),
        });
        k.register(1, sink.clone(), ROOT_INO);
        let ask = |seq, since| {
            let inodes = k.inodes();
            std::thread::spawn(move || inodes.drop_pages_for_lock(7, grant(seq), since, &|| true))
        };
        let mut requests = vec![ask(1, 0)];
        while k.stalled_for().is_none() {
            std::thread::yield_now();
        }
        // Under its grant, under its grant after a quarantine was set, and under
        // the next grant.
        for _ in 0..13 {
            requests.extend([ask(1, 0), ask(1, 5), ask(2, 5)]);
        }
        let asked = || -> usize {
            let st = k.shared.state.lock().unwrap();
            st.lock_waits.iter().map(|w| w.requests.len()).sum()
        };
        while asked() < requests.len() {
            std::thread::yield_now();
        }
        for ino in 100..140 {
            let answer = k.inodes().drop_pages_for_lock(ino, grant(1), 0, &|| true);
            assert_eq!(answer, Laundered::Delivered);
        }
        let of_the_file = || {
            let calls = sink.calls.lock().unwrap();
            calls.iter().filter(|ino| **ino == 7).count()
        };
        assert_eq!(of_the_file(), 1, "one at a time");
        let (_, what) = k.stalled_for().expect("in the kernel");
        assert_eq!(what.gate(), Some(7));
        *sink.block.lock().unwrap() = false;
        sink.changed.notify_all();
        for request in requests {
            assert_eq!(request.join().unwrap(), Laundered::Delivered);
        }
        assert_eq!(of_the_file(), 3, "one for each of these");
    }

    /// ADR-116: a frontend that panics does not keep the file's next lock.
    #[test]
    fn a_locks_launder_that_panics_is_over() {
        struct Panics(AtomicBool);
        impl FrontendEvents for Panics {
            fn invalidate(&self, _batch: &[Invalidation]) {}
            fn launder(&self, _ino: Ino, _purpose: LaunderPurpose) -> Laundered {
                assert!(self.0.swap(true, Ordering::SeqCst), "(the test's)");
                Laundered::Delivered
            }
        }
        let k = KernelInvalidator::start_with(Duration::from_millis(50));
        k.register(1, Arc::new(Panics(AtomicBool::new(false))), ROOT_INO);
        let end = Instant::now() + Duration::from_secs(10);
        let ask = || {
            let go_on = || Instant::now() < end;
            k.inodes().drop_pages_for_lock(7, grant(1), 0, &go_on)
        };
        assert_eq!(ask(), Laundered::NotDelivered);
        assert_eq!(ask(), Laundered::Delivered);
        assert!(Instant::now() < end);
    }

    /// ADR-116: a lock's launder waits, past the bound of the others, for the
    /// requests that began before it, and not for a later one.
    #[test]
    fn a_locks_launder_waits_for_the_older_requests_only() {
        let k = KernelInvalidator::start_with(Duration::from_millis(50));
        let sink = Launderer::new(Laundered::Delivered, false);
        k.register(1, sink.clone(), ROOT_INO);
        let inflight = k.inflight();
        let older = [inflight.enter(&[7]), inflight.enter(&[7, 8])];
        let (tx, rx) = mpsc::channel();
        let inodes = k.inodes();
        std::thread::spawn(move || tx.send(inodes.drop_pages_for_lock(7, grant(1), 0, &|| true)));
        while k.shared.state.lock().unwrap().lock_waits.is_empty() {
            std::thread::yield_now();
        }
        // (One later request ends before the older ones, one never does.)
        let _later = inflight.enter(&[7]);
        drop([inflight.enter(&[7]), inflight.enter(&[7])]);
        for guard in older {
            assert!(rx.recv_timeout(Duration::from_millis(300)).is_err());
            assert_eq!(sink.calls.load(Ordering::SeqCst), 0);
            drop(guard);
        }
        let answer = rx.recv_timeout(Duration::from_secs(10));
        assert_eq!(answer, Ok(Laundered::Delivered));
        assert!(k.shared.state.lock().unwrap().lock_waits.is_empty());
    }

    /// ADR-116: nobody waits for it any more: it is not written.
    #[test]
    fn a_locks_launder_whose_request_gave_up_is_not_written() {
        let k = KernelInvalidator::start_with(Duration::from_millis(50));
        let sink = Launderer::new(Laundered::Delivered, false);
        k.register(1, sink.clone(), ROOT_INO);
        let read = k.inflight().enter(&[7]);
        let answer = k.inodes().drop_pages_for_lock(7, grant(1), 0, &|| false);
        assert_eq!(answer, Laundered::NotDelivered);
        drop(read);
        assert!(k.wait_idle(Duration::from_secs(10)));
        assert_eq!(sink.calls.load(Ordering::SeqCst), 0);
    }

    /// The wait gives up after `INVAL_WAIT` with no page writeback answered
    /// and nothing in flight, and goes on while writebacks keep coming (the
    /// kernel's walk is then making progress through the daemon). Real
    /// time: `INVAL_WAIT` is a second.
    #[test]
    fn a_launder_waits_while_page_writebacks_are_answered_and_gives_up_without() {
        let k = KernelInvalidator::start_with(Duration::from_secs(5));
        let sink = Launderer::new(Laundered::Delivered, true);
        k.register(1, sink.clone(), ROOT_INO);
        let began = Instant::now();
        assert_eq!(
            k.inodes().launder_and_wait(7, LaunderPurpose::Release),
            Laundered::NotDelivered,
            "the walk is stuck in the kernel and nothing moves"
        );
        assert!(began.elapsed() >= crate::locks::INVAL_WAIT);
        sink.release();
        // Progress: a writeback answered every 300 ms for two seconds, then
        // the kernel's walk ends.
        let sink2 = Launderer::new(Laundered::Delivered, true);
        k.register(2, sink2.clone(), ROOT_INO);
        // The first sink is still registered and answers at once now.
        let inflight = k.inflight();
        let helper = {
            let sink2 = sink2.clone();
            std::thread::spawn(move || {
                for _ in 0..7 {
                    std::thread::sleep(Duration::from_millis(300));
                    drop(inflight.enter_page_writeback(7));
                }
                sink2.release();
            })
        };
        let began = Instant::now();
        assert_eq!(
            k.inodes().launder_and_wait(7, LaunderPurpose::Release),
            Laundered::Delivered
        );
        assert!(
            began.elapsed() > crate::locks::INVAL_WAIT,
            "it waited past a second because writebacks kept being answered"
        );
        helper.join().unwrap();
    }

    /// ADR-92: the launder phase is the node's: every view's `InFlight` sees
    /// it, for the file only, until the guard drops.
    #[test]
    fn a_launder_phase_is_seen_by_every_view_for_its_file_only() {
        let k = KernelInvalidator::start_with(Duration::from_secs(5));
        let (v1, v2) = (k.inflight(), k.inflight());
        assert!(!v1.in_launder_phase(7));
        let guard = k.inodes().launder_phase(7);
        assert!(v1.in_launder_phase(7) && v2.in_launder_phase(7));
        assert!(!v2.in_launder_phase(8));
        let second = k.inodes().launder_phase(7);
        drop(guard);
        assert!(
            v2.in_launder_phase(7),
            "another release of the file is still on"
        );
        drop(second);
        assert!(!v1.in_launder_phase(7) && !v2.in_launder_phase(7));
    }

    /// ADR-92 (M1): only a page writeback counts as the walk's own in-flight
    /// op, and it gets one more wait, not an endless one: a launder with an
    /// ordinary op of its file in flight and nothing moving gives up.
    #[test]
    fn a_launder_does_not_wait_for_an_ordinary_op_of_its_file() {
        let k = KernelInvalidator::start_with(Duration::from_secs(5));
        let sink = Launderer::new(Laundered::Delivered, true);
        k.register(1, sink.clone(), ROOT_INO);
        let inflight = k.inflight();
        let began = Instant::now();
        let ordinary = inflight.enter(&[7]);
        assert_eq!(
            k.inodes().launder_and_wait(7, LaunderPurpose::Release),
            Laundered::NotDelivered
        );
        // The sink was sent it at once (nothing in flight at the time of the
        // decision is not the case here: it is held back, never written).
        drop(ordinary);
        assert!(began.elapsed() < Duration::from_secs(4));
        sink.release();
    }
}
