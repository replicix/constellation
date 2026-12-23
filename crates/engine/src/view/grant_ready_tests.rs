//! ADR-116: a cluster lock is given only once this node's copy of the file is
//! current: the replica is at the grant's position and the kernel has dropped
//! the file's pages. The kernel here is a sink that keeps an old page until an
//! invalidation reaches it, and the core a thread that grants at once.
use crate::kernel_inval::KernelInvalidator;
use crate::locks::ClusterLocks;
use crate::sync::SyncRequest;
use constellation_authority::LockAnswer;
use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::Ino;
use constellation_meta::locks::{GrantId, HeldGrant, LocalLock};
use constellation_meta::{Meta, Position, TouchSet};
use constellation_types::Code;
use constellation_vfs::{CancelToken, FrontendEvents, Invalidation, LaunderPurpose, Laundered};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const FILE: Ino = 7;

#[derive(Clone, Copy, PartialEq)]
enum Reach {
    /// Notifications reach the kernel.
    Yes,
    /// They are stuck in the kernel.
    Stuck,
    /// They are not delivered (the gate is closed for a handover).
    No,
}

/// A kernel that has an old page of the file.
struct Kernel {
    reach: Mutex<Reach>,
    changed: Condvar,
    old_page: AtomicBool,
    drops: AtomicU64,
}

impl Kernel {
    fn set(&self, reach: Reach) {
        *self.reach.lock().unwrap() = reach;
        self.changed.notify_all();
    }

    fn drop_pages(&self) -> bool {
        let mut reach = self.reach.lock().unwrap();
        while *reach == Reach::Stuck {
            reach = self.changed.wait(reach).unwrap();
        }
        if *reach == Reach::No {
            return false;
        }
        self.old_page.store(false, SeqCst);
        self.drops.fetch_add(1, SeqCst);
        true
    }

    /// What a program reads: the page, or this node's replica.
    fn read(&self) -> &'static str {
        if self.old_page.load(SeqCst) {
            "old"
        } else {
            "new"
        }
    }
}

impl FrontendEvents for Kernel {
    fn invalidate(&self, batch: &[Invalidation]) {
        for inv in batch {
            if matches!(inv, Invalidation::Data { .. }) {
                self.drop_pages();
            }
        }
    }

    fn launder(&self, _ino: Ino, _purpose: LaunderPurpose) -> Laundered {
        if self.drop_pages() {
            Laundered::Delivered
        } else {
            Laundered::NotDelivered
        }
    }
}

/// What the core does with the next grants.
struct Core {
    position: Mutex<Position>,
    /// It comes in recalled: another node waits for it.
    recalled: AtomicBool,
    /// Grants are installed; their answers wait for this.
    answers: AtomicBool,
    grants: AtomicU64,
    idles: AtomicU64,
}

struct Env {
    meta: Arc<Meta>,
    locks: Arc<ClusterLocks>,
    kernel: Arc<Kernel>,
    core: Arc<Core>,
    inval: KernelInvalidator,
}

fn env() -> Env {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.session().set_budget_ms(200);
    let kernel = Arc::new(Kernel {
        reach: Mutex::new(Reach::Yes),
        changed: Condvar::new(),
        old_page: AtomicBool::new(true),
        drops: AtomicU64::new(0),
    });
    let inval = KernelInvalidator::start_with(Duration::from_millis(200));
    inval.register(1, kernel.clone(), ROOT_INO);
    let core = Arc::new(Core {
        position: Mutex::new(Position::ZERO),
        recalled: AtomicBool::new(false),
        answers: AtomicBool::new(true),
        grants: AtomicU64::new(0),
        idles: AtomicU64::new(0),
    });
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (meta2, core2) = (meta.clone(), core.clone());
    std::thread::spawn(move || {
        while let Some(req) = rx.blocking_recv() {
            match req {
                SyncRequest::Lock {
                    ino, mode, reply, ..
                } => {
                    let position = *core2.position.lock().unwrap();
                    let now = crate::locks::now().honour;
                    let seq = core2.grants.fetch_add(1, SeqCst) + 1;
                    meta2.locks().install_held(
                        ino,
                        HeldGrant {
                            id: GrantId { node: 9, seq },
                            mode,
                            until: now.plus(60_000),
                            renew_at: now.plus(30_000),
                            owner: 9,
                            recalled: core2.recalled.load(SeqCst),
                            position,
                            renewing: None,
                            releasing: false,
                            first_use: false,
                            idle_since: None,
                            installed: now,
                            lapsing: None,
                            written: false,
                            route: None,
                            turns: 0,
                            laundered: None,
                            relaunders: 0,
                        },
                    );
                    while !core2.answers.load(SeqCst) {
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    let _ = reply.send(LockAnswer::Granted { position });
                }
                SyncRequest::LockIdle { ino } => {
                    // (The release, without its flush.)
                    if let Some(h) = meta2.locks().held(ino) {
                        assert!(meta2.locks().drop_held(ino, h.id));
                    }
                    core2.idles.fetch_add(1, SeqCst);
                }
                _ => {}
            }
        }
    });
    let locks = Arc::new(ClusterLocks {
        meta: meta.clone(),
        tx,
        inval: Some(inval.inodes()),
        lineage: Default::default(),
        owner_wait_max: Duration::from_secs(50),
        poll_hint: Duration::from_millis(50),
        waits: Default::default(),
        orphans: Default::default(),
        kq: Default::default(),
    });
    Env {
        meta,
        locks,
        kernel,
        core,
        inval,
    }
}

/// `flock` (the whole file) or `fcntl` (a range).
fn lock_of(owner: u64, write: bool, whole: bool) -> LocalLock {
    LocalLock {
        owner,
        pid: 0,
        pid_start: 0,
        write,
        start: if whole { 0 } else { 10 },
        end: if whole { u64::MAX } else { 19 },
    }
}

impl Env {
    /// Take a lock on a thread of its own, and read the file under it.
    fn locked_read(
        &self,
        lock: LocalLock,
        sleep: bool,
        cancel: Option<CancelToken>,
    ) -> mpsc::Receiver<Result<&'static str, Code>> {
        let (tx, rx) = mpsc::channel();
        let (locks, kernel) = (self.locks.clone(), self.kernel.clone());
        std::thread::spawn(move || {
            let taken = locks.lock_here(FILE, lock, sleep, cancel.as_ref(), None);
            let _ = tx.send(taken.map(|()| kernel.read()));
        });
        rx
    }

    fn wait_for_grant(&self) {
        let end = Instant::now() + Duration::from_secs(10);
        while self.meta.locks().held(FILE).is_none() {
            assert!(Instant::now() < end, "no grant");
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

const SOON: Duration = Duration::from_secs(10);

/// Another process of the node asks between the grant's arrival and the end of
/// the first one's invalidation.
#[test]
fn a_second_process_does_not_read_old_pages_under_the_first_ones_grant() {
    for whole in [true, false] {
        let e = env();
        e.core.answers.store(false, SeqCst);
        let first = e.locked_read(lock_of(1, false, whole), true, None);
        e.wait_for_grant();
        let second = e.locked_read(lock_of(2, false, whole), true, None);
        assert_eq!(second.recv_timeout(SOON).unwrap(), Ok("new"));
        e.core.answers.store(true, SeqCst);
        assert_eq!(first.recv_timeout(SOON).unwrap(), Ok("new"));
        assert_eq!(e.core.grants.load(SeqCst), 1);
    }
}

/// The request that the grant came for was interrupted: the grant stays, and
/// two processes find it.
#[test]
fn an_interrupted_requests_grant_gives_no_lock_over_old_pages() {
    let e = env();
    e.core.answers.store(false, SeqCst);
    let cancel = CancelToken::new();
    let ended = e.locked_read(lock_of(1, false, true), true, Some(cancel.clone()));
    e.wait_for_grant();
    cancel.cancel();
    assert_eq!(ended.recv_timeout(SOON).unwrap(), Err(Code::Intr));
    e.kernel.set(Reach::Stuck);
    e.core.answers.store(true, SeqCst);
    let readers = [2, 3].map(|owner| e.locked_read(lock_of(owner, false, true), true, None));
    std::thread::sleep(Duration::from_millis(300));
    e.kernel.set(Reach::Yes);
    for reader in readers {
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    }
}

/// The kernel takes longer than a second to drop the pages.
#[test]
fn a_lock_waits_until_the_kernel_has_dropped_the_pages() {
    for whole in [true, false] {
        let e = env();
        e.kernel.set(Reach::Stuck);
        let reader = e.locked_read(lock_of(1, true, whole), true, None);
        let early = reader.recv_timeout(Duration::from_millis(1_500));
        assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
        e.kernel.set(Reach::Yes);
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    }
}

/// Shared, then exclusive: the second grant is another one.
#[test]
fn an_upgrade_waits_for_the_pages_too() {
    let e = env();
    let reader = e.locked_read(lock_of(1, false, true), true, None);
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    e.kernel.old_page.store(true, SeqCst);
    e.kernel.set(Reach::Stuck);
    let writer = e.locked_read(lock_of(1, true, true), true, None);
    let early = writer.recv_timeout(Duration::from_millis(1_500));
    assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
    e.kernel.set(Reach::Yes);
    assert_eq!(writer.recv_timeout(SOON).unwrap(), Ok("new"));
    assert_eq!(e.core.grants.load(SeqCst), 2);
}

/// Not delivered for longer than the request waits: `ENOLCK`, `EAGAIN` for a
/// non-blocking one. No lock is left, the grant another node waits for goes
/// back at once, and the next request takes the lock once the kernel hears.
#[test]
fn a_lock_is_refused_when_the_pages_cannot_be_dropped() {
    for (sleep, code) in [(true, Code::NoLock), (false, Code::Again)] {
        let e = env();
        e.kernel.set(Reach::No);
        e.core.recalled.store(true, SeqCst);
        let reader = e.locked_read(lock_of(1, true, true), sleep, None);
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Err(code));
        assert!(e.meta.locks().local_idle(FILE));
        let end = Instant::now() + SOON;
        while e.core.idles.load(SeqCst) == 0 {
            assert!(Instant::now() < end, "the grant was not given back");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(e.meta.locks().stats().grants_not_ready, 1);
        e.kernel.set(Reach::Yes);
        e.core.recalled.store(false, SeqCst);
        let reader = e.locked_read(lock_of(2, true, true), sleep, None);
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    }
}

/// A grant that a refused request leaves, not recalled, gives no lock over old
/// pages either.
#[test]
fn a_refused_requests_grant_gives_no_lock_over_old_pages() {
    let e = env();
    e.kernel.set(Reach::No);
    let reader = e.locked_read(lock_of(1, true, true), false, None);
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Err(Code::Again));
    let reader = e.locked_read(lock_of(2, true, true), false, None);
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Err(Code::Again));
    e.kernel.set(Reach::Yes);
    let reader = e.locked_read(lock_of(3, true, true), false, None);
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    assert_eq!(e.core.grants.load(SeqCst), 1, "the same grant");
}

/// This node's replica has not reached what the previous holder wrote.
#[test]
fn a_lock_waits_until_the_replica_is_at_the_grants_position() {
    let e = env();
    *e.core.position.lock().unwrap() = Position {
        seq: 1,
        ..Position::ZERO
    };
    let refused = e.locked_read(lock_of(1, true, true), false, None);
    assert_eq!(refused.recv_timeout(SOON).unwrap(), Err(Code::Again));
    let reader = e.locked_read(lock_of(2, true, true), true, None);
    let early = reader.recv_timeout(Duration::from_millis(600));
    assert_eq!(early, Err(mpsc::RecvTimeoutError::Timeout));
    e.meta
        .apply_segment(1, 1, &[], &TouchSet::default())
        .unwrap();
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    let refused = {
        *e.core.position.lock().unwrap() = Position {
            seq: 99,
            ..Position::ZERO
        };
        let lock = lock_of(3, true, true);
        let (tx, rx) = mpsc::channel();
        let locks = e.locks.clone();
        std::thread::spawn(move || tx.send(locks.lock_here(FILE + 1, lock, true, None, None)));
        rx.recv_timeout(SOON).unwrap()
    };
    assert_eq!(refused, Err(Code::NoLock));
}

/// A signal ends both waits at once.
#[test]
fn a_signal_ends_the_wait_for_a_grant_to_become_ready() {
    for behind in [false, true] {
        let e = env();
        if behind {
            *e.core.position.lock().unwrap() = Position {
                seq: 99,
                ..Position::ZERO
            };
        } else {
            e.kernel.set(Reach::Stuck);
        }
        let cancel = CancelToken::new();
        let ended = e.locked_read(lock_of(1, true, true), true, Some(cancel.clone()));
        e.wait_for_grant();
        std::thread::sleep(Duration::from_millis(200));
        cancel.cancel();
        let ended = ended.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(ended, Err(Code::Intr));
        e.kernel.set(Reach::Yes);
    }
}

/// Reads of the file that overlap for ever do not keep the lock from it: only
/// those that began before the request are waited for.
#[test]
fn overlapping_reads_do_not_hold_a_lock_back() {
    // (A read is longer than a request may wait on the thread that serves it.)
    for (pooled, read_ms) in [(false, 20), (true, 200)] {
        let e = env();
        let inflight = e.inval.inflight();
        let mut read = inflight.enter(&[FILE]);
        let reader = if pooled {
            let (tx, rx) = mpsc::channel();
            let kernel = e.kernel.clone();
            let done = move |taken: Result<(), Code>| {
                let _ = tx.send(taken.map(|()| kernel.read()));
            };
            let (lock, now) = (lock_of(1, true, true), Instant::now());
            e.locks
                .lock_nb_deferred(FILE, lock, Duration::ZERO, now, None, done);
            rx
        } else {
            e.locked_read(lock_of(1, true, true), true, None)
        };
        let end = Instant::now() + SOON;
        let got = loop {
            // (The next one begins before this one ends.)
            let next = inflight.enter(&[FILE]);
            std::thread::sleep(Duration::from_millis(read_ms));
            drop(std::mem::replace(&mut read, next));
            if let Ok(got) = reader.try_recv() {
                break got;
            }
            assert!(Instant::now() < end, "the lock never came");
        };
        assert_eq!(got, Ok("new"));
    }
}

/// One invalidation for a grant, none for the later locks under it.
#[test]
fn only_the_first_lock_under_a_grant_drops_the_pages() {
    let e = env();
    for owner in 1..5 {
        let lock = lock_of(owner, true, true);
        assert_eq!(e.locks.lock_here(FILE, lock, true, None, None), Ok(()));
        e.locks.unlock(FILE, owner, 0, u64::MAX);
    }
    assert_eq!(e.core.grants.load(SeqCst), 1);
    assert_eq!(e.kernel.drops.load(SeqCst), 1);
}

/// Processes that ask at the same moment under one grant share its
/// invalidation: none drops the pages that another one reads under its lock.
#[test]
fn locks_asked_for_together_drop_the_pages_once() {
    let e = env();
    e.kernel.set(Reach::Stuck);
    let ask = |owner| e.locked_read(lock_of(owner, false, true), true, None);
    let mut readers = vec![ask(1)];
    // (This core grants anew for every request that finds no grant.)
    e.wait_for_grant();
    readers.extend((2..=20).map(ask));
    std::thread::sleep(Duration::from_millis(500));
    e.kernel.set(Reach::Yes);
    for reader in readers {
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    }
    assert_eq!(e.core.grants.load(SeqCst), 1);
    assert_eq!(e.kernel.drops.load(SeqCst), 1);
}

/// A mount that comes after the first lock under the grant (one of two that are
/// handed over) has old pages of its own.
#[test]
fn a_lock_through_a_mount_that_came_later_waits_for_its_pages() {
    let e = env();
    let first = e.locked_read(lock_of(1, false, true), true, None);
    assert_eq!(first.recv_timeout(SOON).unwrap(), Ok("new"));
    let later = Arc::new(Kernel {
        reach: Mutex::new(Reach::No),
        changed: Condvar::new(),
        old_page: AtomicBool::new(true),
        drops: AtomicU64::new(0),
    });
    e.inval.register(2, later.clone(), ROOT_INO);
    e.meta.locks().view_added();
    let refused = e.locked_read(lock_of(2, false, true), false, None);
    assert_eq!(refused.recv_timeout(SOON).unwrap(), Err(Code::Again));
    later.set(Reach::Yes);
    let second = e.locked_read(lock_of(2, false, true), true, None);
    assert_eq!(second.recv_timeout(SOON).unwrap(), Ok("new"));
    assert_eq!(later.read(), "new");
    assert_eq!(e.core.grants.load(SeqCst), 1);
}

/// Another node wants the lock while this one waits for the kernel: the grant
/// goes back, and the request asks for the next one instead of waiting on.
#[test]
fn a_request_whose_grant_was_given_back_asks_for_another() {
    for behind in [false, true] {
        let e = env();
        if behind {
            *e.core.position.lock().unwrap() = Position {
                seq: 1,
                ..Position::ZERO
            };
        } else {
            e.kernel.set(Reach::Stuck);
        }
        let reader = e.locked_read(lock_of(1, true, true), true, None);
        e.wait_for_grant();
        let held = e.meta.locks().held(FILE).unwrap();
        assert!(e.meta.locks().drop_held(FILE, held.id));
        let end = Instant::now() + Duration::from_secs(2);
        while e.core.grants.load(SeqCst) < 2 {
            assert!(Instant::now() < end, "it waits for a grant that is gone");
            std::thread::sleep(Duration::from_millis(1));
        }
        e.kernel.set(Reach::Yes);
        e.meta
            .apply_segment(1, 1, &[], &TouchSet::default())
            .unwrap();
        assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
    }
}

/// The only thread that answers the frontend's requests asks without blocking,
/// and the kernel's drop needs that thread (a dirty page is written back). The
/// request goes on elsewhere, and the thread is free.
#[test]
fn a_non_blocking_request_leaves_the_thread_that_the_kernel_needs() {
    let e = env();
    e.kernel.set(Reach::Stuck);
    let lock = lock_of(1, true, true);
    let asked = Instant::now();
    let step = e.locks.try_lock_step(FILE, lock, asked, None, None);
    let crate::locks::NbStep::Wait(first) = step else {
        panic!("{step:?}");
    };
    let kept = asked.elapsed();
    assert!(kept < Duration::from_secs(2), "it kept the thread {kept:?}");
    // The thread serves the writeback now.
    e.kernel.set(Reach::Yes);
    let (tx, rx) = mpsc::channel();
    let done = move |taken| {
        let _ = tx.send(taken);
    };
    e.locks
        .lock_nb_deferred(FILE, lock, first, asked, None, done);
    assert_eq!(rx.recv_timeout(SOON).unwrap(), Ok(()));
    assert_eq!(e.kernel.read(), "new");
    assert_eq!(e.core.grants.load(SeqCst), 1);
}

/// Requests that wait for a stuck kernel do not take all the threads that waiting
/// requests share: one for another file is served at once. A blocking one has a
/// thread of its own. They themselves are refused in the end.
#[test]
fn requests_that_wait_for_the_kernel_leave_threads_for_the_others() {
    use crate::locks::{READYING_THREADS, WAIT_POOL_THREADS};
    let e = env();
    e.kernel.set(Reach::Stuck);
    let ask = |ino, owner| {
        let (tx, rx) = mpsc::channel();
        let done = move |taken| {
            let _ = tx.send((Instant::now(), taken));
        };
        let (lock, now) = (lock_of(owner, false, true), Instant::now());
        e.locks
            .lock_nb_deferred(ino, lock, Duration::ZERO, now, None, done);
        rx
    };
    let mut waiting = vec![ask(FILE, 1)];
    e.wait_for_grant();
    waiting.extend((2..=2 * WAIT_POOL_THREADS as u64).map(|owner| ask(FILE, owner)));
    let end = Instant::now() + SOON;
    while e.locks.waits.readying() < READYING_THREADS {
        assert!(Instant::now() < end, "the threads are not at work");
        std::thread::sleep(Duration::from_millis(1));
    }
    std::thread::sleep(Duration::from_millis(100));
    // This one waits for nothing: its grant is ready.
    let other = FILE + 1;
    let grant = HeldGrant {
        id: GrantId { node: 9, seq: 900 },
        ..e.meta.locks().held(FILE).unwrap()
    };
    let views = e.meta.locks().views_added();
    e.meta.locks().install_held(other, grant);
    assert!(e.meta.locks().confirm_ready(other, grant.id, views));
    let (at, taken) = ask(other, 1).recv_timeout(SOON).unwrap();
    assert_eq!(taken, Ok(()));
    let blocking = e
        .locks
        .lock_here(other, lock_of(2, false, true), true, None, None);
    assert_eq!(blocking, Ok(()));
    let first_end = waiting
        .iter()
        .map(|rx| rx.recv_timeout(3 * SOON).unwrap())
        .inspect(|(_, taken)| assert_eq!(*taken, Err(Code::Again)))
        .map(|(at, _)| at)
        .min()
        .unwrap();
    assert!(at < first_end, "it waited for one of them to end");
    e.kernel.set(Reach::Yes);
}

/// Refused, as the frontend cannot let it wait, or as the wait was in vain: the
/// grant goes to the node that waits for it.
#[test]
fn a_refused_non_blocking_request_gives_its_grant_back() {
    for waited in [false, true] {
        let e = env();
        e.kernel.set(Reach::Stuck);
        e.core.recalled.store(true, SeqCst);
        let (lock, asked) = (lock_of(1, true, true), Instant::now());
        let step = e.locks.try_lock_step(FILE, lock, asked, None, None);
        let crate::locks::NbStep::Wait(first) = step else {
            panic!("{step:?}");
        };
        let refused = if waited {
            let (tx, rx) = mpsc::channel();
            let done = move |taken| {
                let _ = tx.send(taken);
            };
            e.locks
                .lock_nb_deferred(FILE, lock, first, asked, None, done);
            rx.recv_timeout(SOON).unwrap()
        } else {
            e.locks.refused_wait(FILE)
        };
        assert_eq!(refused, Err(Code::Again));
        let end = Instant::now() + SOON;
        while e.core.idles.load(SeqCst) == 0 {
            assert!(Instant::now() < end, "the grant was not given back");
            std::thread::sleep(Duration::from_millis(1));
        }
        e.kernel.set(Reach::Yes);
    }
}

/// Only a node that is away has changes that the lock's last holder may have
/// seen: the lock is refused, and `status` names the node and its directory until
/// it is back.
#[test]
fn the_node_that_a_refused_lock_waits_for_is_named() {
    use constellation_meta::{LogRecord, SubtreeKind};
    let e = env();
    let dir = 77;
    let mkdir = |name: &str, ino| LogRecord::Mkdir {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 1,
    };
    let records = [
        mkdir("laptop", dir),
        LogRecord::delegate_one(4, 5, dir, SubtreeKind::Designated),
        // (Another holder, that no lock waits for.)
        mkdir("other", dir + 1),
        LogRecord::delegate_one(6, 7, dir + 1, SubtreeKind::Sticky),
    ];
    e.meta
        .apply_segment(1, 1, &records, &TouchSet::default())
        .unwrap();
    let mut position = Position::ZERO;
    assert!(position.streams.raise(5, 3));
    *e.core.position.lock().unwrap() = position;
    let refused = e.locked_read(lock_of(1, true, true), false, None);
    assert_eq!(refused.recv_timeout(SOON).unwrap(), Err(Code::Again));
    let awaited = || e.meta.awaited_holders(&e.meta.locks().refused_at());
    assert_eq!(awaited(), [(4, vec!["/laptop".to_string()])]);
    e.meta.session().note_stream(5, 3);
    assert_eq!(awaited(), []);
    let reader = e.locked_read(lock_of(1, true, true), false, None);
    assert_eq!(reader.recv_timeout(SOON).unwrap(), Ok("new"));
}
