//! Plan 30 §M14, the owner fence, through the `Vfs` trait against a real
//! [`View`]: a lock owner whose grant lapsed with its `flock` held gets
//! `EIO` from its writes and namespace ops on *other* files (git under
//! one turn lock creates, links and renames everywhere); another process
//! on the node does not; the fence lifts with the owner's unlock.
use super::durable_ack_tests::holder_fs;
use super::*;
use crate::locks::Reissue;
use constellation_authority::HonourMs;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::locks::{Fence, GrantId, HeldGrant, LockMode};
use constellation_vfs::{
    Blocking, Fh, LockKind, LockOwner, LockRange, LockSpec, LockStatus, Name, OpCtx, OpKind,
    OpenOwner, Opened, RenameFlags, Vfs, VfsResult, WriteData,
};

fn code<T: std::fmt::Debug>(r: VfsResult<T>) -> Code {
    r.expect_err("the op should have been fenced").code()
}

struct Fenced {
    fs: View,
    meta: Arc<Meta>,
    _dir: tempfile::TempDir,
    _core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    _locks_core: tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
}

fn fenced_fs() -> Fenced {
    fenced_fs_waiting(std::time::Duration::from_secs(50))
}

/// [`fenced_fs`], whose non-blocking lock requests give up waiting for an
/// owner's grace after `owner_wait_max`.
fn fenced_fs_waiting(owner_wait_max: std::time::Duration) -> Fenced {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    let (mut fs, dir, core) = holder_fs(meta.clone(), false);
    let (tx, locks_core) = tokio::sync::mpsc::unbounded_channel();
    fs.sync.as_mut().unwrap().locks = Some(Arc::new(crate::locks::ClusterLocks {
        meta: meta.clone(),
        tx,
        inval: None,
        lineage: Default::default(),
        owner_wait_max,
        poll_hint: std::time::Duration::from_millis(50),
        waits: Default::default(),
        orphans: Default::default(),
        kq: Default::default(),
    }));
    fs.caps.cluster_locks = true;
    Fenced {
        fs,
        meta,
        _dir: dir,
        _core: core,
        _locks_core: locks_core,
    }
}

const TURN_OWNER: u64 = 0xf10c;

impl Fenced {
    fn create(&self, caller: &Caller, parent: Ino, name: &str) -> VfsResult<(Entry, Opened)> {
        Blocking::run(|r| {
            self.fs.create(
                &OpCtx::new(OpKind::Create, caller),
                parent,
                Name::new(name),
                0o100644,
                OpenFlags::READ | OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
    }

    fn write(&self, cx: &OpCtx<'_>, ino: Ino, fh: Fh) -> VfsResult<u32> {
        Blocking::run(|r| {
            self.fs.write(
                cx,
                ino,
                fh,
                0,
                WriteData::Borrowed(b"object"),
                OpenFlags::WRITE,
                r,
            )
        })
    }

    /// `copy_file_range` of `ino`'s first 6 bytes to its offset 64.
    fn copy(&self, caller: &Caller, ino: Ino, fh: Fh) -> VfsResult<u64> {
        Blocking::run(|r| {
            self.fs.copy_file_range(
                &OpCtx::new(OpKind::CopyFileRange, caller),
                ino,
                fh,
                0,
                ino,
                fh,
                64,
                6,
                constellation_vfs::CopyFlags::empty(),
                r,
            )
        })
    }

    fn rename(&self, caller: &Caller, from: &str, to: &str) -> VfsResult<()> {
        Blocking::run(|r| {
            self.fs.rename(
                &OpCtx::new(OpKind::Rename, caller),
                ROOT_INO,
                Name::new(from),
                ROOT_INO,
                Name::new(to),
                RenameFlags::empty(),
                constellation_vfs::Unit(r),
            )
        })
    }

    fn mkdir(&self, caller: &Caller, name: &str) -> VfsResult<Entry> {
        Blocking::run(|r| {
            self.fs.mkdir(
                &OpCtx::new(OpKind::Mkdir, caller),
                ROOT_INO,
                Name::new(name),
                0o755,
                r,
            )
        })
    }

    fn unlink(&self, caller: &Caller, name: &str) -> VfsResult<()> {
        Blocking::run(|r| {
            self.fs.unlink(
                &OpCtx::new(OpKind::Unlink, caller),
                ROOT_INO,
                Name::new(name),
                r,
            )
        })
    }

    fn open_write(&self, caller: &Caller, ino: Ino) -> VfsResult<Opened> {
        Blocking::run(|r| {
            self.fs.open(
                &OpCtx::new(OpKind::Open, caller),
                ino,
                OpenFlags::WRITE,
                OpenOwner::NONE,
                r,
            )
        })
    }

    fn getattr(&self, caller: &Caller, ino: Ino) -> VfsResult<Attr> {
        Blocking::run(|r| {
            self.fs
                .getattr(&OpCtx::new(OpKind::Getattr, caller), ino, None, r)
        })
    }

    fn unlock(&self, caller: &Caller, ino: Ino) -> VfsResult<()> {
        Blocking::run(|r| {
            self.fs.lock_release(
                &OpCtx::new(OpKind::LockRelease, caller),
                ino,
                Fh(ino),
                LockOwner(TURN_OWNER),
                LockRange {
                    start: 0,
                    end: u64::MAX,
                },
                r,
            )
        })
    }

    /// `pid` holds an exclusive `flock` on `ino` under a grant this node
    /// honours until `until_ms`.
    fn lock(&self, ino: Ino, pid: u32, until: HonourMs) {
        self.lock_under(ino, pid, GrantId { node: 9, seq: 1 }, until);
    }

    /// [`Self::lock`] under the grant `id`.
    fn lock_under(&self, ino: Ino, pid: u32, id: GrantId, until: HonourMs) {
        let t = self.meta.locks();
        let now = crate::locks::now().honour;
        t.install_held(
            ino,
            HeldGrant {
                id,
                mode: LockMode::Exclusive,
                until,
                renew_at: until,
                owner: 9,
                recalled: false,
                position: constellation_meta::Position::ZERO,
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
        // Through the view, as FUSE asks: `pid` is the locking thread.
        Blocking::run(|r| {
            self.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &Caller::new(0, 0, Some(pid))),
                ino,
                Fh(ino),
                LockSpec {
                    owner: LockOwner(TURN_OWNER),
                    range: LockRange {
                        start: 0,
                        end: u64::MAX,
                    },
                    kind: LockKind::Write,
                    pid,
                },
                false,
                r,
            )
        })
        .unwrap();
        assert_eq!(t.local_locks(ino).len(), 1);
    }
}

#[test]
fn a_lapsed_owner_is_fenced_on_every_file_and_others_are_not() {
    let f = fenced_fs();
    let me = std::process::id();
    // The committer: this test process (a thread of it, as FUSE names the
    // caller), and a process it started (git under `flock`) is the same
    // owner as far as the fence goes.
    let committer = Caller::new(0, 0, Some(me));
    let tid = || {
        let link = std::fs::read_link("/proc/thread-self").unwrap();
        link.file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<u32>()
            .unwrap()
    };
    let (tx, rx) = std::sync::mpsc::channel();
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let thread = std::thread::spawn(move || {
        tx.send(tid()).unwrap();
        let _ = done_rx.recv();
    });
    let committer_thread = Caller::new(0, 0, Some(rx.recv().unwrap()));
    // Another process on the node: our parent (not started by us).
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));
    let root = Caller::root();

    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (obj, oo) = f.create(&root, ROOT_INO, "tmp_obj").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(60_000));

    // Under an honoured grant nothing is fenced.
    f.write(&OpCtx::new(OpKind::Write, &committer), obj.attr.ino, oo.fh)
        .unwrap();
    f.mkdir(&committer, "objects").unwrap();

    // The grant is lost (a stall past the ttl: the owner outwaited it).
    let id = f.meta.locks().held(turn.attr.ino).unwrap().id;
    assert!(f.meta.locks().lost(turn.attr.ino, id, crate::locks::now()));

    // The committer's writes and namespace ops on *other* files: EIO.
    assert_eq!(
        code(f.write(&OpCtx::new(OpKind::Write, &committer), obj.attr.ino, oo.fh)),
        Code::Io
    );
    assert_eq!(code(f.create(&committer, ROOT_INO, "new_obj")), Code::Io);
    assert_eq!(code(f.mkdir(&committer, "refs")), Code::Io);
    assert_eq!(code(f.rename(&committer, "tmp_obj", "obj")), Code::Io);
    assert_eq!(code(f.unlink(&committer, "tmp_obj")), Code::Io);
    assert_eq!(code(f.open_write(&committer, obj.attr.ino)), Code::Io);
    assert_eq!(
        code(f.copy(&committer, obj.attr.ino, oo.fh)),
        Code::Io,
        "a copy is a write"
    );
    assert_eq!(
        code(f.create(&committer_thread, ROOT_INO, "x")),
        Code::Io,
        "a thread of the owner's process"
    );
    drop(done_tx);
    thread.join().unwrap();
    // By the kernel's lock owner, whatever the pid says.
    let unknown = Caller::new(0, 0, None);
    assert_eq!(
        code(f.write(
            &OpCtx::new(OpKind::Write, &unknown).with_lock_owner(Some(TURN_OWNER)),
            obj.attr.ino,
            oo.fh
        )),
        Code::Io
    );
    // Lookups and attributes still answer (the failure path must see
    // the tree).
    f.getattr(&committer, obj.attr.ino).unwrap();
    let s = f.meta.locks().stats();
    assert_eq!(s.owners_fenced, 1);
    assert!(s.owner_fenced_ops >= 8, "{s:?}");

    // Another process on the same node is not fenced.
    f.write(&OpCtx::new(OpKind::Write, &other), obj.attr.ino, oo.fh)
        .unwrap();
    assert_eq!(f.copy(&other, obj.attr.ino, oo.fh).unwrap(), 6);
    f.create(&other, ROOT_INO, "theirs").unwrap();
    f.rename(&other, "theirs", "theirs2").unwrap();
    f.write(&OpCtx::new(OpKind::Write, &unknown), obj.attr.ino, oo.fh)
        .unwrap();

    // The owner unlocks: the fence lifts.
    f.unlock(&committer, turn.attr.ino).unwrap();
    f.create(&committer, ROOT_INO, "after").unwrap();
    f.rename(&committer, "tmp_obj", "obj").unwrap();
}

/// A grant that runs out by time (no event at all: the clock passes its
/// end) fences the owner from the first op after it.
#[test]
fn a_grant_that_runs_out_fences_its_owner_without_any_event() {
    let f = fenced_fs();
    let me = std::process::id();
    let committer = Caller::new(0, 0, Some(me));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    f.mkdir(&committer, "a").unwrap();
    // The grant's end passes on this thread's clock (no sleep: a loaded
    // host could stretch a real one past anything the test assumes, and
    // the window is long enough that none can end it before the clock is
    // moved, and ends before the holder's lease, which a minute's move
    // would end too).
    crate::locks::advance_test_clock(21_000);
    assert_eq!(code(f.mkdir(&committer, "b")), Code::Io);
    f.mkdir(&root, "c").unwrap();
    f.unlock(&committer, turn.attr.ino).unwrap();
    f.mkdir(&committer, "b").unwrap();
}

/// The id of the calling thread (FUSE's `req.pid()` for a request it
/// issues).
fn tid() -> u32 {
    let link = std::fs::read_link("/proc/thread-self").unwrap();
    link.file_name().unwrap().to_str().unwrap().parse().unwrap()
}

/// A lock taken by a thread that is not its process's main thread (a
/// Go, Java or Python program; the git harness's committer thread): FUSE
/// names the request by the *thread*, whose id no child's parent pid
/// ever is. The fence still covers the whole process — a sibling thread,
/// and a process it started (git) — and nobody else.
#[test]
fn a_lock_taken_by_a_non_main_thread_fences_its_whole_process_and_children() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (obj, oo) = f.create(&root, ROOT_INO, "obj").unwrap();

    // Two threads that stay alive while the fence is checked.
    let spawn_thread = || {
        let (tx, rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let h = std::thread::spawn(move || {
            tx.send(tid()).unwrap();
            let _ = done_rx.recv();
        });
        (rx.recv().unwrap(), done_tx, h)
    };
    let (locker, locker_done, locker_h) = spawn_thread();
    let (sibling, sibling_done, sibling_h) = spawn_thread();
    assert_ne!(locker, me);
    assert_ne!(sibling, me);
    // A process this process started (git under the committer).
    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let child_pid = child.id();
    // A process this one did not start.
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));

    f.lock(
        turn.attr.ino,
        locker,
        crate::locks::now().honour.plus(60_000),
    );
    let l = f.meta.locks().local_locks(turn.attr.ino)[0];
    assert_eq!(l.pid, me, "the lock names the locker's process");
    assert!(l.pid_start > 0, "and its start time");
    let id = f.meta.locks().held(turn.attr.ino).unwrap().id;
    assert!(f.meta.locks().lost(turn.attr.ino, id, crate::locks::now()));

    for (who, pid) in [
        ("the locking thread", locker),
        ("a sibling thread", sibling),
        ("the main thread", me),
        ("a child process", child_pid),
    ] {
        let caller = Caller::new(0, 0, Some(pid));
        assert_eq!(
            code(f.mkdir(&caller, &format!("d{pid}"))),
            Code::Io,
            "{who} is fenced"
        );
        assert_eq!(
            code(f.write(&OpCtx::new(OpKind::Write, &caller), obj.attr.ino, oo.fh)),
            Code::Io,
            "{who} is fenced"
        );
    }
    f.mkdir(&other, "theirs").unwrap();
    f.write(&OpCtx::new(OpKind::Write, &other), obj.attr.ino, oo.fh)
        .unwrap();

    child.kill().unwrap();
    child.wait().unwrap();
    drop((locker_done, sibling_done));
    locker_h.join().unwrap();
    sibling_h.join().unwrap();
}

/// A fenced pid's verdict is keyed by its process's start time: another
/// process that gets the same pid later (the locker exited while a child
/// still holds the inherited `flock`) is not fenced.
#[test]
fn a_recycled_pid_is_not_taken_for_the_fenced_owner() {
    let f = fenced_fs();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    // A live process with a known pid stands for the recycled one; the
    // lock names its pid with another start time.
    let mut stand_in = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let pid = stand_in.id();
    let (_, real_start) = crate::locks::process_of(pid);
    assert!(real_start > 0);
    f.lock(turn.attr.ino, pid, crate::locks::now().honour.plus(60_000));
    let t = f.meta.locks();
    let mut l = t.local_locks(turn.attr.ino)[0];
    assert_eq!((l.pid, l.pid_start), (pid, real_start));
    // Re-recorded as taken by an earlier process with that pid.
    t.local_release_owner(turn.attr.ino, TURN_OWNER, crate::locks::now());
    l.pid_start = real_start.saturating_sub(1);
    assert_eq!(
        t.local_set(turn.attr.ino, l, crate::locks::now()),
        constellation_meta::locks::LocalOutcome::Done
    );
    let id = t.held(turn.attr.ino).unwrap().id;
    assert!(t.lost(turn.attr.ino, id, crate::locks::now()));
    let caller = Caller::new(0, 0, Some(pid));
    assert_eq!(t.fenced_owners(crate::locks::now()).len(), 1);
    f.mkdir(&caller, "not-fenced").unwrap();
    stand_in.kill().unwrap();
    stand_in.wait().unwrap();
}

/// Plan 39 §3.7 composes with the owner fence: a discard is reported
/// `EIO` once on every description open at the time — a fenced owner's
/// `fsync` reports it with its own `EIO` (not again once the fence
/// lifts), another process's description still gets it at its own
/// `fsync`.
#[test]
fn a_fenced_owners_fsync_reports_a_pending_discard_once() {
    let f = fenced_fs();
    let me = std::process::id();
    let committer = Caller::new(0, 0, Some(me));
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (obj, mine) = f.create(&root, ROOT_INO, "obj").unwrap();
    let theirs = f.open_write(&root, obj.attr.ino).unwrap();
    let fsync = |caller: &Caller, fh: Fh| {
        Blocking::run(|r| {
            f.fs.fsync(
                &OpCtx::new(OpKind::Fsync, caller),
                obj.attr.ino,
                fh,
                constellation_vfs::Durability::Configured,
                r,
            )
        })
        .map_err(|e| e.code())
    };
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(60_000));
    // Data of `obj` was thrown away under an earlier lapse.
    f.meta.locks().note_discard(obj.attr.ino);
    let id = f.meta.locks().held(turn.attr.ino).unwrap().id;
    assert!(f.meta.locks().lost(turn.attr.ino, id, crate::locks::now()));

    assert_eq!(fsync(&committer, mine.fh), Err(Code::Io), "fenced");
    f.unlock(&committer, turn.attr.ino).unwrap();
    assert_eq!(
        fsync(&committer, mine.fh),
        Ok(()),
        "the fenced EIO reported the discard"
    );
    assert_eq!(fsync(&other, theirs.fh), Err(Code::Io), "reported once");
    assert_eq!(fsync(&other, theirs.fh), Ok(()));
}

/// What the documentation tells a program to do whose lock guards something
/// outside the mount: an `fsync` or a write of the lock file before the step
/// that needs the lock. Nothing has to be written for that. Both fail once the
/// lock is lost, and the owner's own next lock call does not say so.
#[test]
fn an_fsync_or_a_write_of_the_lock_file_tells_its_owner_that_the_lock_is_lost() {
    for ran_out in [false, true] {
        let f = fenced_fs();
        let me = std::process::id();
        let owner = Caller::new(0, 0, Some(me));
        let (turn, open) = f.create(&Caller::root(), ROOT_INO, "turn.lock").unwrap();
        let ino = turn.attr.ino;
        let fsync = || {
            Blocking::run(|r| {
                f.fs.fsync(
                    &OpCtx::new(OpKind::Fsync, &owner),
                    ino,
                    open.fh,
                    constellation_vfs::Durability::Configured,
                    r,
                )
            })
            .map_err(|e| e.code())
        };
        let write = || {
            f.write(&OpCtx::new(OpKind::Write, &owner), ino, open.fh)
                .map_err(|e| e.code())
        };
        f.lock(ino, me, crate::locks::now().honour.plus(20_000));
        assert_eq!(fsync(), Ok(()), "the lock is held");

        if ran_out {
            crate::locks::advance_test_clock(21_000);
        } else {
            let id = f.meta.locks().held(ino).unwrap().id;
            assert!(f.meta.locks().lost(ino, id, crate::locks::now()));
        }
        assert_eq!(fsync(), Err(Code::Io), "ran out: {ran_out}");
        assert_eq!(write(), Err(Code::Io), "ran out: {ran_out}");
        assert_eq!(fsync(), Err(Code::Io), "not only once");

        // A new grant: the lock call succeeds, and the owner is still told.
        let id = GrantId { node: 9, seq: 2 };
        f.lock_under(ino, me, id, crate::locks::now().honour.plus(20_000));
        assert_eq!(fsync(), Err(Code::Io), "locked again without an unlock");

        f.unlock(&owner, ino).unwrap();
        f.lock_under(ino, me, id, crate::locks::now().honour.plus(20_000));
        assert_eq!(fsync(), Ok(()), "unlocked and locked again");
        assert_eq!(write(), Ok(6));
    }
}

/// A blocked lock wait ends with `Intr` when its op is cancelled (the
/// FUSE adapter cancels a blocking `setlk` on any signal, as POSIX has
/// `F_SETLKW` return `EINTR`): stress-ng's `lockf`/`lockmix` workers,
/// which wait on each other, otherwise stayed unkillable in the kernel
/// for ever. The cancelled waiter holds nothing; the holder keeps its lock.
#[test]
fn a_cancelled_blocking_lock_wait_answers_intr_and_holds_nothing() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (file, _) = f.create(&root, ROOT_INO, "contended").unwrap();
    let ino = file.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let cancel = constellation_vfs::CancelToken::new();
    let waiter = Caller::new(0, 0, Some(me));
    let wait = |cancel: &constellation_vfs::CancelToken| {
        Blocking::run(|r| {
            f.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &waiter).with_cancel(cancel),
                ino,
                Fh(ino),
                LockSpec {
                    owner: LockOwner(TURN_OWNER + 1),
                    range: LockRange { start: 0, end: 10 },
                    kind: LockKind::Write,
                    pid: me,
                },
                true,
                r,
            )
        })
    };
    let started = std::time::Instant::now();
    let result = std::thread::scope(|s| {
        let waiting = s.spawn(|| wait(&cancel));
        std::thread::sleep(std::time::Duration::from_millis(200));
        assert!(!waiting.is_finished(), "the conflicting lock is held");
        cancel.cancel();
        waiting.join().unwrap()
    });
    assert_eq!(code(result), Code::Intr);
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    let held = f.meta.locks().local_locks(ino);
    assert_eq!(held.len(), 1, "only the holder's lock: {held:?}");
    assert_eq!(held[0].owner, TURN_OWNER);
    // Already cancelled when it would have to wait: `Intr` at once.
    assert_eq!(code(wait(&cancel)), Code::Intr);
    // Released, the next wait is granted.
    f.unlock(&root, ino).unwrap();
    wait(&constellation_vfs::CancelToken::new()).unwrap();
}

/// Every round of one blocking lock call carries how long the application
/// has waited since the call began (`waited_ms`), so that a call that lost
/// a round keeps its place in the owner's queue; the first round carries
/// nothing, and a round that got a grant does not lengthen the back-off of
/// the next (a client that lost the local race to another is not a reason
/// to wait longer than the others).
#[test]
fn every_round_of_a_blocking_lock_call_carries_how_long_it_has_waited() {
    let mut f = fenced_fs();
    let root = Caller::root();
    let (file, _) = f.create(&root, ROOT_INO, "rounds").unwrap();
    let ino = file.attr.ino;
    let (seen, waits) = script_core_waits(
        &mut f,
        ino,
        vec![
            Scripted::WouldBlock,
            Scripted::Wait(40),
            Scripted::WouldBlock,
            Scripted::Grant,
        ],
    );
    let me = std::process::id();
    let waiter = Caller::new(0, 0, Some(me));
    Blocking::run(|r| {
        f.fs.lock_acquire(
            &OpCtx::new(OpKind::LockAcquire, &waiter),
            ino,
            Fh(ino),
            LockSpec {
                owner: LockOwner(TURN_OWNER + 1),
                range: LockRange { start: 0, end: 10 },
                kind: LockKind::Write,
                pid: me,
            },
            true,
            r,
        )
    })
    .unwrap();
    assert_eq!(seen.lock().unwrap().len(), 4);
    let waits = waits.lock().unwrap().clone();
    assert_eq!(
        waits[0], 0,
        "the first round: nothing waited yet: {waits:?}"
    );
    assert!(
        waits.windows(2).all(|w| w[0] <= w[1]) && waits[3] >= 40,
        "each round carries what the call has waited since it began: {waits:?}"
    );
}

/// A core that keeps answering `Granted` for a lock the local tables do
/// not take (`local_set` still says `NeedGrant`) is not spun on: the
/// back-off the rounds build is kept (it was reset by every `Granted`: no
/// pause at all). Eight such rounds pause 10 ms times 2 to 8, 350 ms.
#[test]
fn a_grant_the_local_tables_refuse_keeps_the_back_off() {
    let mut f = fenced_fs();
    let root = Caller::root();
    let (file, _) = f.create(&root, ROOT_INO, "refused").unwrap();
    let ino = file.attr.ino;
    let mut script = vec![Scripted::GrantNothing; 8];
    script.push(Scripted::Grant);
    let seen = script_core(&mut f, ino, script);
    let me = std::process::id();
    let waiter = Caller::new(0, 0, Some(me));
    let started = std::time::Instant::now();
    Blocking::run(|r| {
        f.fs.lock_acquire(
            &OpCtx::new(OpKind::LockAcquire, &waiter),
            ino,
            Fh(ino),
            LockSpec {
                owner: LockOwner(TURN_OWNER + 1),
                range: LockRange { start: 0, end: 10 },
                kind: LockKind::Write,
                pid: me,
            },
            true,
            r,
        )
    })
    .unwrap();
    assert_eq!(seen.lock().unwrap().len(), 9);
    assert!(
        started.elapsed() >= std::time::Duration::from_millis(300),
        "no back-off between rounds that were granted and refused: {:?}",
        started.elapsed()
    );
}

/// A blocked lock wait past its op's deadline answers `TimedOut` and
/// holds nothing, as a cancelled one answers `Intr`; the conformance
/// kit's `cancellation` group asserts the same through `Vfs`
/// (`a_timed_out_wait_leaves_no_waiter_behind`).
#[test]
fn a_blocking_lock_wait_past_its_deadline_answers_timed_out_and_holds_nothing() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (file, _) = f.create(&root, ROOT_INO, "contended").unwrap();
    let ino = file.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let waiter = Caller::new(0, 0, Some(me));
    let wait = |within: std::time::Duration| {
        let started = std::time::Instant::now();
        let result = Blocking::run(|r| {
            f.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &waiter).with_deadline(started + within),
                ino,
                Fh(ino),
                LockSpec {
                    owner: LockOwner(TURN_OWNER + 1),
                    range: LockRange { start: 0, end: 10 },
                    kind: LockKind::Write,
                    pid: me,
                },
                true,
                r,
            )
        });
        (code(result), started.elapsed())
    };
    let (refused, took) = wait(std::time::Duration::from_millis(200));
    assert_eq!(refused, Code::TimedOut);
    assert!(
        took >= std::time::Duration::from_millis(200) && took < std::time::Duration::from_secs(5),
        "ended after {took:?}"
    );
    let held = f.meta.locks().local_locks(ino);
    assert_eq!(held.len(), 1, "only the holder's lock: {held:?}");
    assert_eq!(held[0].owner, TURN_OWNER);
    // Past its deadline already when it would have to wait: at once.
    assert_eq!(wait(std::time::Duration::ZERO).0, Code::TimedOut);
    // Released, the next wait is granted.
    f.unlock(&root, ino).unwrap();
    let granted = Blocking::run(|r| {
        f.fs.lock_acquire(
            &OpCtx::new(OpKind::LockAcquire, &waiter),
            ino,
            Fh(ino),
            LockSpec {
                owner: LockOwner(TURN_OWNER + 1),
                range: LockRange { start: 0, end: 10 },
                kind: LockKind::Write,
                pid: me,
            },
            true,
            r,
        )
    });
    granted.unwrap();
}

/// A deadline ends a blocking lock wait, never a non-blocking request:
/// that one is granted, or refused, or (here) goes on to ask the sequencer
/// — whose channel is closed in this fixture, so it answers `Io`, where a
/// deadline that applied to it would have answered `TimedOut` first.
#[test]
fn a_deadline_times_out_a_blocking_lock_request_and_never_a_non_blocking_one() {
    let f = fenced_fs();
    let root = Caller::root();
    let (file, _) = f.create(&root, ROOT_INO, "ungranted").unwrap();
    let ino = file.attr.ino;
    let (tx, closed) = tokio::sync::mpsc::unbounded_channel();
    drop(closed);
    let locks = Arc::new(crate::locks::ClusterLocks {
        meta: f.meta.clone(),
        tx,
        inval: None,
        lineage: Default::default(),
        owner_wait_max: std::time::Duration::from_secs(50),
        poll_hint: std::time::Duration::from_millis(50),
        waits: Default::default(),
        orphans: Default::default(),
        kq: Default::default(),
    });
    let lock = || constellation_meta::locks::LocalLock {
        owner: TURN_OWNER + 2,
        pid: std::process::id(),
        pid_start: 0,
        write: true,
        start: 0,
        end: 10,
    };
    let past = std::time::Instant::now();
    assert_eq!(
        locks.lock_here(ino, lock(), true, None, Some(past)),
        Err(Code::TimedOut)
    );
    assert_eq!(
        locks.lock_here(ino, lock(), false, None, Some(past)),
        Err(Code::Io)
    );
}

// ---- plan 30 §M14 phase 2: the fencing token ----

/// The owner's mutations carry the grant its lock is under (the token:
/// the grant and the window this node honours it for); another process's
/// carry nothing. While the owner's op is in flight its grant is not
/// released; a mutation it journals keeps the token in its replay row.
#[test]
fn the_lock_owners_mutations_carry_its_grant_and_nobody_elses_do() {
    let f = fenced_fs();
    let me = std::process::id();
    let committer = Caller::new(0, 0, Some(me));
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let until = crate::locks::now().honour.plus(60_000);
    f.lock(turn.attr.ino, me, until);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let grant = GrantId { node: 9, seq: 1 };
    {
        let _scope = locks.tag_scope(Some(me), None, None);
        let tag = crate::locks::current_tag().unwrap();
        // The token: the honour window minted on the wall clock now.
        assert_eq!(tag.0.len(), 1);
        assert_eq!(tag.0[0].grant, grant);
        assert!(
            (tag.0[0].until_ms - crate::locks::now().wall_of_honour(until).0).abs() <= 5,
            "{tag:?}"
        );
        assert_eq!(
            f.meta.locks().release_blocked(grant, crate::locks::now()),
            Some(None),
            "the op is in flight"
        );
    }
    assert_eq!(
        f.meta.locks().release_blocked(grant, crate::locks::now()),
        None
    );
    {
        let _scope = locks.tag_scope(other.pid, None, None);
        assert!(crate::locks::current_tag().unwrap().is_empty());
    }
    // Through the view: the owner's create journals its token.
    f.meta.set_holder_epoch(1);
    f.create(&committer, ROOT_INO, "obj").unwrap();
    // Deposed: the unshipped create is rolled back and queued by rid.
    f.meta.set_holder_epoch(0);
    f.meta.strand_below_epoch(2).unwrap();
    let queued = f.meta.pending_replays().unwrap();
    let obj = queued
        .iter()
        .find(
            |q| matches!(&q.op, constellation_meta::MutateOp::Create { name, .. } if name == "obj"),
        )
        .unwrap_or_else(|| panic!("the create is queued for replay: {queued:?}"));
    assert_eq!(obj.lock_tag.0.len(), 1, "{obj:?}");
    assert_eq!(obj.lock_tag.0[0].grant, grant);
    assert!(f.meta.locks().stats().tagged_ops >= 2);
}

/// The gap phase 1 could not close, on the sequencer itself: the owner's
/// op passes the node-local fence (its token is taken while the grant is
/// honoured), the owner stalls past the grant, then the op reaches the
/// journal — refused there (`EIO`), nothing created.
#[test]
fn an_op_that_passed_the_fence_then_stalled_past_its_grant_is_refused() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    assert_eq!(
        locks.owner_fenced(Some(me), None),
        Fence::Ok,
        "the fence passes"
    );
    let tag = crate::locks::current_tag().unwrap();
    assert_eq!(tag.0.len(), 1);
    // The stall: the grant's window ends before the op executes (on this
    // thread's clock: a real stall could not be told from a loaded host's).
    crate::locks::advance_test_clock(21_000);
    let ino = f.meta.allocate_ino(ROOT_INO).unwrap();
    let r = f.fs.mutate_op(
        ROOT_INO,
        constellation_meta::MutateOp::Create {
            parent: ROOT_INO,
            name: "late".into(),
            ino,
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
    );
    assert_eq!(r, Err(Code::Io));
    assert!(f.meta.lookup(ROOT_INO, "late").unwrap().is_none());
    assert_eq!(f.meta.locks().stats().token_rejections, 1);
}

/// Lock-fence-token review must-fix 2: a token is taken when its op is
/// sent, not when the op began. A close (or any op) that set out under
/// one window and was sent after its holder renewed carries the renewed
/// window, so a continuously renewed holder is not refused because its
/// op was slow; once the grant is no longer honoured here the op keeps
/// its old window and is refused where it lands.
/// Plan 43 C7-H1 (2/4): a grant this node holds is honoured until its end on
/// the honour clock, which a backward wall step does not move: its owner is
/// fenced when the window ends, not 3 s later. Fails on the parent: the
/// window was a wall value, compared with the stepped-back wall clock.
#[test]
fn a_held_grant_stepped_back_stays_fenced_on_time() {
    let f = fenced_fs();
    let me = std::process::id();
    let (turn, _) = f.create(&Caller::root(), ROOT_INO, "turn.lock").unwrap();
    // A window so long that no real delay of this thread ends it, moved
    // through on its clock; the wall clock steps back by more than the
    // distance the clock then passes the window's end by (5 s).
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    assert_eq!(locks.fenced(turn.attr.ino), Fence::Ok);
    crate::locks::step_test_wall(-10_000);
    crate::locks::advance_test_clock(15_000);
    assert_eq!(locks.fenced(turn.attr.ino), Fence::Ok, "inside the window");
    crate::locks::advance_test_clock(10_000);
    assert_eq!(
        locks.fenced(turn.attr.ino),
        Fence::Fenced,
        "honoured past its honour end because the wall clock stepped back"
    );
    // A forward step ends a window at once.
    let f = fenced_fs();
    let (turn, _) = f.create(&Caller::root(), ROOT_INO, "turn2.lock").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    assert_eq!(locks.fenced(turn.attr.ino), Fence::Ok);
    crate::locks::step_test_wall(61_000);
    assert_eq!(locks.fenced(turn.attr.ino), Fence::Fenced);
}

#[test]
fn an_op_sent_after_a_renewal_carries_the_renewed_window() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let first = crate::locks::now().honour.plus(10_000);
    f.lock(turn.attr.ino, me, first);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    // Taken at the op's start (as `flush` and `release` do).
    // Minted on the wall clock from the honour window (plan 43 C7-H1, R8).
    let minted = crate::locks::current_tag().unwrap().0[0].until_ms;
    assert!(
        (minted - crate::locks::now().wall_of_honour(first).0).abs() <= 5,
        "{minted} for a window ending at {first:?}"
    );
    // Renewed meanwhile, then the old window passes.
    // Inside the lease's own window (60 s): the fast path stays open here, so
    // the refusal below is the token's, not a trip to the (absent) core.
    let renewed = crate::locks::now().honour.plus(30_000);
    let mut h = f.meta.locks().held(turn.attr.ino).unwrap();
    h.until = renewed;
    f.meta.locks().install_held(turn.attr.ino, h);
    crate::locks::advance_test_clock(11_000);
    let ino = f.meta.allocate_ino(ROOT_INO).unwrap();
    let create = |name: &str, ino| constellation_meta::MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    f.fs.mutate_op(ROOT_INO, create("slow", ino)).unwrap();
    assert!(f.meta.lookup(ROOT_INO, "slow").unwrap().is_some());
    assert_eq!(f.meta.locks().stats().token_rejections, 0);
    // Past the renewed window too: refused.
    crate::locks::advance_test_clock(20_000);
    let ino = f.meta.allocate_ino(ROOT_INO).unwrap();
    assert_eq!(f.fs.mutate_op(ROOT_INO, create("late", ino)), Err(Code::Io));
    assert!(f.meta.lookup(ROOT_INO, "late").unwrap().is_none());
}

/// Must-fix 2's re-issue rule: an op refused for its token's window is
/// sent again (fresh rid, fresh token) at once while every grant it named
/// is still held and honoured here under a window renewed since, and never
/// for a grant that is no longer honoured. ADR-89: honoured but not renewed
/// since, its renewal is urged and the caller asked to wait (`Wait`); the
/// renewal's answer, here written into the table as the lane would, lets it
/// go again.
#[test]
fn a_refused_op_is_reissued_only_under_a_renewed_honoured_grant() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(10_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    assert_eq!(
        crate::locks::reissue_after_lapse(),
        Reissue::No,
        "nothing sent yet"
    );
    crate::locks::current_tag().unwrap();
    let due_before = f.meta.locks().held(ino).unwrap().renew_at;
    assert_eq!(
        crate::locks::reissue_after_lapse(),
        Reissue::Wait,
        "honoured, the window did not move"
    );
    let mut h = f.meta.locks().held(ino).unwrap();
    assert!(
        h.renew_at < due_before && h.renew_at <= crate::locks::now().honour,
        "its renewal was urged: {:?} (due {due_before:?})",
        h.renew_at
    );
    // The renewal's answer moves the window.
    h.until = crate::locks::now().honour.plus(30_000);
    f.meta.locks().install_held(ino, h);
    assert_eq!(
        crate::locks::reissue_after_lapse(),
        Reissue::Yes,
        "renewed and honoured"
    );
    // The re-sent op takes the renewed window.
    crate::locks::current_tag().unwrap();
    assert_eq!(
        crate::locks::reissue_after_lapse(),
        Reissue::Wait,
        "the renewed window was taken: honoured, not renewed since"
    );
    crate::locks::advance_test_clock(31_000);
    assert_eq!(
        crate::locks::reissue_after_lapse(),
        Reissue::No,
        "no longer honoured"
    );
}

/// The grant `9:1` as [`Fenced::lock`] installs it, renamed by its owner
/// to `9:2`: the renewal's answer to an id the owner replaced (an
/// upgrade's or a re-grant's answer this node never learned).
fn renamed(meta: &Meta, ino: Ino) {
    let mut h = meta.locks().held(ino).unwrap();
    h.id = GrantId { node: 9, seq: 2 };
    h.renewing = None;
    meta.locks().install_held(ino, h);
}

/// Waits, bounded, until `cond` (a helper thread answering for the owner).
/// The renew-through tests (review 7 M2, review 8 A1) run such a helper on
/// the wall clock beside the waiting op, as the lapse-wait tests do; every
/// wait is bounded by `ANSWER`.
fn until_seen(cond: impl Fn() -> bool) {
    let started = Instant::now();
    while !cond() {
        assert!(started.elapsed() < ANSWER, "never seen");
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// ADR-89 (Q-UPGRADE-DROP), review 7 M2 (a): a commit refused under a
/// grant the owner renamed urges the grant's renewal and waits for its
/// answer, which renames the grant here: it goes again, under the new id,
/// and is counted.
#[test]
fn a_refused_op_waits_for_the_urged_renewals_rename_and_goes_under_the_new_id() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    let sent = crate::locks::current_tag().unwrap();
    assert_eq!(sent.0[0].grant, GrantId { node: 9, seq: 1 });
    let due_before = f.meta.locks().held(ino).unwrap().renew_at;
    let meta = f.meta.clone();
    let decided = std::thread::scope(|s| {
        s.spawn(|| {
            // The lane sends the urged renewal; its answer renames.
            until_seen(|| meta.locks().held(ino).unwrap().renew_at < due_before);
            renamed(&meta, ino);
        });
        crate::locks::reissue_after_refusal()
    });
    assert_eq!(decided, Reissue::Yes);
    assert_eq!(f.meta.locks().stats().refused_renewed_reissues, 1);
    let again = crate::locks::current_tag().unwrap();
    assert_eq!(
        again.0[0].grant,
        GrantId { node: 9, seq: 2 },
        "re-sent under the owner's id: {again:?}"
    );
}

/// Review 8 A1: as (a), but the grant is recalled and its process unlocked
/// (no local lock left: a release flush refused under the replaced id). The
/// urged renewal is still sent: the helper renames only once the lane has
/// taken the grant (`due_renewals_lane`). Before, a recalled grant with
/// nothing pinning it was never renewed and the commit waited for the
/// window's end, then stayed refused.
#[test]
fn a_refused_op_under_a_recalled_unlocked_grant_has_its_renewal_sent() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    let t = f.meta.locks();
    let l = t.local_locks(ino)[0];
    assert!(t.local_unlock(ino, l.owner, l.start, l.end, crate::locks::now()));
    let mut h = t.held(ino).unwrap();
    h.recalled = true;
    t.install_held(ino, h);
    let _ = t.abandon_first_use(ino, crate::locks::now());
    assert!(t.local_locks(ino).is_empty());
    let none = |_: u64, _: GrantId| false;
    assert!(
        t.due_renewals_lane(crate::locks::now(), 60_000, false, none)
            .is_empty(),
        "renewed though recalled and unpinned: the test checks nothing"
    );
    let meta = f.meta.clone();
    let started = Instant::now();
    let decided = std::thread::scope(|s| {
        s.spawn(|| {
            until_seen(|| {
                !meta
                    .locks()
                    .due_renewals_lane(crate::locks::now(), 60_000, false, none)
                    .is_empty()
            });
            renamed(&meta, ino);
        });
        crate::locks::reissue_after_refusal()
    });
    assert_eq!(decided, Reissue::Yes);
    // Latency only without the urge (the lane would send the renewal when
    // the window nears its end): the answer comes in far less than that.
    assert!(
        started.elapsed() < ANSWER,
        "the urged renewal went out late: {:?}",
        started.elapsed()
    );
    assert_eq!(
        crate::locks::current_tag().unwrap().0[0].grant,
        GrantId { node: 9, seq: 2 }
    );
}

/// Review 7 M2 (b): a renewal already in flight when the commit is refused
/// counts too (nothing is urged, it is out): its answer, a rename, lets the
/// commit go again. Before, the engine looked once, found nothing to urge,
/// and kept the commit as a conflict copy.
#[test]
fn a_refused_op_waits_for_a_renewal_already_in_flight() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let mut h = f.meta.locks().held(ino).unwrap();
    h.renewing = Some(crate::locks::now().honour);
    f.meta.locks().install_held(ino, h);
    assert!(f.meta.locks().held(ino).unwrap().renewing.is_some());
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    let meta = f.meta.clone();
    let decided = std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            renamed(&meta, ino);
        });
        crate::locks::reissue_after_refusal()
    });
    assert_eq!(decided, Reissue::Yes);
    assert_eq!(
        crate::locks::current_tag().unwrap().0[0].grant,
        GrantId { node: 9, seq: 2 }
    );
}

/// The renewal's answer as the lane applies it: the grant `9:1` goes on
/// under the owner's `9:2` with a window moved on (`LockTables::renewed`).
fn answered(meta: &Meta, ino: Ino) {
    let h = meta.locks().held(ino).unwrap();
    meta.locks().renewed(
        ino,
        h.id,
        GrantId { node: 9, seq: 2 },
        h.mode,
        crate::locks::now().honour,
        120_000,
        0,
        false,
        9,
        crate::locks::now(),
    );
}

/// The grant held on `ino` locked by this process, a renewal of it out, and
/// the scope of an op that took its tag: what a refused commit looks at.
fn refused_under_renewal(f: &Fenced) -> (Ino, crate::locks::TagScope) {
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let mut h = f.meta.locks().held(ino).unwrap();
    h.renewing = Some(crate::locks::now().honour);
    f.meta.locks().install_held(ino, h);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    (ino, scope)
}

/// A renewal's answer can land between the reissue look's refresh of the
/// tag and its check that the refreshed tag is honoured: the refreshed tag
/// then names the old id, which is dead, and the look gave up, leaving the
/// commit a conflict copy. The hook lands the real answer where a plain
/// `refresh_tag` returns, so a look that refreshes and checks in two holds
/// of the table (the old code, or a primitive built from the two) fails
/// here; one hold never reaches that hook, and the answer then lands after
/// it (`"refreshed"`: the next test follows what happens then).
#[test]
fn a_renewal_answer_between_the_refresh_and_the_honour_check_still_reissues() {
    let f = fenced_fs();
    let (ino, _scope) = refused_under_renewal(&f);
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (seen, meta) = (hits.clone(), f.meta.clone());
    f.meta
        .locks()
        .set_gap_hook_for_tests(Some(Arc::new(move |_, point| {
            if matches!(point, "refresh_tag" | "refreshed")
                && seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                answered(&meta, ino);
            }
        })));
    let decided = crate::locks::reissue_after_refusal();
    f.meta.locks().set_gap_hook_for_tests(None);
    assert_eq!(decided, Reissue::Yes);
    assert_eq!(
        crate::locks::current_tag().unwrap().0[0].grant,
        GrantId { node: 9, seq: 2 }
    );
}

/// The answer landing just after the look's atomic section (the tag it
/// decided on is a moment old, still `9:1` and honoured): the op waits, its
/// urged renewal names the dead id harmlessly, and the next look goes again
/// under `9:2`: the tag the reissue carries is that grant's, window and all.
#[test]
fn a_renewal_answer_just_after_the_look_waits_then_reissues_under_the_new_id() {
    let f = fenced_fs();
    let (ino, _scope) = refused_under_renewal(&f);
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (seen, meta) = (hits.clone(), f.meta.clone());
    f.meta
        .locks()
        .set_gap_hook_for_tests(Some(Arc::new(move |_, point| {
            if point == "refreshed" && seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                answered(&meta, ino);
            }
        })));
    let decided = crate::locks::reissue_after_refusal();
    f.meta.locks().set_gap_hook_for_tests(None);
    assert!(
        hits.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "the first look answered Wait and a second one decided"
    );
    assert_eq!(decided, Reissue::Yes);
    let held = f.meta.locks().held(ino).unwrap();
    let tag = crate::locks::current_tag().unwrap();
    assert_eq!(
        (tag.0.len(), tag.0[0].grant, tag.0[0].until_h),
        (1, GrantId { node: 9, seq: 2 }, held.until.0)
    );
    assert_eq!(f.meta.locks().stats().refused_renewed_reissues, 1);
}

/// The grant revoked just after the look's atomic section: the next look
/// finds it gone and the op stays refused at once, not at the wait's bound.
#[test]
fn a_grant_revoked_just_after_the_look_stays_refused_at_once() {
    let f = fenced_fs();
    let (ino, _scope) = refused_under_renewal(&f);
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (seen, meta) = (hits.clone(), f.meta.clone());
    f.meta
        .locks()
        .set_gap_hook_for_tests(Some(Arc::new(move |_, point| {
            if point == "refreshed" && seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                let id = meta.locks().held(ino).unwrap().id;
                assert!(meta.locks().drop_held(ino, id));
            }
        })));
    let started = Instant::now();
    let decided = crate::locks::reissue_after_refusal();
    f.meta.locks().set_gap_hook_for_tests(None);
    assert!(hits.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    assert_eq!(decided, Reissue::No);
    assert!(
        started.elapsed() < ANSWER,
        "waited {:?}: the bound, not the answer",
        started.elapsed()
    );
}

/// Review 7 M2 (c): the urged renewal's answer is `Lost` (the grant is gone
/// here): the commit stays refused at once, without waiting out the bound.
#[test]
fn a_refused_op_under_a_grant_found_lost_stays_refused_at_once() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    let due_before = f.meta.locks().held(ino).unwrap().renew_at;
    let now = crate::locks::now();
    let meta = f.meta.clone();
    let started = Instant::now();
    let decided = std::thread::scope(|s| {
        s.spawn(|| {
            until_seen(|| meta.locks().held(ino).unwrap().renew_at < due_before);
            assert!(meta.locks().lost(ino, GrantId { node: 9, seq: 1 }, now));
        });
        crate::locks::reissue_after_refusal()
    });
    assert_eq!(decided, Reissue::No);
    assert!(
        started.elapsed() < ANSWER,
        "waited {:?}: the bound, not the answer",
        started.elapsed()
    );
    assert_eq!(f.meta.locks().stats().refused_renewed_reissues, 0);
}

/// Review 9 (I1, the superseded id), case 1: the owner re-made the record
/// under a newer id this node has learned, with the same window end. The
/// refused op's reissue is decided at the first look, with no wait: the
/// windows compare the id too (`windows()` is `(grant, until)` per token),
/// so the refreshed tag differs from the one sent and is honoured. It then
/// names the newer id, the one the owner has live.
#[test]
fn xfile_i1_a_refused_op_under_a_superseded_id_is_reissued_at_once_under_the_newer_one() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    let sent = crate::locks::current_tag().unwrap();
    assert_eq!(sent.0[0].grant, GrantId { node: 9, seq: 1 });
    renamed(&f.meta, ino);
    let held = f.meta.locks().held(ino).unwrap();
    assert!(
        f.meta.locks().lineage(held.id).contains(&sent.0[0].grant),
        "the newer id is not of the sent id's lineage"
    );
    let started = Instant::now();
    assert_eq!(crate::locks::reissue_after_refusal(), Reissue::Yes);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "the reissue waited: {:?}",
        started.elapsed()
    );
    assert_eq!(
        f.meta.locks().stats().refused_renewed_reissues,
        0,
        "decided through the renewal wait, not at the first look"
    );
    let again = crate::locks::current_tag().unwrap();
    assert_eq!(again.0[0].grant, GrantId { node: 9, seq: 2 });
    assert_eq!(
        again.0[0].until_h, sent.0[0].until_h,
        "the window moved: the test does not pin the id-only case"
    );
}

/// Review 9 S-4 (killer of `x_file_token_not_pinned`): an op that ends in
/// doubt pins every grant its tag names, the file token's too. One process
/// locks two files under two grants of one minter; its write of the second
/// is tagged with the earlier-ending grant per minter and the second file's
/// own grant as the file token. After the scope ends in doubt neither
/// grant's release may go before its token's window ends.
#[test]
fn xfile_x2dp_a_doubted_scopes_file_token_is_pinned() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (a, _) = f.create(&root, ROOT_INO, "a").unwrap();
    let (b, _) = f.create(&root, ROOT_INO, "b").unwrap();
    let (ga, gb) = (GrantId { node: 9, seq: 1 }, GrantId { node: 9, seq: 2 });
    f.lock_under(a.attr.ino, me, ga, crate::locks::now().honour.plus(60_000));
    f.lock_under(b.attr.ino, me, gb, crate::locks::now().honour.plus(120_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    {
        let _scope = locks.tag_scope(Some(me), None, None);
        let tag = crate::locks::current_tag_for(|| vec![b.attr.ino]).unwrap();
        assert!(
            tag.0.iter().any(|t| t.grant == ga) && tag.0.iter().any(|t| t.grant == gb),
            "the tag does not name both grants: {tag:?}"
        );
        crate::locks::note_tag_in_doubt(Some(constellation_meta::Rid {
            node: 1,
            incarnation: 1,
            seq: 1,
        }));
    }
    let now = crate::locks::now();
    for g in [ga, gb] {
        // Pinned until its token's window ends (`Some(Some(end))`), not an op
        // still counted in flight (`Some(None)`): the scope ended in doubt.
        assert!(
            matches!(f.meta.locks().release_blocked(g, now), Some(Some(_))),
            "the release of {g:?} is not pinned by the doubted op: {:?}",
            f.meta.locks().release_blocked(g, now)
        );
    }
}

/// Review 9 S-7: the core's clock id (`Config::clock_id`, which stamps a
/// lock request and a renewal) and the tokens' (`caller_tag`) come from one
/// source, the protocol clock: a dropped parked re-send needs the renewal's
/// id equal to the request's.
#[test]
fn xfile_s7_the_cores_clock_id_and_the_tokens_are_the_protocol_clocks() {
    let id = constellation_platform::clock::protocol().id();
    let cfg = crate::authority_driver::load_config(
        1,
        1,
        replicix_objcas::LeaseMode::Cas,
        false,
        false,
        1_000,
        1_000,
        3_600,
    );
    assert_eq!(cfg.clock_id, id);
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    let tag = crate::locks::current_tag().unwrap();
    assert!(!tag.0.is_empty(), "no token to look at");
    assert!(tag.0.iter().all(|t| t.clock == id), "{tag:?}");
}

/// Review 9 S-6: a close that ends the caller's turn counts its file for its
/// scope and as a publication (`begin_close`), and waits for nothing of the
/// file's recalled grant: it answers, and its end wakes the grant's waiting
/// release (R1) at once, with no poll left. The release flush's X15 shape,
/// for a close.
#[test]
fn xfile_s6_a_close_ending_the_turn_holds_a_release_only_until_it_ends() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (file, opened) = f.create(&root, ROOT_INO, "data").unwrap();
    let ino = file.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let t = f.meta.locks();
    let mut h = t.held(ino).unwrap();
    h.recalled = true;
    t.install_held(ino, h);
    let woken = Arc::new(std::sync::Mutex::new(Vec::new()));
    let w = woken.clone();
    t.set_release_wake(Arc::new(move |i| w.lock().unwrap().push(i)));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let scope = locks.tag_scope(Some(me), None, None);
    let publishing = crate::locks::begin_close(ino, true);
    assert!(
        t.release_held_by_ino(ino, crate::locks::now()),
        "the close's scope does not hold the file's release"
    );
    drop(publishing);
    woken.lock().unwrap().clear();
    drop(scope);
    assert!(
        !t.release_held_by_ino(ino, crate::locks::now()),
        "the close's end left the hold"
    );
    assert!(
        woken.lock().unwrap().contains(&ino),
        "the close's end did not wake the release"
    );
    let _ = opened;
}

/// Review 8 A3: unanswered (the owner unreachable), the wait for the
/// renewal ends at the lapse wait's bound (`owner_wait_max` and its slack),
/// not at the grant's window: the commit stays refused.
#[test]
fn a_refused_ops_wait_for_an_unanswered_renewal_ends_at_the_bound() {
    let f = fenced_fs_waiting(Duration::from_millis(100));
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(120_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    let started = Instant::now();
    assert_eq!(crate::locks::reissue_after_refusal(), Reissue::No);
    let took = started.elapsed();
    let bound = Duration::from_millis(100) + crate::locks::PARK_BOUND_SLACK;
    assert!(took >= bound, "ended before its bound: {took:?}");
    assert!(took < ANSWER, "waited {took:?}: the window, not the bound");
    assert!(f.meta.locks().held(ino).is_some());
}

/// Review 9 B1 (xfile X20): the whole refusal wait, one bound. The grant is
/// honoured and not renewed for the first half second (the wait asks again
/// and again, `Reissue::Wait`), then its window ends under a local lock and
/// the grant lapses: the lapse wait inside each look then runs on. Both
/// waits end at the one bound (`owner_wait_max` and its slack) counted from
/// the refusal wait's start, not at the bound counted again from the
/// moment the lapse wait began.
#[test]
fn xfile_x20_the_refusal_wait_and_the_lapse_wait_inside_it_end_at_one_bound() {
    let f = fenced_fs_waiting(Duration::from_millis(100));
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.meta.locks().set_lapse_park_ms(60_000);
    f.lock(ino, me, crate::locks::now().honour.plus(500));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    let started = Instant::now();
    assert_eq!(crate::locks::reissue_after_refusal(), Reissue::No);
    let took = started.elapsed();
    let s = f.meta.locks().stats();
    assert_eq!(
        s.lapse_inline_waits, 1,
        "the grant never lapsed under the wait: the test lost its premise ({s:?})"
    );
    let bound = Duration::from_millis(100) + crate::locks::PARK_BOUND_SLACK;
    assert!(took >= bound, "ended before its bound: {took:?}");
    assert!(
        took < bound + Duration::from_millis(50),
        "the lapse wait restarted the bound: {took:?}"
    );
}

/// Review 7 M2 (d): its caller's signal ends the wait for the renewal's
/// answer (`EINTR`); nothing is decided about the grant.
#[test]
fn a_signal_ends_a_refused_ops_wait_for_the_renewal() {
    let f = fenced_fs();
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let ino = turn.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let cancel = constellation_vfs::CancelToken::new();
    let _scope = locks.tag_scope(Some(me), None, Some(&cancel));
    crate::locks::current_tag().unwrap();
    let started = Instant::now();
    let decided = std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            cancel.cancel();
        });
        crate::locks::reissue_after_refusal()
    });
    assert_eq!(decided, Reissue::Interrupted);
    assert!(started.elapsed() < ANSWER);
    assert!(
        f.meta.locks().held(ino).is_some(),
        "the grant is still held"
    );
}

/// Must-fix 2: a commit refused for a lock grant that truly ended (here
/// it lapsed between the close's fence check and the commit) is not
/// silently discarded: its content becomes a conflict copy (a replay
/// already refused, which the drain materializes under the view's root), the
/// file keeps what it had, and the close answers `EIO`.
#[test]
fn a_commit_refused_for_an_ended_grant_becomes_a_conflict_copy() {
    let f = fenced_fs();
    let me = std::process::id();
    let owner = Caller::new(0, 0, Some(me));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (file, opened) = f.create(&root, ROOT_INO, "data").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    let ino = file.attr.ino;
    let cx = OpCtx::new(OpKind::Write, &owner);
    assert_eq!(f.write(&cx, ino, opened.fh), Ok(6));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    // The grant lapses after the close's fence check, before its commit.
    crate::locks::advance_test_clock(21_000);
    assert_eq!(f.fs.flush_inode(ino, false), Err(Code::Io));
    assert_eq!(
        f.meta.getattr(ino).unwrap().unwrap().size,
        0,
        "not published"
    );
    let queued = f.meta.pending_replays().unwrap();
    let copy = queued
        .iter()
        .find(|q| {
            matches!(&q.op, constellation_meta::MutateOp::Publish { parent, name, size: 6, .. }
                if *parent == ROOT_INO && name == "data")
        })
        .unwrap_or_else(|| panic!("a conflict copy is queued at the root: {queued:?}"));
    assert!(copy.refused.is_some(), "already refused: never executed");
    assert!(
        f.fs.writes.detach(ino).is_none(),
        "the session went with it"
    );
}

/// The conflict copy names the chunks of the superseded base as well as the
/// refused write's own: each one S3 is not known to hold is enrolled.
#[test]
fn a_conflict_copy_enrols_the_chunks_of_its_old_base() {
    let f = fenced_fs();
    let me = std::process::id();
    let owner = Caller::new(0, 0, Some(me));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (file, opened) = f.create(&root, ROOT_INO, "data").unwrap();
    let ino = file.attr.ino;
    let size = 2 * u64::from(f.fs.chunk_size);
    let old = ChunkHash::of(b"a chunk of the base");
    let (base, _) = Manifest::from_sparse_chunks(
        f.fs.chunk_size,
        size,
        [(1, old)].into_iter().collect(),
        INLINE_CHUNKS_MAX,
        ChunkHash::of,
    );
    f.meta.set_manifest(ino, &base.encode(), size).unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    let cx = OpCtx::new(OpKind::Write, &owner);
    assert_eq!(f.write(&cx, ino, opened.fh), Ok(6));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    crate::locks::advance_test_clock(21_000);
    assert_eq!(f.fs.flush_inode(ino, false), Err(Code::Io));
    assert!(
        f.meta
            .pending_replays()
            .unwrap()
            .iter()
            .any(|q| q.refused.is_some()),
        "setup: the copy is queued"
    );
    assert_eq!(f.meta.pending_upload_claims(&old, ino).unwrap(), 1);
}

/// Harness `lock-contention-stalled-owner`: an `fsync` (or a close) whose
/// own commit is refused for an ended grant — the store read its clock
/// past the grant's window while the commit waited for the writer lock —
/// answers `EIO`, and that `EIO` is its description's report of the
/// discard. The next `fsync` through it, of data written and published
/// under a window still honoured, answers 0. Before, the refusal's discard
/// event stayed owed to the very description that had just reported it:
/// the next increment's `fsync` answered `EIO` for data that landed, and
/// the counter ended one above what was acknowledged. The same for a close
/// and an `O_SYNC` write. A description that was open at the time and
/// reported nothing yet still reports it, once.
#[test]
fn a_refused_commits_eio_is_its_own_report_of_the_discard() {
    use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
    let mut f = fenced_fs();
    // The sync task: every drain and barrier succeeds.
    let mut core = std::mem::replace(&mut f._core, tokio::sync::mpsc::unbounded_channel().1);
    std::thread::spawn(move || {
        while let Some(req) = core.blocking_recv() {
            match req {
                SyncRequest::DrainInode { reply, .. } | SyncRequest::Barrier { reply, .. } => {
                    let _ = reply.send(Ok(()));
                }
                _ => {}
            }
        }
    });
    let me = std::process::id();
    let owner = Caller::new(0, 0, Some(me));
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));
    let root = Caller::root();
    let (file, mine) = f.create(&root, ROOT_INO, "counter").unwrap();
    let ino = file.attr.ino;
    let theirs = f.open_write(&root, ino).unwrap();
    // The store's clock, `ahead` ms past this node's.
    let ahead = Arc::new(AtomicI64::new(0));
    let store_clock = ahead.clone();
    f.meta.locks().set_clock(Arc::new(move || {
        crate::locks::now().plus(store_clock.load(Relaxed) as u64)
    }));
    f.lock(ino, me, crate::locks::now().honour.plus(60_000));
    let fsync = |caller: &Caller, fh: Fh| {
        Blocking::run(|r| {
            f.fs.fsync(
                &OpCtx::new(OpKind::Fsync, caller),
                ino,
                fh,
                constellation_vfs::Durability::Configured,
                r,
            )
        })
        .map_err(|e| e.code())
    };
    let flush = |caller: &Caller, fh: Fh| {
        Blocking::run(|r| {
            f.fs.flush(
                &OpCtx::new(OpKind::Flush, caller),
                ino,
                fh,
                LockOwner(0xf00),
                r,
            )
        })
        .map_err(|e| e.code())
    };
    let size = || f.meta.getattr(ino).unwrap().unwrap().size;
    let cx = OpCtx::new(OpKind::Write, &owner);

    assert_eq!(f.write(&cx, ino, mine.fh), Ok(6));
    ahead.store(120_000, Relaxed);
    assert_eq!(
        fsync(&owner, mine.fh),
        Err(Code::Io),
        "refused at the store"
    );
    assert_eq!(size(), 0, "not published");
    ahead.store(0, Relaxed);
    assert_eq!(f.write(&cx, ino, mine.fh), Ok(6));
    assert_eq!(
        fsync(&owner, mine.fh),
        Ok(()),
        "the refused fsync's EIO reported the discard"
    );
    assert_eq!(size(), 6, "published");

    // The same through a close (`FLUSH`) that a `dup` of the description
    // outlives.
    assert_eq!(f.write(&cx, ino, mine.fh), Ok(6));
    ahead.store(120_000, Relaxed);
    assert_eq!(
        flush(&owner, mine.fh),
        Err(Code::Io),
        "refused at the store"
    );
    ahead.store(0, Relaxed);
    assert_eq!(f.write(&cx, ino, mine.fh), Ok(6));
    assert_eq!(
        fsync(&owner, mine.fh),
        Ok(()),
        "the refused close's EIO reported the discard"
    );

    // And through an `O_SYNC` write, which publishes before it answers.
    let sync_write = |fh: Fh| {
        Blocking::run(|r| {
            f.fs.write(
                &cx,
                ino,
                fh,
                0,
                WriteData::Borrowed(b"object"),
                OpenFlags::WRITE | OpenFlags::SYNC,
                r,
            )
        })
        .map_err(|e| e.code())
    };
    ahead.store(120_000, Relaxed);
    assert_eq!(sync_write(mine.fh), Err(Code::Io), "refused at the store");
    ahead.store(0, Relaxed);
    assert_eq!(f.write(&cx, ino, mine.fh), Ok(6));
    assert_eq!(
        fsync(&owner, mine.fh),
        Ok(()),
        "the refused O_SYNC write's EIO reported the discard"
    );

    assert_eq!(fsync(&other, theirs.fh), Err(Code::Io), "reported once");
    assert_eq!(fsync(&other, theirs.fh), Ok(()));
}

/// Review round 2, must-fix 1: on a subtree view, the refused commit's
/// copy is queued under the view's root (named after the path below it),
/// not the filesystem root, and carries the file's owner and its owner
/// bits only (`0640` → `0600`).
#[test]
fn a_refused_commits_copy_stays_in_the_view_and_keeps_its_owner() {
    let mut f = fenced_fs();
    let vol = f.meta.mkdir(ROOT_INO, "vol", 0o755, 1000, 1000).unwrap();
    let db = f.meta.mkdir(vol.ino, "db", 0o700, 1000, 1000).unwrap();
    f.fs.set_subtree_root("/vol").unwrap();
    let me = std::process::id();
    let owner = Caller::new(1000, 1001, Some(me));
    let (turn, _) = f.create(&owner, ROOT_INO, "turn.lock").unwrap();
    let (file, opened) = f.create(&owner, db.ino, "data").unwrap();
    f.meta
        .setattr(file.attr.ino, Some(0o640), None, None, None, None, None)
        .unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(20_000));
    let ino = file.attr.ino;
    let cx = OpCtx::new(OpKind::Write, &owner);
    assert_eq!(f.write(&cx, ino, opened.fh), Ok(6));
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(Some(me), None, None);
    crate::locks::current_tag().unwrap();
    crate::locks::advance_test_clock(21_000);
    assert_eq!(f.fs.flush_inode(ino, false), Err(Code::Io));
    let queued = f.meta.pending_replays().unwrap();
    let copy = queued
        .iter()
        .find(|q| matches!(&q.op, constellation_meta::MutateOp::Publish { size: 6, .. }))
        .unwrap_or_else(|| panic!("a conflict copy is queued: {queued:?}"));
    match &copy.op {
        constellation_meta::MutateOp::Publish {
            parent,
            name,
            mode,
            uid,
            gid,
            ..
        } => {
            assert_eq!(*parent, vol.ino, "under the view's root");
            assert_eq!(name, "db%2Fdata", "named below the view's root");
            assert_eq!((*uid, *gid, *mode), (1000, 1001, 0o600));
        }
        other => panic!("{other:?}"),
    }
}

/// An open file description's (`F_OFD_SETLK`) lock ends with the
/// description: FUSE sends no unlock for it on close, only `RELEASE` of
/// its handle (with no lock owner), which must drop it — and only it.
#[test]
fn releasing_a_handle_drops_the_locks_taken_through_it() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (e, a) = f.create(&caller, ROOT_INO, "ofd").unwrap();
    let ino = e.attr.ino;
    let b = f.open_write(&caller, ino).unwrap();
    f.meta.locks().install_held(
        ino,
        HeldGrant {
            id: GrantId { node: 9, seq: 1 },
            mode: LockMode::Exclusive,
            until: HonourMs(i64::MAX),
            renew_at: HonourMs(i64::MAX),
            owner: 9,
            recalled: false,
            position: constellation_meta::Position::ZERO,
            renewing: None,
            releasing: false,
            first_use: false,
            idle_since: None,
            installed: crate::locks::now().honour,
            lapsing: None,
            written: false,
            route: None,
            turns: 0,
            laundered: None,
            relaunders: 0,
        },
    );
    // Two descriptions, each its own owner (the kernel names an OFD
    // lock's owner after its `struct file`), on disjoint ranges.
    for (fh, owner, start) in [(a.fh, 0xa, 0), (b.fh, 0xb, 100)] {
        Blocking::run(|r| {
            f.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &caller),
                ino,
                fh,
                LockSpec {
                    owner: LockOwner(owner),
                    range: LockRange {
                        start,
                        end: start + 9,
                    },
                    kind: LockKind::Write,
                    pid: 0,
                },
                false,
                r,
            )
        })
        .unwrap();
    }
    assert_eq!(f.meta.locks().local_locks(ino).len(), 2);
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, &caller),
            ino,
            a.fh,
            OpenFlags::WRITE,
            None,
            r,
        )
    })
    .unwrap();
    let left = f.meta.locks().local_locks(ino);
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(
        left[0].owner, 0xb,
        "only the released description's lock went"
    );
}

/// The kernel names an OFD owner after its `struct file`, which a new
/// open may reuse while the old description's `RELEASE` is still on its
/// way: that late release leaves the new description's lock alone.
#[test]
fn a_late_release_spares_a_reused_owners_new_lock() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (e, old) = f.create(&caller, ROOT_INO, "reuse").unwrap();
    let ino = e.attr.ino;
    let new = f.open_write(&caller, ino).unwrap();
    f.meta.locks().install_held(
        ino,
        HeldGrant {
            id: GrantId { node: 9, seq: 1 },
            mode: LockMode::Exclusive,
            until: HonourMs(i64::MAX),
            renew_at: HonourMs(i64::MAX),
            owner: 9,
            recalled: false,
            position: constellation_meta::Position::ZERO,
            renewing: None,
            releasing: false,
            first_use: false,
            idle_since: None,
            installed: crate::locks::now().honour,
            lapsing: None,
            written: false,
            route: None,
            turns: 0,
            laundered: None,
            relaunders: 0,
        },
    );
    let lock = |fh: Fh| {
        Blocking::run(|r| {
            f.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &caller),
                ino,
                fh,
                LockSpec {
                    owner: LockOwner(0x5a),
                    range: LockRange { start: 0, end: 9 },
                    kind: LockKind::Write,
                    pid: 0,
                },
                false,
                r,
            )
        })
        .unwrap()
    };
    lock(old.fh);
    lock(new.fh);
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, &caller),
            ino,
            old.fh,
            OpenFlags::WRITE,
            None,
            r,
        )
    })
    .unwrap();
    assert_eq!(
        f.meta.locks().local_locks(ino).len(),
        1,
        "the new description keeps its lock"
    );
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, &caller),
            ino,
            new.fh,
            OpenFlags::WRITE,
            None,
            r,
        )
    })
    .unwrap();
    assert!(f.meta.locks().local_locks(ino).is_empty());
}

/// Two descriptions of one file, an exclusive grant held, and each a lock
/// owner of its own (an OFD or `flock` owner: the kernel names it after
/// the description).
fn two_descriptions(f: &Fenced, caller: &Caller, name: &str) -> (Ino, Fh, Fh) {
    let (e, a) = f.create(caller, ROOT_INO, name).unwrap();
    let ino = e.attr.ino;
    let b = f.open_write(caller, ino).unwrap();
    f.meta.locks().install_held(
        ino,
        HeldGrant {
            id: GrantId { node: 9, seq: 1 },
            mode: LockMode::Exclusive,
            until: HonourMs(i64::MAX),
            renew_at: HonourMs(i64::MAX),
            owner: 9,
            recalled: false,
            position: constellation_meta::Position::ZERO,
            renewing: None,
            releasing: false,
            first_use: false,
            idle_since: None,
            installed: crate::locks::now().honour,
            lapsing: None,
            written: false,
            route: None,
            turns: 0,
            laundered: None,
            relaunders: 0,
        },
    );
    (ino, a.fh, b.fh)
}

/// A non-blocking write lock of `owner` on `[0, 9]` through `fh`.
fn try_lock(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh, owner: u64) -> VfsResult<()> {
    Blocking::run(|r| {
        f.fs.lock_acquire(
            &OpCtx::new(OpKind::LockAcquire, caller),
            ino,
            fh,
            LockSpec {
                owner: LockOwner(owner),
                range: LockRange { start: 0, end: 9 },
                kind: LockKind::Write,
                pid: 0,
            },
            false,
            r,
        )
    })
}

fn test_lock(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh, owner: u64) -> LockStatus {
    Blocking::run(|r| {
        f.fs.lock_test(
            &OpCtx::new(OpKind::LockTest, caller),
            ino,
            fh,
            LockSpec {
                owner: LockOwner(owner),
                range: LockRange { start: 0, end: 9 },
                kind: LockKind::Write,
                pid: 0,
            },
            r,
        )
    })
    .unwrap()
}

/// `close(2)`'s `FLUSH` of `fh` by the process whose POSIX owner is
/// `0xf00` (not the lock's owner: an OFD or `flock` lock survives it).
fn close(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh) {
    Blocking::run(|r| {
        f.fs.flush(
            &OpCtx::new(OpKind::Flush, caller),
            ino,
            fh,
            LockOwner(0xf00),
            r,
        )
    })
    .unwrap();
}

fn release(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh) {
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, caller),
            ino,
            fh,
            OpenFlags::WRITE,
            None,
            r,
        )
    })
    .unwrap();
}

/// The last `close(2)` of a description holding an OFD (or `flock`) lock
/// returns once its `FLUSH` is answered; the kernel sends the `RELEASE`
/// that drops the lock after that, in the background, and another worker
/// may serve the next request first. A non-blocking lock or a test of
/// another description that the process issues after the close returned
/// must not see the lock (xcheckfs: `EAGAIN` in 40–80 % of tries on a
/// mount, never on a local file system).
#[test]
fn a_lock_request_after_the_last_close_does_not_see_the_closed_descriptions_lock() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "closed");
    let (owner_a, owner_b) = (0xa, 0xb);
    for test in [false, true] {
        try_lock(&f, &caller, ino, a, owner_a).unwrap();
        close(&f, &caller, ino, a);
        std::thread::scope(|s| {
            // The `RELEASE`, on another worker, a moment later.
            s.spawn(|| {
                std::thread::sleep(Duration::from_millis(20));
                release(&f, &caller, ino, a);
            });
            if test {
                assert_eq!(
                    test_lock(&f, &caller, ino, b, owner_b),
                    LockStatus::Unlocked,
                    "F_GETLK after the last close"
                );
            } else {
                assert_eq!(
                    try_lock(&f, &caller, ino, b, owner_b),
                    Ok(()),
                    "F_SETLK after the last close"
                );
            }
        });
        Blocking::run(|r| {
            f.fs.lock_release(
                &OpCtx::new(OpKind::LockRelease, &caller),
                ino,
                b,
                LockOwner(owner_b),
                LockRange { start: 0, end: 9 },
                r,
            )
        })
        .unwrap();
        assert!(f.meta.locks().local_locks(ino).is_empty());
    }
}

/// A close that is not the description's last (a `dup`'s, a forked
/// child's, an `exec`'s `O_CLOEXEC` one) is answered by no `RELEASE`: the
/// description's lock stays, a conflicting request is still refused —
/// after the close's window at the latest — and once that window is over
/// it is refused at once again.
#[test]
fn a_dups_close_keeps_the_descriptions_lock() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "dup");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    close(&f, &caller, ino, a);
    let window = crate::locks::close_wait();
    let started = Instant::now();
    assert_eq!(code(try_lock(&f, &caller, ino, b, 0xb)), Code::Again);
    assert!(
        started.elapsed() < window + Duration::from_secs(2),
        "the wait is bounded by the close's window: {:?}",
        started.elapsed()
    );
    let started = Instant::now();
    assert_eq!(code(try_lock(&f, &caller, ino, b, 0xb)), Code::Again);
    assert!(
        matches!(
            test_lock(&f, &caller, ino, b, 0xb),
            LockStatus::Locked { .. }
        ),
        "F_GETLK still reports the open description's lock"
    );
    assert!(
        started.elapsed() < window,
        "past the window, refused without a wait: {:?}",
        started.elapsed()
    );
    // A lock request through the description proves it open: no wait.
    close(&f, &caller, ino, a);
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    let started = Instant::now();
    assert_eq!(code(try_lock(&f, &caller, ino, b, 0xb)), Code::Again);
    assert!(started.elapsed() < window, "{:?}", started.elapsed());
    assert_eq!(f.meta.locks().local_locks(ino).len(), 1);
    release(&f, &caller, ino, a);
    assert!(f.meta.locks().local_locks(ino).is_empty());
}

/// `F_UNLCK` of `owner`'s `[0, 9]` through `fh`.
fn unlock_range(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh, owner: u64) {
    Blocking::run(|r| {
        f.fs.lock_release(
            &OpCtx::new(OpKind::LockRelease, caller),
            ino,
            fh,
            LockOwner(owner),
            LockRange { start: 0, end: 9 },
            r,
        )
    })
    .unwrap();
}

/// A close publishes what was written under the locks after it dropped
/// them (a `FLUSH` drops its caller's POSIX locks first; a `RELEASE` comes
/// after `close(2)` returned), under the grant's fencing token, and a new
/// turn waits for that publication (`Predecessor`). A non-blocking request
/// with nothing else in its way waits for it (a local file system would
/// grant it) instead of answering `EAGAIN`.
#[test]
fn a_non_blocking_lock_waits_for_the_earlier_turns_close_publication() {
    let f = fenced_fs();
    let me = std::process::id();
    let caller = Caller::new(0, 0, Some(me));
    let (ino, a, b) = two_descriptions(&f, &caller, "turns");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    let locks = f.fs.cluster_locks().unwrap().clone();
    let (tagged, in_flight) = std::sync::mpsc::channel();
    let before = f.meta.locks().stats().predecessor_waits;
    std::thread::scope(|s| {
        // The earlier turn's close, tagged with the grant while 0xa held
        // its lock, still publishing the file after the lock is gone: until
        // the request below is seen to wait for it.
        s.spawn(|| {
            let _scope = locks.tag_scope(Some(me), Some(0xa), None);
            let _publishing = crate::locks::begin_close(ino, true);
            tagged.send(()).unwrap();
            wait_for(|| f.meta.locks().stats().predecessor_waits > before);
        });
        in_flight.recv().unwrap();
        release(&f, &caller, ino, a);
        assert!(f.meta.locks().local_locks(ino).is_empty());
        assert_eq!(
            try_lock(&f, &caller, ino, b, 0xb),
            Ok(()),
            "granted once the earlier turn's publication ended"
        );
        assert_eq!(
            f.meta.locks().stats().predecessor_waits,
            before + 1,
            "counted once per request, not per look"
        );
    });
    release(&f, &caller, ino, b);
}

/// Through the view: a `FLUSH` that drops its caller's POSIX lock and a
/// `RELEASE` that drops the description's OFD lock publish what was
/// written under it afterwards (a non-holder forwards the commit; the
/// core's answer is held back here). A non-blocking lock of another
/// description waits for that publication (`Predecessor`), from before
/// the drop, and is granted once the commit is answered. A close by a
/// process whose locks are on another file only (a commit unrelated to
/// any turn on this one) holds no new turn here.
#[test]
fn a_new_turn_waits_for_a_closes_publication_through_the_view() {
    for (last_close, ends_turn) in [(false, true), (true, true), (false, false)] {
        let mut f = fenced_fs();
        let me = std::process::id();
        let caller = Caller::new(0, 0, Some(me));
        let (ino, a, b) = two_descriptions(&f, &caller, "published");
        if ends_turn {
            try_lock(&f, &caller, ino, a, 0xa).unwrap();
        } else {
            // 0xa holds a lock on another file, none on this one, whose
            // grant stays cached here from an earlier turn.
            let (other, c, _) = two_descriptions(&f, &caller, "elsewhere");
            f.meta.locks().install_held(
                other,
                HeldGrant {
                    id: GrantId { node: 9, seq: 2 },
                    ..f.meta.locks().held(ino).unwrap()
                },
            );
            try_lock(&f, &caller, other, c, 0xa).unwrap();
        }
        f.write(&OpCtx::new(OpKind::Write, &caller), ino, a)
            .unwrap();
        // Not the holder from here on: the close's commit goes to the
        // core, which answers it when this test says so.
        f.fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
        let mut core = std::mem::replace(&mut f._core, tokio::sync::mpsc::unbounded_channel().1);
        let accepted = || {
            constellation_authority::ClientReply::Outcome(
                constellation_meta::MutateOutcome::Accepted {
                    epoch: 1,
                    records: Vec::new(),
                },
            )
        };
        let before = f.meta.locks().stats().predecessor_waits;
        std::thread::scope(|s| {
            let close = s.spawn(|| {
                if last_close {
                    release(&f, &caller, ino, a);
                } else {
                    Blocking::run(|r| {
                        f.fs.flush(
                            &OpCtx::new(OpKind::Flush, &caller),
                            ino,
                            a,
                            LockOwner(0xa),
                            r,
                        )
                    })
                    .unwrap();
                }
            });
            let started = Instant::now();
            let mut lock = None;
            let mut held = None;
            loop {
                match core.try_recv() {
                    Ok(SyncRequest::DrainInode { reply, .. }) => reply.send(Ok(())).unwrap(),
                    Ok(SyncRequest::Submit { reply, .. }) if held.is_none() && lock.is_none() => {
                        // The commit is on its way, the lock already gone.
                        assert!(f.meta.locks().local_locks(ino).is_empty());
                        held = Some(reply);
                        lock = Some(s.spawn(|| try_lock(&f, &caller, ino, b, 0xb)));
                    }
                    Ok(SyncRequest::Submit { reply, .. }) => reply.send(accepted()).unwrap(),
                    Ok(_) => {}
                    Err(_) if close.is_finished() && held.is_none() => break,
                    Err(_) => {
                        assert!(started.elapsed() < ANSWER, "the close is stuck");
                        let waiting = f.meta.locks().stats().predecessor_waits == before + 1;
                        let answered = lock.as_ref().is_some_and(|l| l.is_finished());
                        if held.is_some() && (waiting || answered) {
                            // The lock request waits for the publication
                            // (or was answered without): answer the commit.
                            assert_eq!(answered, !ends_turn, "waits only behind its turn's close");
                            held.take().unwrap().send(accepted()).unwrap();
                        }
                        std::thread::sleep(Duration::from_micros(200));
                    }
                }
            }
            let lock = lock.expect("the close forwarded its commit");
            assert_eq!(
                lock.join().unwrap(),
                Ok(()),
                "granted (last close: {last_close}, ends a turn: {ends_turn})"
            );
        });
        assert_eq!(
            f.meta.locks().stats().predecessor_waits,
            before + u64::from(ends_turn)
        );
        unlock_range(&f, &caller, ino, b, 0xb);
    }
}

/// Whether `h` finished: a thread that waits for what the test has not
/// done yet does not, however long it is given.
fn done_soon<T>(h: &std::thread::ScopedJoinHandle<'_, T>) -> bool {
    let started = Instant::now();
    while !h.is_finished() && started.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(1));
    }
    h.is_finished()
}

/// A close that ends its caller's turn under `--write-mode through`, on
/// the holder: its commit is local and answered at once, then the close
/// waits for the file's chunks to reach S3 (held back here). The turn's
/// publication is that commit (`crate::locks::begin_close`): while the
/// upload still waits, a non-blocking lock of the next turn is granted
/// with no predecessor wait, and a write of the file goes on (the file's
/// operation lock ended with the commit too). Both used to wait for the
/// upload — the lock up to the close wait, then `EAGAIN` with no lock in
/// the way; every op on the file for the whole upload.
#[test]
fn a_new_turn_does_not_wait_for_a_closes_upload() {
    let mut f = fenced_fs();
    f.fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    let me = std::process::id();
    let caller = Caller::new(0, 0, Some(me));
    let (ino, a, b) = two_descriptions(&f, &caller, "uploading");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    f.write(&OpCtx::new(OpKind::Write, &caller), ino, a)
        .unwrap();
    let mut core = std::mem::replace(&mut f._core, tokio::sync::mpsc::unbounded_channel().1);
    let before = f.meta.locks().stats().predecessor_waits;
    std::thread::scope(|s| {
        let close = s.spawn(|| {
            Blocking::run(|r| {
                f.fs.flush(
                    &OpCtx::new(OpKind::Flush, &caller),
                    ino,
                    a,
                    LockOwner(0xa),
                    r,
                )
            })
        });
        let started = Instant::now();
        let drained = loop {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { ino: i, reply, .. }) if i == ino => break reply,
                Ok(_) => {}
                Err(_) => {
                    assert!(
                        started.elapsed() < ANSWER,
                        "the close never asked for its drain"
                    );
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        assert!(
            f.meta.locks().local_locks(ino).is_empty(),
            "the close dropped its caller's lock"
        );
        let lock = s.spawn(|| try_lock(&f, &caller, ino, b, 0xb));
        let locked = done_soon(&lock);
        let write = s.spawn(|| f.write(&OpCtx::new(OpKind::Write, &caller), ino, b));
        let wrote = done_soon(&write);
        // Answered whatever happened: a write still waiting never ends.
        drained.send(Ok(())).unwrap();
        close.join().unwrap().unwrap();
        assert!(locked, "the next turn's lock waited for the upload");
        assert_eq!(lock.join().unwrap(), Ok(()), "granted during the upload");
        assert!(wrote, "a write waited for the same file's upload");
        write.join().unwrap().unwrap();
    });
    assert_eq!(
        f.meta.locks().stats().predecessor_waits,
        before,
        "the next turn did not wait for the closed turn's upload"
    );
    unlock_range(&f, &caller, ino, b, 0xb);
}

/// Every op a process issues while it holds a lock carries the lock's
/// grant (the fencing token is per process), so another thread's op —
/// a slow `fsync` of another file, or, through xcheckfs, which mirrors
/// every application through one process, any application's — can still
/// be in flight under the grant when the turn ends. It is concurrent with
/// the unlock (its caller has no answer yet), and the next turn does not
/// wait for it: a non-blocking lock nobody else holds is granted at once.
/// It used to wait for the op up to the close wait, then answer `EAGAIN`
/// with no lock in the way (xcheckfs: `setlk` OK on ext4, conflict here,
/// under load; one process, 40 of 5400 `F_SETLK`s beside a thread
/// writing and fsyncing another file).
#[test]
fn a_non_blocking_lock_does_not_wait_for_another_threads_unanswered_op() {
    let f = fenced_fs();
    let me = std::process::id();
    let caller = Caller::new(0, 0, Some(me));
    let (ino, a, b) = two_descriptions(&f, &caller, "concurrent");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    let locks = f.fs.cluster_locks().unwrap().clone();
    let (tagged, in_flight) = std::sync::mpsc::channel();
    let (answered, done) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|s| {
        // The other thread's op, tagged with the grant while 0xa held its
        // lock, unanswered until the lock request below is.
        s.spawn(move || {
            let _scope = locks.tag_scope(Some(me), Some(0xa), None);
            crate::locks::current_tag().unwrap();
            tagged.send(()).unwrap();
            let _ = done.recv_timeout(Duration::from_secs(10));
        });
        in_flight.recv().unwrap();
        unlock_range(&f, &caller, ino, a, 0xa);
        assert!(f.meta.locks().local_locks(ino).is_empty());
        let started = Instant::now();
        let r = try_lock(&f, &caller, ino, b, 0xb);
        let took = started.elapsed();
        answered.send(()).unwrap();
        assert_eq!(r, Ok(()), "F_SETLK with no lock in the way");
        assert!(
            took < crate::locks::close_wait(),
            "granted without waiting for the unanswered op: {took:?}"
        );
    });
    unlock_range(&f, &caller, ino, b, 0xb);
    release(&f, &caller, ino, a);
    release(&f, &caller, ino, b);
}

/// An op that ended in doubt may still execute at the minter, which
/// honours the grant, after the next turn's writes: its grant is pinned
/// from the moment it was found in doubt, before its answer lets its
/// caller unlock — not only once its scope ends — and a new turn waits
/// for the pin (a non-blocking one answers `EAGAIN` after the close wait).
#[test]
fn a_new_turn_waits_for_an_op_in_doubt_before_its_scope_ends() {
    let f = fenced_fs();
    let me = std::process::id();
    let caller = Caller::new(0, 0, Some(me));
    let (ino, a, b) = two_descriptions(&f, &caller, "doubt");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    let locks = f.fs.cluster_locks().unwrap().clone();
    let (tagged, in_doubt) = std::sync::mpsc::channel();
    let (answered, done) = std::sync::mpsc::channel::<()>();
    std::thread::scope(|s| {
        s.spawn(move || {
            let _scope = locks.tag_scope(Some(me), Some(0xa), None);
            crate::locks::current_tag().unwrap();
            crate::locks::note_tag_in_doubt(None);
            tagged.send(()).unwrap();
            let _ = done.recv_timeout(Duration::from_secs(10));
        });
        in_doubt.recv().unwrap();
        unlock_range(&f, &caller, ino, a, 0xa);
        let started = Instant::now();
        let r = try_lock(&f, &caller, ino, b, 0xb);
        let took = started.elapsed();
        answered.send(()).unwrap();
        assert_eq!(code(r), Code::Again, "the op in doubt may still land");
        assert!(
            took >= crate::locks::close_wait(),
            "refused after waiting for the pin, not at once: {took:?}"
        );
    });
    release(&f, &caller, ino, a);
    release(&f, &caller, ino, b);
}

/// The review's must-fix: a description whose descriptors keep being
/// closed (`exec 9>lock; flock -n 9 || exit; while :; do cmd; done` —
/// each child's exit flushes descriptor 9) renews its close window with
/// every `FLUSH`. A conflicting non-blocking request (or test) is still
/// refused within its own bound, not held for as long as the closes go
/// on.
#[test]
fn closes_that_keep_coming_do_not_hold_a_request_past_its_bound() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "renewed");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    close(&f, &caller, ino, a);
    let window = crate::locks::close_wait();
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                std::thread::sleep(window / 4);
                close(&f, &caller, ino, a);
            }
        });
        let started = Instant::now();
        let refused = code(try_lock(&f, &caller, ino, b, 0xb));
        let took_lock = started.elapsed();
        let started = Instant::now();
        let tested = test_lock(&f, &caller, ino, b, 0xb);
        let took_test = started.elapsed();
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(refused, Code::Again);
        assert!(matches!(tested, LockStatus::Locked { .. }));
        for took in [took_lock, took_test] {
            assert!(
                took < window + 2 * SECOND,
                "bounded by the request's own deadline: {took:?}"
            );
        }
    });
    release(&f, &caller, ino, a);
}

/// An unlock or a test through the description shows it open: a
/// conflicting request is refused without waiting out the close window.
#[test]
fn an_unlock_or_a_test_through_the_description_ends_its_close_window() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "shown-open");
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    let window = crate::locks::close_wait();
    for through in ["unlock", "test"] {
        close(&f, &caller, ino, a);
        if through == "unlock" {
            // Of a range the lock does not cover: the lock stays.
            Blocking::run(|r| {
                f.fs.lock_release(
                    &OpCtx::new(OpKind::LockRelease, &caller),
                    ino,
                    a,
                    LockOwner(0xa),
                    LockRange {
                        start: 100,
                        end: 109,
                    },
                    r,
                )
            })
            .unwrap();
        } else {
            assert_eq!(test_lock(&f, &caller, ino, a, 0xa), LockStatus::Unlocked);
        }
        let started = Instant::now();
        assert_eq!(code(try_lock(&f, &caller, ino, b, 0xb)), Code::Again);
        assert!(
            started.elapsed() < window,
            "{through}: {:?}",
            started.elapsed()
        );
    }
    release(&f, &caller, ino, a);
}

/// A view served by a single worker (`FrontendCaps::single_worker`)
/// waits for no closing description: its `RELEASE` is queued before the
/// next request and served first, and a wait would hold the one worker
/// that serves it. A just-closed description's lock is refused at once.
#[test]
fn a_single_worker_does_not_wait_for_a_closing_description() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "one-worker");
    f.fs.frontend_negotiated(&FrontendCaps {
        single_worker: true,
        ..f.fs.caps.clone()
    });
    try_lock(&f, &caller, ino, a, 0xa).unwrap();
    close(&f, &caller, ino, a);
    let window = crate::locks::close_wait();
    let started = Instant::now();
    assert_eq!(code(try_lock(&f, &caller, ino, b, 0xb)), Code::Again);
    assert!(
        matches!(
            test_lock(&f, &caller, ino, b, 0xb),
            LockStatus::Locked { .. }
        ),
        "the description is not released yet"
    );
    assert!(
        started.elapsed() < window,
        "no wait: {:?}",
        started.elapsed()
    );
    release(&f, &caller, ino, a);
    try_lock(&f, &caller, ino, b, 0xb).unwrap();
    release(&f, &caller, ino, b);
}

/// A lock of `owner` through `fh`, `write` or not, on `[start, end]`.
fn lock_range(
    f: &Fenced,
    caller: &Caller,
    ino: Ino,
    fh: Fh,
    owner: u64,
    write: bool,
    (start, end): (u64, u64),
) -> VfsResult<()> {
    Blocking::run(|r| {
        f.fs.lock_acquire(
            &OpCtx::new(OpKind::LockAcquire, caller),
            ino,
            fh,
            LockSpec {
                owner: LockOwner(owner),
                range: LockRange { start, end },
                kind: if write {
                    LockKind::Write
                } else {
                    LockKind::Read
                },
                pid: 0,
            },
            false,
            r,
        )
    })
}

/// Finding 12 (xcheckfs, seed 77, op 3161): a description holding
/// `W[48,48]` is closed, and before its `RELEASE` arrives another owner
/// tests `W[43,66]`, which another description's live `R[53,EOF]` is in
/// the way of too. The test does not wait (a live lock is in the way),
/// and it named the closing description's lock, the first in the table,
/// where Linux, which dropped that one at the close, names the live one.
#[test]
fn a_test_names_a_live_lock_before_one_whose_release_is_on_its_way() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "going");
    let c = f.open_write(&caller, ino).unwrap().fh;
    lock_range(&f, &caller, ino, a, 0xa, true, (48, 48)).unwrap();
    lock_range(&f, &caller, ino, c, 0xc, false, (53, u64::MAX >> 1)).unwrap();
    close(&f, &caller, ino, a);
    let started = Instant::now();
    let found = Blocking::run(|r| {
        f.fs.lock_test(
            &OpCtx::new(OpKind::LockTest, &caller),
            ino,
            b,
            LockSpec {
                owner: LockOwner(0xb),
                range: LockRange { start: 43, end: 66 },
                kind: LockKind::Write,
                pid: 0,
            },
            r,
        )
    })
    .unwrap();
    assert!(
        matches!(
            found,
            LockStatus::Locked {
                range: LockRange { start: 53, .. },
                kind: LockKind::Read,
                ..
            }
        ),
        "{found:?}"
    );
    assert!(
        started.elapsed() < crate::locks::close_wait(),
        "a live lock is in the way: no wait"
    );
    release(&f, &caller, ino, a);
    release(&f, &caller, ino, c);
}

/// Finding 12, the other cause: the kernel names an OFD owner after its
/// `struct file`, and a description opened right after another's last
/// close can get its address, and so its owner id, before that one's
/// `RELEASE` arrives. Its first lock moved the owner to the new handle,
/// with the closed description's locks still under it (merged with the
/// new one's): the old `RELEASE` then found nothing of the owner's to
/// drop, and they stayed, held by nobody on Linux, until the new
/// description was released. The request now waits for that `RELEASE`.
#[test]
fn a_reused_owner_id_does_not_adopt_the_closed_descriptions_locks() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "reused");
    lock_range(&f, &caller, ino, a, 0xa, false, (4, 17)).unwrap();
    close(&f, &caller, ino, a);
    // The new description, at the old one's address: the same owner id.
    let c = f.open_write(&caller, ino).unwrap().fh;
    std::thread::scope(|s| {
        s.spawn(|| {
            std::thread::sleep(Duration::from_millis(20));
            release(&f, &caller, ino, a);
        });
        lock_range(&f, &caller, ino, c, 0xa, false, (13, 20)).unwrap();
    });
    let held: Vec<_> = f
        .meta
        .locks()
        .local_locks(ino)
        .iter()
        .map(|l| (l.owner, l.start, l.end))
        .collect();
    assert_eq!(held, [(0xa, 13, 20)], "only the new description's lock");
    lock_range(&f, &caller, ino, b, 0xb, true, (4, 12)).expect("nothing held there any more");
    release(&f, &caller, ino, b);
    release(&f, &caller, ino, c);
}

/// A POSIX owner locks through several descriptions of a file, and
/// another process's close of one of them (a child's copy) is followed by
/// no `RELEASE`: its next lock through another description waits out
/// the close window at most, then goes on with every lock kept.
#[test]
fn a_posix_owner_keeps_its_locks_when_another_process_closes_a_shared_description() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, b) = two_descriptions(&f, &caller, "shared");
    lock_range(&f, &caller, ino, a, 0xa, true, (0, 9)).unwrap();
    close(&f, &caller, ino, a);
    let started = Instant::now();
    lock_range(&f, &caller, ino, b, 0xa, true, (30, 39)).unwrap();
    assert!(
        started.elapsed() < crate::locks::close_wait() + 2 * SECOND,
        "bounded: {:?}",
        started.elapsed()
    );
    let held: Vec<_> = f
        .meta
        .locks()
        .local_locks(ino)
        .iter()
        .map(|l| (l.owner, l.start, l.end))
        .collect();
    assert_eq!(held, [(0xa, 0, 9), (0xa, 30, 39)]);
    release(&f, &caller, ino, a);
    release(&f, &caller, ino, b);
}

/// The `RELEASE` of `fh` naming its `flock` owner
/// (`FUSE_RELEASE_FLOCK_UNLOCK`).
fn release_flock(f: &Fenced, caller: &Caller, ino: Ino, fh: Fh, owner: u64) {
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, caller),
            ino,
            fh,
            OpenFlags::WRITE,
            Some(LockOwner(owner)),
            r,
        )
    })
    .unwrap();
}

/// [`a_late_release_spares_a_reused_owners_new_lock`] for `flock`: the
/// late `RELEASE` names the owner itself (`FUSE_RELEASE_FLOCK_UNLOCK`),
/// and it dropped the new description's lock under that id.
#[test]
fn a_late_flock_release_spares_a_reused_owners_new_lock() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, old, new) = two_descriptions(&f, &caller, "reuse-flock");
    lock_range(&f, &caller, ino, old, 0x5a, true, (0, u64::MAX >> 1)).unwrap();
    lock_range(&f, &caller, ino, new, 0x5a, true, (0, u64::MAX >> 1)).unwrap();
    release_flock(&f, &caller, ino, old, 0x5a);
    assert_eq!(
        f.meta.locks().local_locks(ino).len(),
        1,
        "the new description keeps its lock"
    );
    release_flock(&f, &caller, ino, new, 0x5a);
    assert!(f.meta.locks().local_locks(ino).is_empty());
}

/// `flock(fd1, LOCK_EX); flock(fd1, LOCK_UN); close(fd1); fd2 =
/// open(same file); flock(fd2, LOCK_EX)` with `fd2`'s description at
/// `fd1`'s address: the owner holds nothing at the close, so the new
/// lock does not wait, and `fd1`'s late `RELEASE`, naming the same
/// owner, dropped the live lock, which another process could then take.
#[test]
fn an_unlocked_closed_descriptions_late_release_spares_the_new_flock() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, fd1, other) = two_descriptions(&f, &caller, "unlocked-reuse");
    let whole = (0, u64::MAX >> 1);
    lock_range(&f, &caller, ino, fd1, 0x5a, true, whole).unwrap();
    Blocking::run(|r| {
        f.fs.lock_release(
            &OpCtx::new(OpKind::LockRelease, &caller),
            ino,
            fd1,
            LockOwner(0x5a),
            LockRange {
                start: whole.0,
                end: whole.1,
            },
            r,
        )
    })
    .unwrap();
    close(&f, &caller, ino, fd1);
    let fd2 = f.open_write(&caller, ino).unwrap().fh;
    let started = Instant::now();
    lock_range(&f, &caller, ino, fd2, 0x5a, true, whole).unwrap();
    assert!(
        started.elapsed() < crate::locks::close_wait(),
        "nothing held at the close: no wait ({:?})",
        started.elapsed()
    );
    release_flock(&f, &caller, ino, fd1, 0x5a);
    assert_eq!(
        f.meta.locks().local_locks(ino).len(),
        1,
        "fd2 keeps its lock"
    );
    assert_eq!(
        code(lock_range(&f, &caller, ino, other, 0x77, true, whole)),
        Code::Again,
        "and nobody else gets it"
    );
    release_flock(&f, &caller, ino, fd2, 0x5a);
    release(&f, &caller, ino, other);
}

/// A copy is a run of writes, fenced step by step (`view::copy`): a lock
/// on its destination whose grant lapses between two steps ends it short
/// (the node's lock fence, for any caller), and so does the caller's own
/// grant lapsing on another file (the owner fence) — the bytes answered
/// are the ones written before.
#[test]
fn a_grant_lapsing_between_a_copys_steps_ends_it_short() {
    let f = fenced_fs();
    let me = std::process::id();
    let committer = Caller::new(0, 0, Some(me));
    let other = Caller::new(0, 0, Some(std::os::unix::process::parent_id()));
    let root = Caller::root();
    let cs = u64::from(f.fs.chunk_size);
    let (src, so) = f.create(&root, ROOT_INO, "src").unwrap();
    Blocking::run(|r| {
        f.fs.write(
            &OpCtx::new(OpKind::Write, &root),
            src.attr.ino,
            so.fh,
            0,
            WriteData::Borrowed(b"0123456789abcdefghij"),
            OpenFlags::WRITE,
            r,
        )
    })
    .unwrap();
    let copy = |caller: &Caller, dst: Ino, fh: Fh| {
        Blocking::run(|r| {
            f.fs.copy_file_range(
                &OpCtx::new(OpKind::CopyFileRange, caller),
                src.attr.ino,
                so.fh,
                0,
                dst,
                fh,
                cs - 10,
                20,
                constellation_vfs::CopyFlags::empty(),
                r,
            )
        })
    };
    let size = |ino| f.fs.current_attr(ino).unwrap().unwrap().size;

    // The destination's own lock lapses: the lock fence.
    let (locked, lo) = f.create(&root, ROOT_INO, "locked").unwrap();
    f.lock(locked.attr.ino, me, crate::locks::now().honour.plus(60_000));
    let id = f.meta.locks().held(locked.attr.ino).unwrap().id;
    let (meta, ino) = (f.meta.clone(), locked.attr.ino);
    let hook = super::vfs_tests::BetweenSteps::set(move |_| {
        assert!(meta.locks().lost(ino, id, crate::locks::now()));
    });
    assert_eq!(copy(&other, locked.attr.ino, lo.fh).unwrap(), 10);
    drop(hook);
    assert_eq!(size(locked.attr.ino), cs);

    // The caller's grant on another file lapses: the owner fence.
    let f = fenced_fs();
    let (src2, so2) = f.create(&root, ROOT_INO, "src").unwrap();
    Blocking::run(|r| {
        f.fs.write(
            &OpCtx::new(OpKind::Write, &root),
            src2.attr.ino,
            so2.fh,
            0,
            WriteData::Borrowed(b"0123456789abcdefghij"),
            OpenFlags::WRITE,
            r,
        )
    })
    .unwrap();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (obj, oo) = f.create(&root, ROOT_INO, "obj").unwrap();
    f.lock(turn.attr.ino, me, crate::locks::now().honour.plus(60_000));
    let id = f.meta.locks().held(turn.attr.ino).unwrap().id;
    let (meta, ino) = (f.meta.clone(), turn.attr.ino);
    let hook = super::vfs_tests::BetweenSteps::set(move |_| {
        assert!(meta.locks().lost(ino, id, crate::locks::now()));
    });
    let n = Blocking::run(|r| {
        f.fs.copy_file_range(
            &OpCtx::new(OpKind::CopyFileRange, &committer),
            src2.attr.ino,
            so2.fh,
            0,
            obj.attr.ino,
            oo.fh,
            cs - 10,
            20,
            constellation_vfs::CopyFlags::empty(),
            r,
        )
    })
    .unwrap();
    drop(hook);
    assert_eq!(n, 10);
    assert_eq!(f.fs.current_attr(obj.attr.ino).unwrap().unwrap().size, cs);
}

// ---- plan 43 F-b: a non-blocking lock request waits for an owner's grace ----

/// What the core's lock path answers a request, in order (the last one
/// again for any further request).
#[derive(Clone)]
enum Scripted {
    /// "Nothing conflicts, ask again in this many ms."
    Wait(u64),
    /// [`Self::Wait`] for the first `times` requests for each inode, whatever
    /// order they come in; the script's next entry answers every later one
    /// (and this entry stays the current one). A script that is read in
    /// arrival order gives a request's second attempt another request's
    /// first, when the test thread is slow to ask them.
    WaitEach {
        ms: u64,
        times: usize,
    },
    WouldBlock,
    /// Installs a grant on the inode, then grants.
    Grant,
    /// Answers `Granted` and installs nothing: a core granting what the
    /// local tables refuse.
    GrantNothing,
    /// Takes this many ms to answer `WouldBlock`, other requests asked
    /// meanwhile taking their own: a core asking an owner that is gone, a
    /// few times, before it says so.
    Slow(u64),
    /// Waits until the test opens the gate, then installs a grant and
    /// grants.
    GrantWhenOpen(Gate),
}

/// A step of a scripted core that waits for the test.
#[derive(Clone, Default)]
struct Gate(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);

impl Gate {
    fn open(&self) {
        *self.0 .0.lock().unwrap() = true;
        self.0 .1.notify_all();
    }

    /// Returns once the gate is open, or after a long while (a test that
    /// never opens it fails by its own assertions, not by a hang).
    fn wait(&self) {
        let open = self.0 .0.lock().unwrap();
        let _ = self
            .0
             .1
            .wait_timeout_while(open, 30 * SECOND, |open| !*open)
            .unwrap();
    }
}

/// The replica gets to the position of a [`Scripted::GrantWhenOpen`] grant.
fn reach_the_grants_position(f: &Fenced) {
    let nothing = constellation_meta::TouchSet::default();
    f.meta.apply_segment(1, 1, &[], &nothing).unwrap();
}

/// A stand-in for the core: answers each `SyncRequest::Lock` from
/// `script`, noting whether the request was `blocking`.
fn script_core(
    f: &mut Fenced,
    ino: Ino,
    script: Vec<Scripted>,
) -> Arc<std::sync::Mutex<Vec<bool>>> {
    script_core_waits(f, ino, script).0
}

/// What a scripted core saw: per request, whether it was `blocking`, and
/// the `waited_ms` it carried.
type Seen = (
    Arc<std::sync::Mutex<Vec<bool>>>,
    Arc<std::sync::Mutex<Vec<u64>>>,
);

/// [`script_core`], and the `waited_ms` each request carried.
fn script_core_waits(f: &mut Fenced, ino: Ino, script: Vec<Scripted>) -> Seen {
    let (_dead, closed) = tokio::sync::mpsc::unbounded_channel();
    let mut rx = std::mem::replace(&mut f._locks_core, closed);
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    let waits = Arc::new(std::sync::Mutex::new(Vec::new()));
    let waited_log = waits.clone();
    let meta = f.meta.clone();
    std::thread::spawn(move || {
        let mut n = 0;
        let mut asked = std::collections::HashMap::<Ino, usize>::new();
        while let Some(req) = rx.blocking_recv() {
            let SyncRequest::Lock {
                blocking,
                waited_ms,
                reply,
                ino: asked_ino,
                ..
            } = req
            else {
                continue;
            };
            log.lock().unwrap().push(blocking);
            waited_log.lock().unwrap().push(waited_ms);
            let mut step = script[n.min(script.len() - 1)].clone();
            if let Scripted::WaitEach { ms, times } = step {
                let c = asked.entry(asked_ino).or_default();
                step = if *c < times {
                    *c += 1;
                    Scripted::Wait(ms)
                } else {
                    script[(n + 1).min(script.len() - 1)].clone()
                };
            } else {
                n += 1;
            }
            let answer = match step {
                Scripted::Wait(retry_ms) => constellation_authority::LockAnswer::Wait { retry_ms },
                Scripted::WaitEach { .. } => unreachable!("answered above"),
                Scripted::WouldBlock => constellation_authority::LockAnswer::WouldBlock,
                Scripted::Slow(ms) => {
                    // (Asked meanwhile, the core takes the next request:
                    // each is answered after its own wait.)
                    std::thread::spawn(move || {
                        std::thread::sleep(std::time::Duration::from_millis(ms));
                        let _ = reply.send(constellation_authority::LockAnswer::WouldBlock);
                    });
                    continue;
                }
                Scripted::GrantNothing => constellation_authority::LockAnswer::Granted {
                    position: constellation_meta::Position::ZERO,
                },
                Scripted::Grant | Scripted::GrantWhenOpen(_) => {
                    let position = match &step {
                        Scripted::GrantWhenOpen(gate) => {
                            gate.wait();
                            constellation_meta::Position {
                                seq: 1,
                                ..constellation_meta::Position::ZERO
                            }
                        }
                        _ => constellation_meta::Position::ZERO,
                    };
                    let now = crate::locks::now().honour;
                    meta.locks().install_held(
                        ino,
                        HeldGrant {
                            id: GrantId { node: 9, seq: 1 },
                            mode: LockMode::Exclusive,
                            until: now.plus(60_000),
                            renew_at: now.plus(30_000),
                            owner: 9,
                            recalled: false,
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
                    constellation_authority::LockAnswer::Granted { position }
                }
            };
            let _ = reply.send(answer);
        }
    });
    (seen, waits)
}

/// Reports who answered the op, and when.
struct Reports(std::sync::mpsc::Sender<(Result<(), Code>, Option<String>, std::time::Instant)>);

impl constellation_vfs::Responder<()> for Reports {
    fn done(self, result: VfsResult<()>) {
        let _ = self.0.send((
            result.map_err(|e| e.code()),
            std::thread::current().name().map(String::from),
            std::time::Instant::now(),
        ));
    }
}

type Answer = (Result<(), Code>, Option<String>, std::time::Instant);

/// [`Reports`] of a frontend that cannot hold one more waiting request
/// (`Responder::begin_wait` refuses: a ring queue's lock-wait budget is
/// spent).
struct RefusesToWait(Reports);

impl constellation_vfs::Responder<()> for RefusesToWait {
    fn done(self, result: VfsResult<()>) {
        self.0.done(result);
    }

    fn begin_wait(&mut self) -> constellation_vfs::WaitStart {
        constellation_vfs::WaitStart::Refused
    }
}

/// [`Reports`] of a frontend that registers the wait for its caller's
/// signal at `begin_wait` (a lazy registration), by this token.
struct RegistersAtWait(
    Reports,
    constellation_vfs::CancelToken,
    Arc<std::sync::atomic::AtomicUsize>,
);

impl constellation_vfs::Responder<()> for RegistersAtWait {
    fn done(self, result: VfsResult<()>) {
        self.0.done(result);
    }

    /// Registered once, however often it is asked: a repeated call is the
    /// same registration (`Responder::begin_wait`'s contract), and a request
    /// whose core is slow asks late and again when it hands its wait over.
    fn begin_wait(&mut self) -> constellation_vfs::WaitStart {
        let _ = self.2.compare_exchange(
            0,
            1,
            std::sync::atomic::Ordering::SeqCst,
            std::sync::atomic::Ordering::SeqCst,
        );
        constellation_vfs::WaitStart::Held(Some(self.1.clone()))
    }
}

impl Fenced {
    /// A non-blocking exclusive lock request on `ino`, asked of the view
    /// like a frontend does; the answer comes through the returned
    /// channel. `cancel`: the op's cancellation.
    fn lock_nb(
        &self,
        ino: Ino,
        cancel: Option<&constellation_vfs::CancelToken>,
    ) -> std::sync::mpsc::Receiver<Answer> {
        self.lock_nb_with(ino, Fh(ino), cancel, Box::new(Reports))
    }

    /// [`Self::lock_nb`] from the description `fh`, with the responder
    /// `make` builds around the reporter.
    fn lock_nb_with<R: constellation_vfs::Responder<()>>(
        &self,
        ino: Ino,
        fh: Fh,
        cancel: Option<&constellation_vfs::CancelToken>,
        make: Box<dyn FnOnce(std::sync::mpsc::Sender<Answer>) -> R>,
    ) -> std::sync::mpsc::Receiver<Answer> {
        let (tx, rx) = std::sync::mpsc::channel();
        let caller = Caller::new(0, 0, Some(std::process::id()));
        let mut cx = OpCtx::new(OpKind::LockAcquire, &caller);
        if let Some(cancel) = cancel {
            cx = cx.with_cancel(cancel);
        }
        self.fs.lock_acquire(
            &cx,
            ino,
            fh,
            LockSpec {
                owner: LockOwner(TURN_OWNER + 7),
                range: LockRange {
                    start: 0,
                    end: u64::MAX,
                },
                kind: LockKind::Write,
                pid: std::process::id(),
            },
            false,
            make(tx),
        );
        rx
    }
}

const SECOND: std::time::Duration = std::time::Duration::from_secs(1);

/// How long a test waits for something that must happen. A bound for a
/// product that hangs, not a measure of how soon it happens: a wait that is
/// met returns at once, and a loaded host may take its time.
const ANSWER: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether `cond` held within [`ANSWER`].
fn wait_for(mut cond: impl FnMut() -> bool) -> bool {
    let until = std::time::Instant::now() + ANSWER;
    while !cond() {
        if std::time::Instant::now() >= until {
            return false;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    true
}

/// The core answers a non-blocking request "nothing conflicts, ask again"
/// (a grace): the call returns at once, without an answer, and the waiting
/// is done by a `lock-wait` pool thread, which asks again until it is
/// granted. Neither the calling worker nor (over a ring) an offload thread
/// is held for the grace: the pool thread is. On c9bee29 the core answered
/// `WouldBlock`, the view `EAGAIN` at once.
#[test]
fn a_nonblocking_lock_in_a_grace_does_not_hold_the_calling_thread() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "graced").unwrap();
    let ino = file.attr.ino;
    // The core grants the third time it is asked, once the test lets it: a
    // call that held its thread for the grace would not return before.
    let gate = Gate::default();
    let seen = script_core(
        &mut f,
        ino,
        vec![
            Scripted::Wait(200),
            Scripted::Wait(200),
            Scripted::GrantWhenOpen(gate.clone()),
        ],
    );
    let started = std::time::Instant::now();
    let rx = f.lock_nb(ino, None);
    assert!(rx.try_recv().is_err(), "no answer yet");
    reach_the_grants_position(&f);
    gate.open();
    let (result, thread, at) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Ok(()));
    assert_eq!(thread.as_deref(), Some("lock-wait"));
    assert!(
        at.duration_since(started) >= std::time::Duration::from_millis(400),
        "waited the two intervals it was told: {:?}",
        at.duration_since(started)
    );
    assert_eq!(*seen.lock().unwrap(), vec![false, false, false]);
    let stats = f.meta.locks().stats();
    assert_eq!(stats.grace_waits, 1);
    assert!(stats.grace_wait_ms_total >= 400, "{stats:?}");
    assert_eq!(stats.grace_wait_gave_up, 0);
}

/// Waiting for a grace spends no attempt: more answers than the rounds a
/// request that keeps losing to recalls gets (`TRY_ROUNDS`) still end in
/// the grant.
#[test]
fn waiting_for_a_grace_is_no_lost_round() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "many").unwrap();
    let ino = file.attr.ino;
    let mut script = vec![Scripted::Wait(10); 9];
    script.push(Scripted::Grant);
    script_core(&mut f, ino, script);
    let rx = f.lock_nb(ino, None);
    let (result, _, _) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Ok(()));
}

/// A signal ends the wait: the op's cancellation answers `EINTR`, within
/// a slice, holding nothing.
#[test]
fn a_cancellation_ends_a_graced_wait_with_eintr() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "signalled").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::Wait(10_000)]);
    let cancel = constellation_vfs::CancelToken::new();
    let rx = f.lock_nb(ino, Some(&cancel));
    assert!(rx.recv_timeout(SECOND / 5).is_err(), "waiting");
    let cancelled = std::time::Instant::now();
    cancel.cancel();
    let (result, thread, at) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Intr));
    assert_eq!(thread.as_deref(), Some("lock-wait"));
    // (A bound far under the 10 s the core said to wait, not a measure of
    // the slice: how soon a loaded host runs the pool thread is its own.)
    assert!(
        at.duration_since(cancelled) < 5 * SECOND,
        "ended by the signal, not by the core's interval: {:?}",
        at.duration_since(cancelled)
    );
    assert!(f.meta.locks().local_locks(ino).is_empty());
    assert_eq!(f.meta.locks().stats().grace_wait_gave_up, 0);
}

/// How long a scripted core takes to answer a request it was told to be slow
/// for: a signal that ends the request is told from the core's answer by
/// ending it sooner than half of this.
const SLOW_CORE: std::time::Duration = std::time::Duration::from_secs(5);

/// Plan 43 C7-F F-b N2: a signal ends a request whose first attempt is in
/// flight against a core that does not answer for seconds (it asks an owner
/// that is gone, a few times, before it says so) within a slice of the wait
/// for the answer, not after the round trip. The request registers for the
/// signal late, when the answer is slow (a request answered at once
/// registers nothing). On the landed F-b the wait for the core's answer was
/// a blocking receive: the signal was seen after the 5 s here.
#[test]
fn a_signal_ends_a_first_attempt_in_flight_against_a_slow_core() {
    let mut f = fenced_fs();
    let (file, opened) = f.create(&Caller::root(), ROOT_INO, "in_flight").unwrap();
    let ino = file.attr.ino;
    script_core(
        &mut f,
        ino,
        vec![Scripted::Slow(SLOW_CORE.as_millis() as u64)],
    );
    let token = constellation_vfs::CancelToken::new();
    let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (t, r) = (token.clone(), registered.clone());
    let (rx, took) = std::thread::scope(|s| {
        let call = s.spawn(|| {
            f.lock_nb_with(
                ino,
                opened.fh,
                None,
                Box::new(move |tx| RegistersAtWait(Reports(tx), t, r)),
            )
        });
        // The answer is slow: the request registers for the signal.
        assert!(
            wait_for(|| registered.load(std::sync::atomic::Ordering::SeqCst) == 1),
            "registered for the signal once the answer was slow"
        );
        assert!(!call.is_finished(), "the core has not answered");
        let cancelled = std::time::Instant::now();
        token.cancel();
        let rx = call.join().unwrap();
        (rx, cancelled.elapsed())
    });
    let (result, _, _) = rx.try_recv().expect("answered by the call");
    assert_eq!(result, Err(Code::Intr));
    assert!(
        took < SLOW_CORE / 2,
        "the signal ended the request, not the core's answer: {took:?}"
    );
    assert!(f.meta.locks().local_locks(ino).is_empty());
}

/// Plan 43 C7-F F-b N2 (review): a request its signal ended while the
/// core's answer was in flight leaves the core to answer nobody, and a grant
/// in that answer lands in the tables with nobody to wait for its floor
/// (what the previous holders wrote) or to drop the kernel's caches of the
/// file. The next request for the inode (here the application asking again
/// after its `EINTR`) takes its lock under that grant: it waits for the
/// floor first. Before, it found the grant held and took the lock at once.
#[test]
fn a_grant_that_lands_after_its_request_ended_is_waited_for_by_the_next() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "late_grant").unwrap();
    let ino = file.attr.ino;
    // The core holds the grant back until the request has been ended.
    let gate = Gate::default();
    let seen = script_core(&mut f, ino, vec![Scripted::GrantWhenOpen(gate.clone())]);
    let token = constellation_vfs::CancelToken::new();
    let rx = std::thread::scope(|s| {
        let call = s.spawn(|| f.lock_nb(ino, Some(&token)));
        assert!(
            wait_for(|| !seen.lock().unwrap().is_empty()),
            "the core has the request"
        );
        token.cancel();
        call.join().unwrap()
    });
    assert_eq!(
        rx.try_recv().expect("answered by the call").0,
        Err(Code::Intr)
    );
    // The grant lands for nobody.
    gate.open();
    assert!(
        wait_for(|| f.meta.locks().held(ino).is_some()),
        "the late grant is held"
    );
    assert_eq!(f.meta.session().observed().seq, 0, "nobody waited yet");
    let rx = f.lock_nb(ino, None);
    let early = rx.recv_timeout(std::time::Duration::from_millis(300));
    assert!(early.is_err(), "the replica is behind the grant: {early:?}");
    reach_the_grants_position(&f);
    let (result, _, _) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Ok(()));
    assert_eq!(
        f.meta.session().observed().seq,
        1,
        "the lock was taken under a grant whose floor nobody waited for"
    );
}

/// Plan 43 C7-F F-b N2: the same for a re-issue on the wait pool: its
/// attempt in flight against a slow core ends within a slice of the
/// signal (the pool thread then goes on to the next request).
#[test]
fn a_signal_ends_a_reissue_in_flight_against_a_slow_core() {
    let mut f = fenced_fs();
    let (file, opened) = f.create(&Caller::root(), ROOT_INO, "reissue").unwrap();
    let ino = file.attr.ino;
    let seen = script_core(
        &mut f,
        ino,
        vec![
            Scripted::Wait(50),
            Scripted::Slow(SLOW_CORE.as_millis() as u64),
        ],
    );
    let token = constellation_vfs::CancelToken::new();
    let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (t, r) = (token.clone(), registered.clone());
    let rx = f.lock_nb_with(
        ino,
        opened.fh,
        None,
        Box::new(move |tx| RegistersAtWait(Reports(tx), t, r)),
    );
    assert!(
        wait_for(|| seen.lock().unwrap().len() == 2),
        "the second attempt is in flight"
    );
    assert!(rx.try_recv().is_err(), "and unanswered");
    let cancelled = std::time::Instant::now();
    token.cancel();
    let (result, thread, at) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Intr));
    assert_eq!(thread.as_deref(), Some("lock-wait"));
    assert!(
        at.duration_since(cancelled) < SLOW_CORE / 2,
        "ended by the signal, not by the core's answer: {:?}",
        at.duration_since(cancelled)
    );
}

/// Past the bound the request gives up with `EAGAIN`, counted.
#[test]
fn a_graced_wait_past_its_bound_gives_up_with_eagain_and_is_counted() {
    let mut f = fenced_fs_waiting(SECOND / 3);
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "too_long").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::Wait(50)]);
    let started = std::time::Instant::now();
    let rx = f.lock_nb(ino, None);
    let (result, thread, at) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Again));
    assert_eq!(thread.as_deref(), Some("lock-wait"));
    let took = at.duration_since(started);
    assert!(took >= SECOND / 3, "{took:?}");
    let stats = f.meta.locks().stats();
    assert_eq!(stats.grace_waits, 1);
    assert_eq!(stats.grace_wait_gave_up, 1);
}

/// A known conflict is no wait: `EAGAIN` at once, on the calling thread.
#[test]
fn a_known_conflict_still_refuses_a_nonblocking_lock_at_once() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "held").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::WouldBlock]);
    let rx = f.lock_nb(ino, None);
    let (result, thread, _) = rx.try_recv().expect("answered before the call returned");
    assert_eq!(result, Err(Code::Again));
    assert_ne!(thread.as_deref(), Some("lock-wait"));
    assert_eq!(f.meta.locks().stats().grace_waits, 0);
}

/// A frontend that cannot answer from another thread waits inline, as it
/// does for a blocking lock.
#[test]
fn a_frontend_that_cannot_defer_waits_in_the_call() {
    let mut f = fenced_fs();
    f.fs.caps.deferrable = constellation_vfs::OpKindSet::EMPTY;
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "inline").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::Wait(100), Scripted::Grant]);
    let started = std::time::Instant::now();
    let rx = f.lock_nb(ino, None);
    let (result, thread, _) = rx.try_recv().expect("answered before the call returned");
    assert_eq!(result, Ok(()));
    assert_ne!(thread.as_deref(), Some("lock-wait"));
    assert!(started.elapsed() >= std::time::Duration::from_millis(100));
    assert_eq!(f.meta.locks().stats().grace_waits, 1);
}

/// Plan 43 F-b review F2: the frontend is told when a request is about to
/// wait (`Responder::begin_wait`), and the wait begins only if it may hold
/// what it holds (over a ring, one of its queue's `depth - 1` entries that
/// lock waits may take, so one stays free for every other request of that
/// CPU). When it may not, the request is answered now, as it was before it
/// could wait: `EAGAIN`, on the calling thread, counted apart
/// (`grace_wait_refused_ring`), and the core is asked once.
#[test]
fn a_wait_the_frontend_cannot_hold_is_answered_at_once() {
    let mut f = fenced_fs();
    let (file, opened) = f.create(&Caller::root(), ROOT_INO, "refused").unwrap();
    let ino = file.attr.ino;
    let seen = script_core(&mut f, ino, vec![Scripted::Wait(100), Scripted::Grant]);
    let rx = f.lock_nb_with(
        ino,
        opened.fh,
        None,
        Box::new(|tx| RefusesToWait(Reports(tx))),
    );
    let (result, thread, _) = rx.try_recv().expect("answered before the call returned");
    assert_eq!(result, Err(Code::Again));
    assert_ne!(thread.as_deref(), Some("lock-wait"));
    assert_eq!(seen.lock().unwrap().len(), 1, "asked once, never again");
    let stats = f.meta.locks().stats();
    assert_eq!(stats.grace_wait_refused_ring, 1);
    assert_eq!(stats.grace_waits, 0, "it never waited");
    assert!(f.meta.locks().local_locks(ino).is_empty());
}

/// The wait is registered for the caller's signal when it begins, by the
/// token `begin_wait` returns, not by the request's context (a non-blocking
/// request carries none, so an answer at once registers nothing): the token
/// ends the wait `EINTR`, and a request answered at once never asks.
#[test]
fn a_wait_registers_for_signals_only_when_it_begins() {
    let mut f = fenced_fs();
    let (file, opened) = f.create(&Caller::root(), ROOT_INO, "late").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::Wait(10_000)]);
    let token = constellation_vfs::CancelToken::new();
    let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let r = registered.clone();
    let t = token.clone();
    let rx = f.lock_nb_with(
        ino,
        opened.fh,
        None,
        Box::new(move |tx| RegistersAtWait(Reports(tx), t, r)),
    );
    assert_eq!(registered.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(rx.try_recv().is_err(), "waiting");
    token.cancel();
    let (result, thread, _) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Intr));
    assert_eq!(thread.as_deref(), Some("lock-wait"));
    // Answered at once: never registered.
    let g = fenced_fs();
    let (file, opened) = g.create(&Caller::root(), ROOT_INO, "at_once").unwrap();
    let mut g = g;
    script_core(&mut g, file.attr.ino, vec![Scripted::WouldBlock]);
    let n = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let c = n.clone();
    let rx = g.lock_nb_with(
        file.attr.ino,
        opened.fh,
        None,
        Box::new(move |tx| RegistersAtWait(Reports(tx), constellation_vfs::CancelToken::new(), c)),
    );
    assert_eq!(rx.try_recv().expect("answered").0, Err(Code::Again));
    assert_eq!(n.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// Plan 43 F-b review F8: the waits of any number of requests are served
/// by a bounded pool of `lock-wait` threads, not a thread each. Forty
/// requests wait, ask again twice, and are all answered (here `EAGAIN`, a
/// conflict having appeared); the pool never had more than
/// `WAIT_POOL_THREADS` threads.
#[test]
fn many_waits_are_served_by_a_bounded_pool() {
    let mut f = fenced_fs();
    // A file each: every request is told to wait twice, whatever order the
    // core is asked in.
    let files: Vec<_> = (0..40)
        .map(|i| {
            let (file, opened) = f
                .create(&Caller::root(), ROOT_INO, &format!("crowd{i}"))
                .unwrap();
            (file.attr.ino, opened.fh)
        })
        .collect();
    script_core(
        &mut f,
        files[0].0,
        vec![
            Scripted::WaitEach { ms: 100, times: 2 },
            Scripted::WouldBlock,
        ],
    );
    let rxs: Vec<_> = files
        .iter()
        .map(|(ino, fh)| f.lock_nb_with(*ino, *fh, None, Box::new(Reports)))
        .collect();
    let locks = f.fs.cluster_locks().expect("cluster locks");
    let workers = locks.waits.threads();
    assert!(
        (1..=crate::locks::WAIT_POOL_THREADS).contains(&workers),
        "{workers} pool threads for 40 waits"
    );
    for rx in rxs {
        let (result, thread, _) = rx.recv_timeout(ANSWER).expect("answered");
        assert_eq!(result, Err(Code::Again));
        assert_eq!(thread.as_deref(), Some("lock-wait"));
    }
    assert!(locks.waits.threads() <= crate::locks::WAIT_POOL_THREADS);
    let stats = f.meta.locks().stats();
    assert_eq!(stats.grace_waits, 40);
    assert_eq!(stats.grace_wait_gave_up, 0);
}

/// A pool that cannot start a thread answers the request now, `EAGAIN` as
/// before F-b and counted (`grace_wait_refused_pool`), never `EIO`; one
/// that has threads queues the wait for them.
#[test]
fn a_pool_that_cannot_start_a_thread_answers_eagain_and_counts_it() {
    let mut f = fenced_fs();
    // A file for each request: each is told to wait once, whatever order
    // the core is asked in.
    let mut files = (0..3).map(|i| {
        let (file, opened) = f
            .create(&Caller::root(), ROOT_INO, &format!("nothreads{i}"))
            .unwrap();
        (file.attr.ino, opened.fh)
    });
    let (ino, fh) = files.next().unwrap();
    let ((ino1, fh1), (ino2, fh2)) = (files.next().unwrap(), files.next().unwrap());
    script_core(
        &mut f,
        ino,
        vec![
            Scripted::WaitEach { ms: 50, times: 1 },
            Scripted::WouldBlock,
        ],
    );
    let locks = f.fs.cluster_locks().expect("cluster locks");
    locks.waits.fail_spawn(true);
    let rx = f.lock_nb_with(ino, fh, None, Box::new(Reports));
    let (result, thread, _) = rx.try_recv().expect("answered before the call returned");
    assert_eq!(result, Err(Code::Again), "not EIO");
    assert_ne!(thread.as_deref(), Some("lock-wait"));
    assert_eq!(f.meta.locks().stats().grace_wait_refused_pool, 1);
    assert_eq!(
        f.meta.locks().stats().grace_waits,
        0,
        "refused for want of a thread: not also counted as a wait"
    );
    assert_eq!(locks.waits.threads(), 0);
    // With a thread running, the next one only queues.
    locks.waits.fail_spawn(false);
    let first = f.lock_nb_with(ino1, fh1, None, Box::new(Reports));
    locks.waits.fail_spawn(true);
    let second = f.lock_nb_with(ino2, fh2, None, Box::new(Reports));
    // (Queued for the running thread: it answers from there, below.)
    for rx in [first, second] {
        let (result, thread, _) = rx.recv_timeout(ANSWER).expect("answered");
        assert_eq!(result, Err(Code::Again));
        assert_eq!(thread.as_deref(), Some("lock-wait"));
    }
    assert_eq!(f.meta.locks().stats().grace_wait_refused_pool, 1);
    assert_eq!(f.meta.locks().stats().grace_waits, 2, "the two that waited");
}

/// Plan 43 F-b review F8: the file is closed during the wait, and the
/// process exits (its files closed and its request interrupted): the wait
/// ends `EINTR`, asks the core no more, installs no local lock and keeps
/// no grant for an owner that is gone.
#[test]
fn closing_the_file_during_a_graced_wait_leaves_nothing_behind() {
    let mut f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (file, opened) = f.create(&Caller::root(), ROOT_INO, "closed").unwrap();
    let ino = file.attr.ino;
    // The interval is longer than anything this test does: the request is
    // ended while it waits, and the core would grant it if asked again.
    let seen = script_core(&mut f, ino, vec![Scripted::Wait(60_000), Scripted::Grant]);
    let cancel = constellation_vfs::CancelToken::new();
    let rx = f.lock_nb_with(ino, opened.fh, Some(&cancel), Box::new(Reports));
    assert!(rx.try_recv().is_err(), "waiting");
    Blocking::run(|r| {
        f.fs.release(
            &OpCtx::new(OpKind::Release, &caller),
            ino,
            opened.fh,
            OpenFlags::WRITE,
            None,
            r,
        )
    })
    .expect("the close answers while a lock waits on the file");
    let exited = std::time::Instant::now();
    cancel.cancel();
    let (result, _, at) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Intr));
    assert!(at.duration_since(exited) < 30 * SECOND);
    assert_eq!(
        seen.lock().unwrap().len(),
        1,
        "never asked again: no grant to a dead owner"
    );
    assert!(f.meta.locks().local_locks(ino).is_empty());
    assert!(f.meta.locks().held(ino).is_none());
}

/// Plan 43 F-b review F6: a request told again and again to wait for an
/// owner that cannot time it (the owner's polling hint: 50 ms) asks less
/// and less often, twice the last interval up to a second, instead of
/// every 50 ms for the whole of a stale owner's lease; a hint that is a
/// grace's remainder (longer than the polling hint) is exact and followed,
/// and ends the run.
#[test]
fn a_run_of_polling_hints_backs_off_and_a_graces_remainder_is_followed() {
    let f = fenced_fs();
    let locks = f.fs.cluster_locks().expect("cluster locks");
    let ms = std::time::Duration::from_millis;
    let mut poll = None;
    let seq: Vec<_> = (0..9).map(|_| locks.next_wait(&mut poll, ms(50))).collect();
    assert_eq!(
        seq,
        [50, 100, 200, 400, 800, 1_000, 1_000, 1_000, 1_000].map(ms)
    );
    // A grace's remainder: followed as told, and the run starts again.
    assert_eq!(locks.next_wait(&mut poll, ms(700)), ms(700));
    assert_eq!(locks.next_wait(&mut poll, ms(50)), ms(50));
    assert_eq!(locks.next_wait(&mut poll, ms(50)), ms(100));
    // A hint below the polling one (a grace's last few ms) is followed
    // too, never lengthened past what the run had.
    let mut poll = None;
    assert_eq!(locks.next_wait(&mut poll, ms(20)), ms(20));
}

// ---- plan 43 C7-F F-c: a lapsed lock owner's I/O waits for its grant's
// verdict, without holding the calling thread ----

/// What a read answered, and on which thread.
struct ReadReports(
    std::sync::mpsc::Sender<ReadAnswer>,
    Option<(
        constellation_vfs::CancelToken,
        Arc<std::sync::atomic::AtomicUsize>,
    )>,
    bool,
);

impl constellation_vfs::Responder<constellation_vfs::ReadData> for ReadReports {
    fn done(self, result: VfsResult<constellation_vfs::ReadData>) {
        let _ = self.0.send((
            result.map(|d| d.segments().concat()).map_err(|e| e.code()),
            std::thread::current().name().map(String::from),
        ));
    }

    fn begin_wait(&mut self) -> constellation_vfs::WaitStart {
        if self.2 {
            return constellation_vfs::WaitStart::Refused;
        }
        match &self.1 {
            Some((token, n)) => {
                // Registered once (see `RegistersAtWait`).
                let _ = n.compare_exchange(
                    0,
                    1,
                    std::sync::atomic::Ordering::SeqCst,
                    std::sync::atomic::Ordering::SeqCst,
                );
                constellation_vfs::WaitStart::Held(Some(token.clone()))
            }
            None => constellation_vfs::WaitStart::Held(None),
        }
    }
}

type ReadAnswer = (Result<Vec<u8>, Code>, Option<String>);

/// A view bound to its engine's completion machinery (`View::bind`), a
/// file `obj` with six bytes in it, and the committer's lock on `turn.lock`
/// under a grant honoured for `window_ms`; the table parks lapses.
struct Parking {
    fs: Arc<View>,
    meta: Arc<Meta>,
    committer: Caller,
    turn: Ino,
    obj: Ino,
    fh: Fh,
    _keep: (
        tempfile::TempDir,
        tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
        tokio::sync::mpsc::UnboundedReceiver<SyncRequest>,
    ),
}

fn parking(window_ms: u64) -> Parking {
    parking_with(window_ms, true)
}

fn parking_with(window_ms: u64, deferrable: bool) -> Parking {
    parking_on("turn.lock", window_ms, deferrable)
}

/// The same with the grant on `locked`.
fn parking_on(locked: &str, window_ms: u64, deferrable: bool) -> Parking {
    let mut f = fenced_fs();
    if !deferrable {
        f.fs.caps.deferrable = constellation_vfs::OpKindSet::EMPTY;
    }
    f.meta.locks().set_lapse_park_ms(60_000);
    let me = std::process::id();
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (obj, oo) = f.create(&root, ROOT_INO, "obj").unwrap();
    let committer = Caller::new(0, 0, Some(me));
    f.write(&OpCtx::new(OpKind::Write, &committer), obj.attr.ino, oo.fh)
        .unwrap();
    let turn = if locked == "obj" { &obj } else { &turn }.attr.ino;
    f.lock(turn, me, crate::locks::now().honour.plus(window_ms));
    let Fenced {
        fs,
        meta,
        _dir,
        _core,
        _locks_core,
    } = f;
    let fs = Arc::new(fs);
    fs.bind();
    Parking {
        fs,
        meta,
        committer,
        turn,
        obj: obj.attr.ino,
        fh: oo.fh,
        _keep: (_dir, _core, _locks_core),
    }
}

impl Parking {
    /// A read of `obj` by the committer; the answer comes through the channel.
    fn read(
        &self,
        reg: Option<(
            constellation_vfs::CancelToken,
            Arc<std::sync::atomic::AtomicUsize>,
        )>,
        refuse: bool,
    ) -> std::sync::mpsc::Receiver<ReadAnswer> {
        let (tx, rx) = std::sync::mpsc::channel();
        let cx = OpCtx::new(OpKind::Read, &self.committer);
        self.fs
            .read(&cx, self.obj, self.fh, 0, 6, ReadReports(tx, reg, refuse));
        rx
    }

    /// The owner admits a late renewal of the committer's grant.
    fn resume(&self) {
        let id = self.meta.locks().held(self.turn).unwrap().id;
        let now = crate::locks::now();
        self.meta.locks().renewed(
            self.turn,
            id,
            id,
            LockMode::Exclusive,
            now.honour,
            60_000,
            1_000,
            false,
            1,
            now,
        );
    }

    fn lapse(&self) {
        // The window (a few hundred ms) ends.
        let until = self.meta.locks().held(self.turn).unwrap().until;
        while crate::locks::now().honour < until {
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        // The park gates estimate the honour clock from the wait clock and
        // the offset between them as of the last renewal tick (or full
        // reading, `may_park`), and an op the estimate lags behind waits
        // where it is. A host that has not run the view's tick since the
        // window ended must not decide whether the op is parked.
        self.meta.locks().may_park(crate::locks::now());
    }
}

/// The fix's end to end through the `Vfs` trait. The committer's grant
/// lapsed with its `flock` held: its read does not fail `EIO` (as it did) and
/// does not hold the calling thread — the call returns at once — it is
/// answered, from the `lock-wait` pool, once the owner has admitted the late
/// renewal, with the data; nothing was captured or tainted meanwhile.
#[test]
fn a_lapsed_owners_read_waits_for_the_verdict_and_runs_after_the_admission() {
    let p = parking(300);
    p.lapse();
    let rx = p.read(None, false);
    let first = rx.recv_timeout(SECOND / 5);
    assert!(
        first.is_err(),
        "the call returned and the read is parked, not answered (before F-c: EIO at once): {first:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_parks, s.lapse_parked_ops, s.fenced_io), (1, 1, 0));
    assert!(p.meta.locks().fenced_owners(crate::locks::now()).is_empty());
    p.resume();
    let (result, thread, _) = rx
        .recv_timeout(ANSWER)
        .map(|(a, b)| (a, b, ()))
        .expect("answered");
    assert_eq!(result, Ok(b"object".to_vec()));
    assert!(
        thread
            .as_deref()
            .is_some_and(|t| t.starts_with("lock-redo")),
        "the op runs again on the redo pool: {thread:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_parks_resumed, s.lapse_parks_refused), (1, 0));
    // No grant is lapsing now: the next read is inline, one relaxed load.
    assert!(!p.meta.locks().lapsing_any());
    let rx = p.read(None, false);
    assert_eq!(rx.try_recv().expect("inline").0, Ok(b"object".to_vec()));
}

/// The owner refused: the parked read fails `EIO` as before — from the
/// moment the refusal arrives, and the owner is fenced since the lapse.
#[test]
fn a_parked_read_fails_eio_when_the_owner_refuses() {
    let p = parking(300);
    p.lapse();
    let rx = p.read(None, false);
    assert!(rx.recv_timeout(SECOND / 5).is_err());
    let id = p.meta.locks().held(p.turn).unwrap().id;
    assert!(p.meta.locks().lost(p.turn, id, crate::locks::now()));
    let (result, _) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Io));
    assert_eq!(p.meta.locks().stats().lapse_parks_refused, 1);
}

/// A signal ends the op's park, `EINTR` (a FUSE request cannot be left to
/// the kernel's uninterruptible wait for up to the park's bound); the
/// grant's park goes on for the others.
#[test]
fn a_signal_ends_a_parked_read_with_eintr_and_the_park_goes_on() {
    let p = parking(300);
    p.lapse();
    let token = constellation_vfs::CancelToken::new();
    let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let rx = p.read(Some((token.clone(), registered.clone())), false);
    assert_eq!(registered.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(rx.recv_timeout(SECOND / 5).is_err());
    token.cancel();
    let (result, _) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Err(Code::Intr));
    assert_eq!(p.meta.locks().stats().lapse_park_interrupted, 1);
    assert!(p.meta.locks().lapsing(p.turn), "the grant's park goes on");
    // Another reader is still parked, and resumes.
    let other = p.read(None, false);
    assert!(other.recv_timeout(SECOND / 5).is_err());
    p.resume();
    assert_eq!(
        other.recv_timeout(ANSWER).expect("answered").0,
        Ok(b"object".to_vec())
    );
}

/// A frontend that cannot hold one more waiting request (a ring queue's
/// lock-wait budget is spent): `EIO` at once, counted apart, as before F-c;
/// and no pool thread: the same.
#[test]
fn a_park_the_frontend_or_the_pool_cannot_hold_is_eio_at_once_and_counted() {
    let p = parking(300);
    p.lapse();
    let rx = p.read(None, true);
    assert_eq!(rx.try_recv().expect("answered at once").0, Err(Code::Io));
    assert_eq!(p.meta.locks().stats().lapse_park_refused_ring, 1);
    let locks = p.fs.cluster_locks().expect("cluster locks").clone();
    locks.waits.fail_spawn(true);
    let rx = p.read(None, false);
    assert_eq!(rx.try_recv().expect("answered at once").0, Err(Code::Io));
    assert_eq!(p.meta.locks().stats().lapse_park_refused_pool, 1);
}

/// A write parks too, its data copied then (never on the hot path), and
/// lands after the admission.
#[test]
fn a_parked_write_lands_after_the_admission() {
    let p = parking(300);
    p.lapse();
    let (tx, rx) = std::sync::mpsc::channel();
    struct W(std::sync::mpsc::Sender<Result<u32, Code>>);
    impl constellation_vfs::Responder<u32> for W {
        fn done(self, r: VfsResult<u32>) {
            let _ = self.0.send(r.map_err(|e| e.code()));
        }
    }
    let data = b"rewritten".to_vec();
    p.fs.write(
        &OpCtx::new(OpKind::Write, &p.committer),
        p.obj,
        p.fh,
        0,
        WriteData::Borrowed(&data),
        OpenFlags::WRITE,
        W(tx),
    );
    drop(data);
    let first = rx.recv_timeout(SECOND / 5);
    assert!(
        first.is_err(),
        "parked: {first:?} {:?}",
        p.meta.locks().stats()
    );
    p.resume();
    assert_eq!(rx.recv_timeout(ANSWER).unwrap(), Ok(9));
    let got = p.read(None, false).recv_timeout(ANSWER).unwrap().0;
    assert_eq!(got, Ok(b"rewrit".to_vec()));
}

/// A frontend that cannot answer from another thread waits in the call, as
/// F-b's lock waits do: the read is answered on the calling thread, once the
/// verdict is in (here from another thread, 150 ms after the wait began).
#[test]
fn a_frontend_that_cannot_defer_waits_in_the_call_for_the_verdict() {
    let p = parking_with(300, false);
    p.lapse();
    let meta = p.meta.clone();
    let turn = p.turn;
    let renewer = std::thread::spawn(move || {
        // The verdict comes 150 ms after the inline wait is counted (its
        // clock is running by then), not 150 ms after this thread started:
        // under CPU load the read could begin its wait late, and the wait it
        // measured fell short of the 100 ms asserted below (99 ms).
        let deadline = std::time::Instant::now() + 30 * SECOND;
        while meta.locks().stats().lapse_inline_waits == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "the read never waited"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        std::thread::sleep(std::time::Duration::from_millis(150));
        let id = meta.locks().held(turn).unwrap().id;
        let now = crate::locks::now();
        meta.locks().renewed(
            turn,
            id,
            id,
            LockMode::Exclusive,
            now.honour,
            60_000,
            1_000,
            false,
            1,
            now,
        );
    });
    let started = std::time::Instant::now();
    let rx = p.read(None, false);
    let (result, thread) = rx.try_recv().expect("answered before the call returned");
    assert_eq!(result, Ok(b"object".to_vec()));
    assert_ne!(thread.as_deref(), Some("lock-wait"));
    assert!(started.elapsed() >= std::time::Duration::from_millis(100));
    renewer.join().unwrap();
    // Counted (lock-wait follow-ups): one inline wait, and how long it took.
    let s = p.meta.locks().stats();
    assert_eq!(s.lapse_inline_waits, 1, "{s:?}");
    assert!(s.lapse_inline_wait_ms_total >= 100, "{s:?}");
    assert_eq!(s.lapse_inline_interrupted, 0);
}

/// A close that a signal ends while its lock grant's verdict is still to come has
/// published nothing, and its writes stay: `status` names the file. The same whether the
/// close is parked or waits in the call.
#[test]
fn a_close_interrupted_before_the_verdict_is_listed() {
    for deferrable in [true, false] {
        let p = parking_on("obj", 300, deferrable);
        p.lapse();
        assert_eq!(p.fs.failed_files(9), []);
        let token = constellation_vfs::CancelToken::new();
        let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (tx, rx) = std::sync::mpsc::channel();
        let r = RegistersAtWait(Reports(tx), token.clone(), registered.clone());
        std::thread::scope(|s| {
            s.spawn(|| {
                let cx = OpCtx::new(OpKind::Flush, &p.committer).with_cancel(&token);
                p.fs.flush(&cx, p.obj, p.fh, LockOwner(0), r);
            });
            let waits = || {
                registered.load(std::sync::atomic::Ordering::SeqCst) == 1
                    || p.meta.locks().stats().lapse_inline_waits == 1
            };
            assert!(wait_for(waits), "deferrable {deferrable}: did not wait");
            token.cancel();
        });
        let answer = rx.recv_timeout(ANSWER).expect("answered").0;
        assert_eq!(answer, Err(Code::Intr), "deferrable {deferrable}");
        let listed = p.fs.failed_files(9);
        let paths: Vec<&str> = listed.iter().map(|f| &*f.path).collect();
        assert_eq!(paths, ["/obj"], "deferrable {deferrable}");
        p.resume();
        p.fs.flush_inode(p.obj, false).unwrap();
        assert_eq!(p.fs.failed_files(9), [], "deferrable {deferrable}");
    }
}

/// Lock-wait follow-ups (W1): an inline wait — the op's park gate did not
/// hold it: here a frontend that cannot defer — ends with its caller's
/// signal, `EINTR`, within a few polls, where it waited out the lapse's
/// bound (117 s at the defaults) with no cancellation. The op's responder
/// is asked to register the wait (`Responder::begin_wait`) and its token is
/// what ends it; a frontend that has no entry to hold it (over a ring)
/// refuses the wait: `EIO` at once, counted.
#[test]
fn an_inline_wait_for_a_lapsing_grant_ends_with_its_callers_signal() {
    let p = parking_with(300, false);
    p.lapse();
    let token = constellation_vfs::CancelToken::new();
    let registered = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (rx, took) = std::thread::scope(|s| {
        let (t, r) = (token.clone(), registered.clone());
        let call = s.spawn(|| p.read(Some((t, r)), false));
        std::thread::sleep(SECOND / 5);
        assert!(!call.is_finished(), "the read waits in the call");
        assert_eq!(registered.load(std::sync::atomic::Ordering::SeqCst), 1);
        let cancelled = std::time::Instant::now();
        token.cancel();
        let rx = call.join().unwrap();
        (rx, cancelled.elapsed())
    });
    let (result, _) = rx.try_recv().expect("answered by the call");
    assert_eq!(result, Err(Code::Intr));
    assert!(
        took < 30 * SECOND,
        "ended by the signal, not the verdict: {took:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_inline_waits, s.lapse_inline_interrupted), (1, 1));
    assert!(p.meta.locks().lapsing(p.turn), "the grant's park goes on");
    // No entry to hold the wait: refused, `EIO`, counted, nothing waited.
    let rx = p.read(None, true);
    assert_eq!(rx.try_recv().expect("answered at once").0, Err(Code::Io));
    let s = p.meta.locks().stats();
    assert_eq!(s.lapse_park_refused_ring, 1, "{s:?}");
    assert_eq!(s.lapse_inline_waits, 1, "{s:?}");
}

/// Lock-wait follow-ups (W1): the waits a mutation makes for a grant that
/// is lapsing — for its fencing token at its first mutation, and before it
/// is sent again under a renewed window — end with its caller's signal
/// (`EINTR`) too, and are counted with the other inline waits. They
/// polled for up to the lapse's bound (117 s at the defaults) and never
/// looked at the caller.
#[test]
fn a_mutations_wait_for_a_lapsing_grant_ends_with_its_callers_signal() {
    let p = parking(300);
    let me = std::process::id();
    let locks = p.fs.cluster_locks().unwrap().clone();
    let token = constellation_vfs::CancelToken::new();
    // The wait for the token of the first mutation.
    p.lapse();
    let (result, took) = std::thread::scope(|s| {
        let call = s.spawn(|| {
            let _scope = locks.tag_scope(Some(me), None, Some(&token));
            crate::locks::current_tag().map(|_| ())
        });
        std::thread::sleep(SECOND / 5);
        assert!(!call.is_finished(), "waiting for the verdict");
        let cancelled = std::time::Instant::now();
        token.cancel();
        let result = call.join().unwrap();
        (result, cancelled.elapsed())
    });
    assert_eq!(result, Err(Code::Intr));
    assert!(
        took < 30 * SECOND,
        "ended by the signal, not the verdict: {took:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_inline_waits, s.lapse_inline_interrupted), (1, 1));
    assert_eq!(s.owner_fenced_ops, 0, "an interrupted wait fences nothing");
    // The wait before a refused mutation goes again: a grant honoured when
    // the token was taken, lapsing when the executor refused it.
    let p = parking(300);
    let locks = p.fs.cluster_locks().unwrap().clone();
    let token = constellation_vfs::CancelToken::new();
    let (result, took) = std::thread::scope(|s| {
        let call = s.spawn(|| {
            let _scope = locks.tag_scope(Some(me), None, Some(&token));
            crate::locks::current_tag().unwrap();
            p.lapse();
            crate::locks::reissue_after_lapse()
        });
        std::thread::sleep(SECOND / 2);
        assert!(!call.is_finished(), "waiting for the verdict");
        let cancelled = std::time::Instant::now();
        token.cancel();
        let result = call.join().unwrap();
        (result, cancelled.elapsed())
    });
    assert_eq!(result, Reissue::Interrupted);
    assert!(
        took < 30 * SECOND,
        "ended by the signal, not the verdict: {took:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_inline_waits, s.lapse_inline_interrupted), (1, 1));
}

/// Lock-wait follow-ups (W3): a parked op asked again from the start is any
/// op, and a close or an `fsync` waits on the store for as long as it is
/// down. It used to run on the `lock-wait` thread that saw the verdict, so
/// twenty of them resolving together after a failover held all sixteen
/// threads, and the lock requests waiting for the new owner waited behind
/// them for as long as the store took. They run again on a pool of their own
/// now: here twenty of them block and a lock request that waits is still
/// served at once.
#[test]
fn parked_ops_that_run_again_slowly_do_not_starve_the_lock_waits() {
    let mut f = fenced_fs();
    let (file, _) = f.create(&Caller::root(), ROOT_INO, "starved").unwrap();
    let ino = file.attr.ino;
    script_core(&mut f, ino, vec![Scripted::Wait(50), Scripted::Grant]);
    let locks = f.fs.cluster_locks().expect("cluster locks").clone();
    let release = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let running = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    for _ in 0..(crate::locks::WAIT_POOL_THREADS + 4) {
        let (release, running) = (release.clone(), running.clone());
        locks.park_deferred(
            None,
            || true,
            move |_end| {
                running.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let (flag, wake) = &*release;
                let mut open = flag.lock().unwrap();
                while !*open {
                    open = wake.wait(open).unwrap();
                }
            },
        );
    }
    // They run again, and stay (as many as can: the pool the lock waits
    // used was sixteen threads).
    assert!(
        wait_for(
            || running.load(std::sync::atomic::Ordering::SeqCst) >= crate::locks::WAIT_POOL_THREADS
        ),
        "the ops run again"
    );
    // A lock request that waits for its owner's grace is served meanwhile
    // (the ops stay where they are until the test lets them go: a request
    // starved by them is not answered before).
    let rx = f.lock_nb(ino, None);
    let answered = rx.recv_timeout(ANSWER);
    let (flag, wake) = &*release;
    *flag.lock().unwrap() = true;
    wake.notify_all();
    let (result, _, _) = answered.expect("the lock wait was starved by the ops that run again");
    assert_eq!(result, Ok(()));
}

/// ... and the other way: a lock request waiting for an owner that does not
/// answer holds its thread for each attempt (seconds), and sixteen of them
/// held every thread a parked op needs for its next look at the verdict,
/// so an application waiting in `read` resumed as late as the first free
/// one. Parked ops are served by threads of their own.
#[test]
fn lock_waits_in_flight_against_a_slow_owner_do_not_starve_the_parked_ops() {
    let mut f = fenced_fs();
    let n = crate::locks::WAIT_POOL_THREADS + 2;
    // A file each: every request's first attempt is answered at once (it
    // waits), every attempt after that takes longer than the test.
    let files: Vec<_> = (0..n)
        .map(|i| {
            let (file, _) = f
                .create(&Caller::root(), ROOT_INO, &format!("slow_owner{i}"))
                .unwrap();
            file.attr.ino
        })
        .collect();
    let attempt = 30 * SECOND;
    let seen = script_core(
        &mut f,
        files[0],
        vec![
            Scripted::WaitEach { ms: 10, times: 1 },
            Scripted::Slow(attempt.as_millis() as u64),
        ],
    );
    let cancel = constellation_vfs::CancelToken::new();
    let rxs: Vec<_> = files.iter().map(|i| f.lock_nb(*i, Some(&cancel))).collect();
    let locks = f.fs.cluster_locks().expect("cluster locks").clone();
    // Every one of the sixteen threads is in an attempt: the core has been
    // asked once by each request, and once more by each thread.
    assert!(
        wait_for(|| seen.lock().unwrap().len() >= n + crate::locks::WAIT_POOL_THREADS),
        "every lock-wait thread is in an attempt"
    );
    assert_eq!(locks.waits.threads(), crate::locks::WAIT_POOL_THREADS);
    let (tx, parked) = std::sync::mpsc::channel();
    let started = std::time::Instant::now();
    locks.park_deferred(
        None,
        || true,
        move |end| {
            let _ = tx.send((end, std::time::Instant::now()));
        },
    );
    let answered = parked.recv_timeout(ANSWER);
    cancel.cancel();
    let (end, at) = answered.expect("the parked op was starved by the lock waits");
    assert_eq!(end, crate::locks::ParkEnd::Resolved);
    // (The attempts last longer: the op was not behind one.)
    assert!(
        at.duration_since(started) < attempt / 2,
        "{:?}",
        at.duration_since(started)
    );
    for rx in rxs {
        assert_eq!(rx.recv_timeout(ANSWER).expect("ended").0, Err(Code::Intr));
    }
}

/// A thread of an io_uring session's ring serves every request of its CPUs'
/// queues one at a time (`RingDispatch::Reads` runs reads on it): an op
/// that waits there stalls them all. Lock-wait follow-ups (W2): a read that
/// finds its grant lapsing at the fence — the park gate before its
/// admission did not see it: here its estimate, which a forward step of the
/// clock leaves behind — is handed to the wait pool, as the gate would have
/// done, and the ring's thread is free at once. On the landed F-c it waited
/// where it was, on that thread, for the verdict.
#[test]
fn a_read_that_finds_a_lapse_at_its_fence_parks_instead_of_waiting_on_a_ring_thread() {
    // A window no real delay ends: this thread's clock steps past it.
    let p = Arc::new(parking(20_000));
    let q = p.clone();
    let (done, ring) = std::sync::mpsc::channel();
    // (Not scoped: where the read waits on the thread, so does the test.)
    std::thread::Builder::new()
        .name("fuser-ring-0".into())
        .spawn(move || {
            // The clock stepped forward: the grant is over on this thread's
            // reading, the gate's estimate (one wait-clock read) has not
            // seen it.
            crate::locks::step_test_wall(21_500);
            let started = std::time::Instant::now();
            let rx = q.read(None, false);
            let _ = done.send((rx, started.elapsed()));
        })
        .unwrap();
    let (rx, returned) = ring
        .recv_timeout(ANSWER)
        .expect("the ring's thread was not held: the read returned");
    // (Held, it would wait for the verdict, which the park's bound ends
    // after a minute.)
    assert!(returned < 30 * SECOND, "{returned:?}");
    // Parked and run again from the pool: its owner's verdict is in (here
    // the pool's clock never stepped, so the grant is honoured there).
    let (result, thread) = rx.recv_timeout(ANSWER).expect("answered");
    assert_eq!(result, Ok(b"object".to_vec()));
    assert!(
        thread
            .as_deref()
            .is_some_and(|t| t.starts_with("lock-redo")),
        "the op runs again on the redo pool: {thread:?}"
    );
    let s = p.meta.locks().stats();
    assert_eq!((s.lapse_late_parks, s.lapse_parked_ops), (1, 1), "{s:?}");
    assert_eq!(
        (s.lapse_inline_waits, s.lapse_inline_refused_thread),
        (0, 0),
        "{s:?}"
    );
}

/// ... and where the op cannot be parked (a frontend that cannot defer) a
/// ring thread does not wait either: `EIO` at once, as before F-c, counted
/// (`lapse_inline_refused_thread`; the campaign's judge fails on it).
#[test]
fn an_inline_wait_is_refused_on_a_ring_thread() {
    let p = Arc::new(parking_with(20_000, false));
    let q = p.clone();
    let (done, ring) = std::sync::mpsc::channel();
    std::thread::Builder::new()
        .name("fuser-ring-1".into())
        .spawn(move || {
            crate::locks::step_test_wall(21_500);
            let started = std::time::Instant::now();
            let rx = q.read(None, false);
            let _ = done.send((rx, started.elapsed()));
        })
        .unwrap();
    let (rx, returned) = ring
        .recv_timeout(ANSWER)
        .expect("the ring's thread was not held: the read returned");
    // (Held, it would wait for the verdict, which the park's bound ends
    // after a minute.)
    assert!(returned < 30 * SECOND, "{returned:?}");
    assert_eq!(rx.try_recv().expect("answered at once").0, Err(Code::Io));
    let s = p.meta.locks().stats();
    assert_eq!(
        (s.lapse_inline_refused_thread, s.lapse_inline_waits),
        (1, 0)
    );
    assert_eq!(s.lapse_late_parks, 0);
}

/// Lock-wait follow-ups review: an inline wait the frontend cannot hold (no
/// lock-wait entry left on its ring queue; or a ring thread) is refused
/// with `EIO`, as a refused park is, and decides nothing about the grant:
/// the data written under it waits for the owner's verdict. Taken as the
/// verdict, the refusal discarded that data at a publication while the
/// grant was still lapsing, and the owner then admitted the late renewal.
#[test]
fn a_refused_inline_wait_at_a_publication_discards_nothing() {
    let f = fenced_fs();
    f.meta.locks().set_lapse_park_ms(60_000);
    let me = std::process::id();
    let (obj, oo) = f.create(&Caller::root(), ROOT_INO, "obj").unwrap();
    let ino = obj.attr.ino;
    f.lock(ino, me, crate::locks::now().honour.plus(20_000));
    let writer = Caller::new(0, 0, Some(me));
    f.write(&OpCtx::new(OpKind::Write, &writer), ino, oo.fh)
        .unwrap();
    // The grant ends on this thread's clock, which is the one asked.
    crate::locks::advance_test_clock(21_000);
    assert!(
        f.meta.locks().lapse_pending(ino, crate::locks::now()),
        "the grant is lapsing"
    );
    let mut refused = || constellation_vfs::WaitStart::Refused;
    let gate = f.fs.lock_publish_gate(
        ino,
        oo.fh,
        &mut super::lock_gate::Waiter::registering(None, &mut refused),
    );
    assert_eq!(gate, Err(Code::Io), "the publication is refused");
    assert_eq!(
        f.meta.locks().error_seq(ino),
        0,
        "the data was discarded while its grant's verdict was pending"
    );
    assert!(f.meta.locks().lapsing(ino), "the grant's park goes on");
    let s = f.meta.locks().stats();
    assert_eq!((s.lapse_park_refused_ring, s.lapse_inline_waits), (1, 0));
    // The owner admits the late renewal: the data is published.
    let id = f.meta.locks().held(ino).unwrap().id;
    let now = crate::locks::now();
    f.meta.locks().renewed(
        ino,
        id,
        id,
        LockMode::Exclusive,
        now.honour,
        60_000,
        1_000,
        false,
        1,
        now,
    );
    let gate = f.fs.lock_publish_gate(
        ino,
        oo.fh,
        &mut super::lock_gate::Waiter::registering(None, &mut refused),
    );
    assert_eq!(gate, Ok(false));
}

/// What a scripted core saw of a deferred close's publication.
struct CloseSeen {
    /// The fencing token of each forwarded `SetManifest`.
    commit_tags: Vec<constellation_meta::locks::LockTag>,
    /// Whether the grant could not be released while each commit was unanswered.
    blocked_at_commit: Vec<bool>,
    /// The same at each drain asked after a commit was answered.
    blocked_at_later_drain: Vec<bool>,
    result: Result<(), Code>,
}

/// A write-through close (deferred to the `fsync` pool) by a process that
/// holds a cluster lock, on a node that forwards its commit, against a
/// scripted core that answers each `SetManifest` with `outcome`.
fn deferred_close_under_a_lock(outcome: constellation_meta::MutateOutcome) -> CloseSeen {
    let mut f = fenced_fs();
    let me = std::process::id();
    let caller = Caller::new(0, 0, Some(me));
    let root = Caller::root();
    let (turn, _) = f.create(&root, ROOT_INO, "turn.lock").unwrap();
    let (file, opened) = f.create(&root, ROOT_INO, "data").unwrap();
    let until = crate::locks::now().honour.plus(60_000);
    f.lock(turn.attr.ino, me, until);
    let ino = file.attr.ino;
    f.write(&OpCtx::new(OpKind::Write, &caller), ino, opened.fh)
        .unwrap();
    f.fs.sync
        .as_ref()
        .unwrap()
        .write_mode
        .set(crate::writeback::WriteMode::Through);
    // Not the holder: the commit is forwarded, with the caller's token.
    f.fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    let mut core = std::mem::replace(&mut f._core, tokio::sync::mpsc::unbounded_channel().1);
    let meta = f.meta.clone();
    // As an engine opens it: the close finishes on the `fsync` pool.
    let fs = Arc::new(f.fs);
    fs.bind();
    let grant = GrantId { node: 9, seq: 1 };
    let blocked = || {
        meta.locks()
            .release_blocked(grant, crate::locks::now())
            .is_some()
    };
    let mut seen = CloseSeen {
        commit_tags: Vec::new(),
        blocked_at_commit: Vec::new(),
        blocked_at_later_drain: Vec::new(),
        result: Ok(()),
    };
    std::thread::scope(|s| {
        let close = s.spawn(|| {
            Blocking::run(|r| {
                fs.flush(
                    &OpCtx::new(OpKind::Flush, &caller),
                    ino,
                    opened.fh,
                    LockOwner(0),
                    r,
                )
            })
            .map_err(|e| e.code())
        });
        let started = Instant::now();
        while !close.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    if !seen.commit_tags.is_empty() {
                        seen.blocked_at_later_drain.push(blocked());
                    }
                    let _ = reply.send(Ok(()));
                }
                Ok(SyncRequest::Submit {
                    op: constellation_meta::MutateOp::SetManifest { .. },
                    tag,
                    reply,
                    ..
                }) => {
                    seen.commit_tags.push(tag);
                    seen.blocked_at_commit.push(blocked());
                    if matches!(outcome, constellation_meta::MutateOutcome::LockLapsed) {
                        // ADR-89: the grant's urged renewal is answered
                        // `Lost` (the stale token's grant is gone at its
                        // owner), so the refused commit is not sent again.
                        meta.locks().lost(turn.attr.ino, grant, crate::locks::now());
                    }
                    let _ = reply.send(constellation_authority::ClientReply::Outcome(
                        outcome.clone(),
                    ));
                }
                Ok(_) => {}
                Err(_) => {
                    assert!(started.elapsed() < ANSWER, "the close is stuck");
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }
        seen.result = close.join().unwrap();
    });
    // The close has answered: its scope and the in-flight count ended.
    assert!(!blocked(), "nothing holds the grant after the close");
    seen
}

/// The deferred close continues on the `fsync` pool under its caller's
/// fencing scope (`handoff_scope`): the commit it forwards carries the
/// caller's grant, not an empty tag (which would commit unfenced), and the
/// grant cannot be released while the commit is unanswered. The scope ends
/// at the commit, so the drain after it does not hold the grant (another
/// node waiting for it would otherwise wait out an S3 outage).
#[test]
fn a_deferred_close_commits_under_its_callers_fencing_token() {
    let seen = deferred_close_under_a_lock(constellation_meta::MutateOutcome::Accepted {
        epoch: 1,
        records: Vec::new(),
    });
    assert_eq!(seen.result, Ok(()));
    assert_eq!(seen.commit_tags.len(), 1, "{:?}", seen.commit_tags);
    let tag = &seen.commit_tags[0];
    assert_eq!(tag.0.len(), 1, "the commit carried no token: {tag:?}");
    assert_eq!(tag.0[0].grant, GrantId { node: 9, seq: 1 });
    assert_eq!(
        seen.blocked_at_commit,
        vec![true],
        "the grant is in flight while its commit is"
    );
    assert!(
        !seen.blocked_at_later_drain.is_empty(),
        "no drain followed the commit: the check below tests nothing"
    );
    assert!(
        seen.blocked_at_later_drain.iter().all(|b| !b),
        "a drain after the commit holds the grant: {:?}",
        seen.blocked_at_later_drain
    );
}

/// A commit the executor refuses for the grant's window (a stale token),
/// whose grant the owner then says is lost, is answered `EIO` and not
/// retried: the deferred close does not send it again under a token that
/// is over, and the data is discarded as for an inline close.
#[test]
fn a_deferred_close_with_a_stale_token_is_refused_and_not_retried() {
    let seen = deferred_close_under_a_lock(constellation_meta::MutateOutcome::LockLapsed);
    assert_eq!(seen.result, Err(Code::Io));
    assert_eq!(
        seen.commit_tags.len(),
        1,
        "the refused commit was sent again: {:?}",
        seen.commit_tags
    );
    assert_eq!(seen.commit_tags[0].0.len(), 1, "{:?}", seen.commit_tags);
}

/// E1 (ADR-87): an `fsync` that waits for the log (`Durable`) asks its
/// barrier to wait for the writes other sequencers answered this node for.
#[test]
fn e1_a_durable_fsync_barrier_asks_for_the_forwarded_writes() {
    let mut f = fenced_fs();
    let mut core = std::mem::replace(&mut f._core, tokio::sync::mpsc::unbounded_channel().1);
    let (flags, seen) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        while let Some(req) = core.blocking_recv() {
            if let SyncRequest::Barrier {
                forwarded, reply, ..
            } = req
            {
                let _ = flags.send(forwarded);
                let _ = reply.send(Ok(()));
            }
        }
    });
    f.fs.sync_barrier_at(ROOT_INO, constellation_vfs::Durability::Durable)
        .expect("the barrier is answered");
    let forwarded = seen
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("a barrier was sent");
    assert!(
        forwarded,
        "the barrier did not ask for the forwarded writes"
    );
}

/// ADR-91: a grant `id` held here on `ino` until `until`, and owner
/// `owner`'s lock on `start..=end` of it (matched by lock owner).
fn xf_hold_and_lock(meta: &Meta, ino: Ino, id: GrantId, until: HonourMs, owner: u64, start: u64) {
    let t = meta.locks();
    if t.held(ino).is_none() {
        let now = crate::locks::now().honour;
        t.install_held(
            ino,
            HeldGrant {
                id,
                mode: LockMode::Exclusive,
                until,
                renew_at: until,
                owner: 9,
                recalled: false,
                position: constellation_meta::Position::ZERO,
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
    }
    assert_eq!(
        t.local_set(
            ino,
            constellation_meta::locks::LocalLock {
                owner,
                pid: 0,
                pid_start: 0,
                write: true,
                start,
                end: start + 9,
            },
            crate::locks::now(),
        ),
        constellation_meta::locks::LocalOutcome::Done
    );
}

/// X7 (ADR-91 R2): the engine's tag for a mutation of file 8 names file
/// 8's grant for a holder of 8 (owner 5, who also locks 7, whose grant ends
/// first: the one token per minter is 7's), and not for a non-holder
/// (owner 6, who locks only 7). File 8 is counted for the op while its
/// scope is open, holder or not (R1(a)). Red before the fix.
#[test]
fn xfile_x7_a_holders_tag_names_its_files_grant_and_a_non_holders_does_not() {
    let f = fenced_fs();
    let now = crate::locks::now().honour;
    let gx = GrantId { node: 9, seq: 1 };
    let gy = GrantId { node: 9, seq: 2 };
    xf_hold_and_lock(&f.meta, 7, gx, now.plus(20_000), 5, 0);
    xf_hold_and_lock(&f.meta, 8, gy, now.plus(60_000), 5, 0);
    xf_hold_and_lock(&f.meta, 7, gx, now.plus(20_000), 6, 20);
    let locks = f.fs.cluster_locks().unwrap().clone();
    {
        let _scope = locks.tag_scope(None, Some(5), None);
        let tag = crate::locks::current_tag_for(|| vec![8]).unwrap();
        let grants: Vec<GrantId> = tag.0.iter().map(|t| t.grant).collect();
        assert!(grants.contains(&gx), "{tag:?}");
        assert!(
            grants.contains(&gy),
            "the holder's tag lacks file 8's grant: {tag:?}"
        );
        assert!(
            f.meta.locks().release_held_by_ino(8, crate::locks::now()),
            "file 8 not counted for the holder's op"
        );
    }
    assert!(
        !f.meta.locks().release_held_by_ino(8, crate::locks::now()),
        "the scope's count outlived it"
    );
    {
        let _scope = locks.tag_scope(None, Some(6), None);
        let tag = crate::locks::current_tag_for(|| vec![8]).unwrap();
        let grants: Vec<GrantId> = tag.0.iter().map(|t| t.grant).collect();
        assert_eq!(
            grants,
            vec![gx],
            "a non-holder named file 8's grant: {tag:?}"
        );
        assert!(
            f.meta.locks().release_held_by_ino(8, crate::locks::now()),
            "file 8 not counted for the non-holder's op"
        );
    }
}

/// A name that cannot be read while the op's tag is made refuses the op: a tag
/// without the file token of its victim would let it run past that lock's end.
#[test]
fn an_unreadable_name_refuses_a_lock_holders_op() {
    let f = fenced_fs();
    let me = Caller::new(0, 0, Some(std::process::id()));
    let (a, _) = f.create(&me, ROOT_INO, "a").unwrap();
    let grant = GrantId { node: 9, seq: 1 };
    let until = crate::locks::now().honour.plus(60_000);
    f.lock_under(a.attr.ino, std::process::id(), grant, until);
    f.meta.fail_ownership_reads_for_tests(0, 1);
    assert_eq!(code(f.unlink(&me, "a")), Code::Io);
    assert_eq!(f.meta.read_fault_stats().errors, 1);
    assert_eq!(f.meta.child_ino(ROOT_INO, "a").unwrap(), Some(a.attr.ino));
    f.unlink(&me, "a").expect("the read succeeds again");
}

/// X10e (M3, killer of `x_reissue_fresh_lineage`): an op's scope captured
/// file 8's grant `gy`; file 8's grant then lapsed here and its owner locked
/// it again under `gy2`. The op's next mutation still names the captured
/// lineage (never `gy2`), and its reissue is refused. Red before the fix.
#[test]
fn xfile_x10e_a_scope_keeps_the_file_lineage_it_captured() {
    let f = fenced_fs();
    let now = crate::locks::now().honour;
    let gx = GrantId { node: 9, seq: 1 };
    let gy = GrantId { node: 9, seq: 2 };
    let gy2 = GrantId { node: 9, seq: 3 };
    xf_hold_and_lock(&f.meta, 7, gx, now.plus(20_000), 5, 0);
    xf_hold_and_lock(&f.meta, 8, gy, now.plus(60_000), 5, 0);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(None, Some(5), None);
    let first = crate::locks::current_tag_for(|| vec![8]).unwrap();
    assert!(first.0.iter().any(|t| t.grant == gy), "{first:?}");
    let t = f.meta.locks();
    let _woke = t.local_unlock(8, 5, 0, 9, crate::locks::now());
    assert!(t.drop_held(8, gy), "file 8's grant dropped");
    let _ = t.take_discard(8, crate::locks::now(), true);
    xf_hold_and_lock(&f.meta, 8, gy2, now.plus(60_000), 5, 0);
    let again = crate::locks::current_tag_for(|| vec![8]).unwrap();
    assert!(
        again.0.iter().all(|t| t.grant != gy2),
        "the op took the new lineage: {again:?}"
    );
    assert_eq!(crate::locks::reissue_after_lapse(), Reissue::No);
}

/// X7 lapsing variant body (ADR-91 S4, killer of `x_count_before_token`):
/// owner 5 holds files 7 and 8; file 8's grant lapses (parked, not fenced)
/// after the op's first mutation took its tag. The op's mutation of file 8
/// waits for its owner's verdict, and counts file 8 only after it: nothing
/// holds file 8's release while it waits (an op that never gets a token
/// holds nothing). `resume`: the owner admits a late renewal and the op goes
/// on, counted; else the caller's signal ends the wait (`EINTR`), counted
/// never.
fn xf_x7_lapsing(resume: bool) {
    let f = fenced_fs();
    f.meta.locks().set_lapse_park_ms(60_000);
    let now = crate::locks::now().honour;
    let gx = GrantId { node: 9, seq: 1 };
    let gy = GrantId { node: 9, seq: 2 };
    xf_hold_and_lock(&f.meta, 7, gx, now.plus(20_000), 5, 0);
    xf_hold_and_lock(&f.meta, 8, gy, now.plus(300), 5, 0);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let meta = f.meta.clone();
    let token = constellation_vfs::CancelToken::new();
    std::thread::scope(|s| {
        let call = s.spawn(|| {
            let _scope = locks.tag_scope(None, Some(5), Some(&token));
            crate::locks::current_tag_for(|| vec![7]).expect("file 7 is honoured");
            // File 8's window ends: its grant is lapsing.
            let until = meta.locks().held(8).unwrap().until;
            while crate::locks::now().honour < until {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            meta.locks().may_park(crate::locks::now());
            let tag = crate::locks::current_tag_for(|| vec![8]);
            let counted = meta.locks().release_held_by_ino(8, crate::locks::now());
            (tag, counted)
        });
        let started = std::time::Instant::now();
        while f.meta.locks().stats().lapse_inline_waits == 0 {
            if started.elapsed() > std::time::Duration::from_secs(10) || call.is_finished() {
                token.cancel();
                panic!("the mutation of file 8 did not wait for its lapsing grant");
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        let early = f.meta.locks().release_held_by_ino(8, crate::locks::now());
        if early {
            // (Ends the wait: the failure is reported at once.)
            token.cancel();
        }
        assert!(
            !early,
            "file 8 was counted for an op still waiting for its token"
        );
        if resume {
            let now = crate::locks::now();
            f.meta.locks().renewed(
                8,
                gy,
                gy,
                LockMode::Exclusive,
                now.honour,
                60_000,
                1_000,
                false,
                1,
                now,
            );
        } else {
            token.cancel();
        }
        let (tag, counted) = call.join().unwrap();
        if resume {
            let tag = tag.expect("the renewed grant lets the op go on");
            assert!(tag.0.iter().any(|t| t.grant == gy), "{tag:?}");
            assert!(counted, "file 8 not counted once the op got its token");
        } else {
            assert_eq!(tag.err(), Some(Code::Intr));
            assert!(!counted, "file 8 was counted for an interrupted op");
        }
    });
    assert!(
        !f.meta.locks().release_held_by_ino(8, crate::locks::now()),
        "the scope's count outlived it"
    );
}

#[test]
fn xfile_x7l_no_count_is_taken_while_a_lapsing_grant_is_waited_for() {
    xf_x7_lapsing(true);
}

#[test]
fn xfile_x7l_an_interrupted_wait_for_a_lapsing_grant_counts_nothing() {
    xf_x7_lapsing(false);
}

/// X7e (ADR-91 S9, end to end; killer of `x_file_token_off`): the tag the
/// engine's scope builds for a holder's mutation of file 8, judged by a
/// minter table (node 9, the file grants' owner) once file 8's grant is
/// outwaited there, is refused: `LockLapsed` for the op. Without file 8's
/// token the tag names file 7's live grant only and passes. (Approximates
/// the core, whose guard and executor check are `register_op` and
/// `check_tag`: the authority crate cannot be driven from here.)
#[test]
fn xfile_x7e_a_holders_write_after_its_files_grant_lapsed_at_the_minter_is_refused() {
    let f = fenced_fs();
    let minter = Meta::open_in_memory().unwrap();
    let t0 = crate::locks::now();
    let gx = minter
        .locks()
        .grant(9, 1, 7, LockMode::Exclusive, t0.wait.plus(20_000), 0);
    let gy = minter
        .locks()
        .grant(9, 1, 8, LockMode::Exclusive, t0.wait.plus(6_000), 0);
    // File 7's window ends first here (so a tag of one token per minter names
    // it alone), though its record at the minter is long (renewed).
    xf_hold_and_lock(&f.meta, 7, gx, t0.honour.plus(5_000), 5, 0);
    xf_hold_and_lock(&f.meta, 8, gy, t0.honour.plus(6_000), 5, 0);
    let locks = f.fs.cluster_locks().unwrap().clone();
    let _scope = locks.tag_scope(None, Some(5), None);
    let tag = crate::locks::current_tag_for(|| vec![8]).unwrap();
    assert!(
        tag.0.iter().any(|t| t.grant == gy),
        "the tag lacks file 8's grant: {tag:?}"
    );
    assert_eq!(
        minter.locks().check_tag(&tag, t0),
        Ok(()),
        "refused while both grants are live"
    );
    // File 8's grant is outwaited at the minter, file 7's lives on.
    let later = t0.plus(7_000);
    let refused = minter
        .locks()
        .check_tag(&tag, later)
        .expect_err("the lapsed grant's token passed the minter's check");
    assert_eq!(refused.grant, gy);
    assert!(minter.locks().get(gx).is_some(), "file 7's grant ended");
    let bare = constellation_meta::locks::LockTag(
        tag.0.iter().filter(|t| t.grant == gx).copied().collect(),
    );
    assert_eq!(bare.0.len(), 1);
    assert_eq!(
        minter.locks().check_tag(&bare, later),
        Ok(()),
        "file 7's token alone is not live at the minter"
    );
}

/// ADR-92 (handover), through the view's own lock entry (`lock_acquire`:
/// what FUSE `SETLK`/`SETLKW` and `flock` and OFD requests all reach, the
/// kernel naming the owner; the one caller of `LockTables::local_set` is
/// `ClusterLocks::set_inner`): a fresh file locked through its handle is
/// named by the export under the handle's own inode, so the next process
/// quarantines it; another file written through its handle, never locked,
/// is not named and is not quarantined. The export seals the lock table: a
/// local lock asked for after it is parked until the handover is abandoned.
#[test]
fn a_handover_export_names_the_handles_inode_of_a_file_locked_through_it() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, _b) = two_descriptions(&f, &caller, "locked");
    let (plain, _) = f.create(&caller, ROOT_INO, "plain").unwrap();
    let plain = plain.attr.ino;
    try_lock(&f, &caller, ino, a, 0xa).unwrap();

    let snapshot = f.fs.export_handles();
    let writes = |i: Ino| {
        snapshot
            .handles
            .iter()
            .filter(|(_, h)| h.write && h.ino == i)
            .count()
    };
    assert_eq!((writes(ino), writes(plain)), (2, 1), "write handles");
    assert_eq!(snapshot.locked.as_deref(), Some(&[ino][..]));

    // Resumed: only the locked file's write handles are quarantined.
    let next = fenced_fs();
    next.fs.import_handles(&snapshot);
    assert!(next.meta.locks().kq_has(ino), "the locked file");
    assert!(!next.meta.locks().kq_has(plain), "the never locked one");

    // The export was final: no lock enters until it is abandoned.
    let lock = |owner| constellation_meta::locks::LocalLock {
        owner,
        pid: 1,
        pid_start: 0,
        write: true,
        start: 20,
        end: 29,
    };
    let now = crate::locks::now();
    let t = f.meta.locks();
    assert_eq!(
        t.local_set(ino, lock(0xb), now),
        constellation_meta::locks::LocalOutcome::Parked
    );
    assert_eq!(t.local_locks(ino).len(), 1);
    f.fs.handover_abandoned();
    assert_eq!(
        t.local_set(ino, lock(0xb), now),
        constellation_meta::locks::LocalOutcome::Done
    );
}

/// ADR-92 (handover): a blocking lock request that looks again while a
/// handover's export seals the table is parked, and goes on by itself once
/// the handover is abandoned (the park is a timed poll: nothing is woken).
#[test]
fn a_blocking_lock_parked_by_the_seal_goes_on_when_the_handover_is_abandoned() {
    let f = fenced_fs();
    let caller = Caller::new(0, 0, Some(std::process::id()));
    let (ino, a, _b) = two_descriptions(&f, &caller, "sealed");
    let _ = f.fs.export_handles();
    let started = std::time::Instant::now();
    let result = std::thread::scope(|s| {
        s.spawn(|| {
            until_seen(|| f.meta.locks().stats().handover_sealed_polls >= 2);
            f.fs.handover_abandoned();
        });
        Blocking::run(|r| {
            f.fs.lock_acquire(
                &OpCtx::new(OpKind::LockAcquire, &caller)
                    .with_deadline(started + std::time::Duration::from_secs(20)),
                ino,
                a,
                LockSpec {
                    owner: LockOwner(0xa),
                    range: LockRange { start: 0, end: 9 },
                    kind: LockKind::Write,
                    pid: 0,
                },
                true,
                r,
            )
        })
    });
    result.expect("the parked request took its lock once the seal was lifted");
    assert!(started.elapsed() < std::time::Duration::from_secs(10));
    assert_eq!(f.meta.locks().local_locks(ino).len(), 1);
}
