//! A rename out of a scratch directory leads to one file or, in doubt, to two,
//! and what is written at any moment is in the right one or was refused.

use super::durable_ack_tests::holder_fs;
use super::ops::PUBLISH_STEPS;
use super::*;
use constellation_authority::ClientReply;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    armed_read_faults_for_tests, execute_mutate, fail_reads_on_this_thread_for_tests, MutateOp,
    MutateOutcome, Rid,
};
use constellation_vfs::{
    Blocking, Caller, Fh, LockOwner, Name, OpCtx, OpKind, OpenFlags, OpenOwner, RenameFlags,
    SetAttr, Vfs, VfsResult, WriteData, XattrName,
};

const PATIENCE: Duration = Duration::from_secs(60);
/// Long enough for a flush that does not wait.
const A_WHILE: Duration = Duration::from_millis(300);
const RDWR: OpenFlags = OpenFlags::READ.union(OpenFlags::WRITE);

fn code<T>(done: VfsResult<T>) -> Result<T, Code> {
    done.map_err(|e| e.code())
}

/// What the sequencer makes of the publish.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ends {
    Runs,
    Refused,
    InDoubt { ran: bool },
}

const ENDS: [Ends; 4] = [
    Ends::Runs,
    Ends::Refused,
    Ends::InDoubt { ran: true },
    Ends::InDoubt { ran: false },
];

/// What of a node outlives it.
struct Disk {
    cache: Arc<DiskCache>,
    store: Arc<ChunkStore>,
    _dirs: Vec<tempfile::TempDir>,
}

/// Two views of one node: `a` asks the sequencer for its changes, which is the
/// test, and `b` makes them itself.
struct Node {
    meta: Arc<Meta>,
    a: View,
    b: View,
    asked: Mutex<tokio::sync::mpsc::UnboundedReceiver<SyncRequest>>,
    tmp: Ino,
    disk: Disk,
}

impl Node {
    fn new(meta: Meta, disk: Option<Disk>) -> Self {
        let meta = Arc::new(meta);
        let (mut a, a_dir, asked) = holder_fs(meta.clone(), false);
        a.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
        let (mut b, b_dir, b_asked) = holder_fs(meta.clone(), false);
        std::mem::forget(b_asked);
        let mut disk = disk.unwrap_or_else(|| Disk {
            cache: a.cache.clone(),
            store: a.store.clone(),
            _dirs: Vec::new(),
        });
        disk._dirs.extend([a_dir, b_dir]);
        for fs in [&mut a, &mut b] {
            (fs.cache, fs.store) = (disk.cache.clone(), disk.store.clone());
        }
        let tmp = match meta.lookup(ROOT_INO, "tmp").unwrap() {
            Some(tmp) => tmp.ino,
            None => {
                let tmp = meta.mkdir(ROOT_INO, "tmp", 0o755, 0, 0).unwrap().ino;
                let set = constellation_meta::SetXattrMode::Set;
                meta.set_xattr(tmp, constellation_meta::SCRATCH_XATTR, b"1", set)
                    .unwrap();
                tmp
            }
        };
        Self {
            meta,
            a,
            b,
            asked: Mutex::new(asked),
            tmp,
            disk,
        }
    }

    /// The node stops, also in the middle of something, and `path` can be opened
    /// again.
    fn stop(self) -> Disk {
        let (meta, disk) = (Arc::downgrade(&self.meta), self.disk);
        drop((self.meta, self.a, self.b));
        assert_eq!(meta.strong_count(), 0, "the store is still open");
        disk
    }

    fn in_memory() -> Self {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(1).unwrap();
        Self::new(meta, None)
    }

    /// `tmp/f` with `content`, stored.
    fn file(&self, content: &[u8]) -> Ino {
        let ino = self.meta.allocate_ino(self.tmp).unwrap();
        self.meta
            .scratch_create(self.tmp, "f", ino, 0o644, 0, 0)
            .unwrap();
        store(&self.b, ino, content).unwrap();
        ino
    }

    fn private(&self) -> Option<Ino> {
        let entry = self.meta.scratch_lookup(self.tmp, "f").unwrap();
        entry.map(|attr| attr.ino)
    }

    fn published(&self) -> Option<Ino> {
        let entry = self.meta.lookup(ROOT_INO, "out").unwrap();
        entry.map(|attr| attr.ino)
    }

    /// `mv tmp/f out` in `a`: the sequencer `ends` it, after `meanwhile`. The
    /// publish that was asked for, and the answer of the rename.
    fn publish(
        &self,
        ends: Ends,
        meanwhile: impl FnOnce(),
    ) -> (Option<(MutateOp, Rid)>, Result<(), Code>) {
        let mut meanwhile = Some(meanwhile);
        self.publish_with(|| {}, true, ends, &mut || {
            if let Some(meanwhile) = meanwhile.take() {
                meanwhile();
            }
        })
    }

    /// `before` runs on the rename's thread; `drains`: S3 takes the chunks.
    fn publish_with(
        &self,
        before: impl FnOnce() + Send,
        drains: bool,
        ends: Ends,
        meanwhile: &mut dyn FnMut(),
    ) -> (Option<(MutateOp, Rid)>, Result<(), Code>) {
        let mut asked = self.asked.lock().unwrap_or_else(|e| e.into_inner());
        std::thread::scope(|scope| {
            let program = scope.spawn(|| {
                before();
                rename(&self.a, self.tmp)
            });
            let started = Instant::now();
            let mut publish = None;
            while !program.is_finished() {
                match asked.try_recv() {
                    Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                        assert!(matches!(op, MutateOp::Publish { .. }), "{op:?}");
                        assert!(publish.is_none(), "asked twice");
                        meanwhile();
                        let run = || execute_mutate(&self.meta, &op, Some(rid)).unwrap();
                        let answer = match ends {
                            Ends::Runs => ClientReply::Outcome(MutateOutcome::Accepted {
                                epoch: 1,
                                records: run(),
                            }),
                            Ends::Refused => {
                                ClientReply::Outcome(MutateOutcome::Errno(Code::NoSpace))
                            }
                            Ends::InDoubt { ran } => {
                                if ran {
                                    run();
                                }
                                ClientReply::InDoubt
                            }
                        };
                        let _ = reply.send(answer);
                        publish = Some((op, rid));
                    }
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        let failure = || crate::sync::SyncFailure {
                            class: crate::sync::ErrorClass::Permanent,
                            message: "no S3".into(),
                        };
                        let answer = if drains { Ok(()) } else { Err(failure()) };
                        let _ = reply.send(answer);
                    }
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_millis(1)),
                }
                if started.elapsed() > PATIENCE {
                    // (Or the rename would wait for ever, and the scope for it.)
                    asked.close();
                    while asked.try_recv().is_ok() {}
                    panic!("stuck");
                }
            }
            let answer = program
                .join()
                .unwrap_or_else(|p| std::panic::resume_unwind(p));
            (publish, answer)
        })
    }
}

fn rename(fs: &View, tmp: Ino) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Rename, &who);
    let (from, to) = (Name::new("f"), Name::new("out"));
    let flags = RenameFlags::empty();
    let done = Blocking::run(|r| fs.rename(&cx, tmp, from, ROOT_INO, to, flags, r));
    code(done).map(drop)
}

fn write(fs: &View, ino: Ino, data: &[u8]) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Write, &who);
    let data = WriteData::Borrowed(data);
    let none = OpenFlags::empty();
    code(Blocking::run(|r| {
        fs.write(&cx, ino, Fh(0), 0, data, none, r)
    }))
    .map(drop)
}

/// Write `data` at the start of `ino`, and `fsync`.
fn store(fs: &View, ino: Ino, data: &[u8]) -> Result<(), Code> {
    write(fs, ino, data)?;
    fs.flush_inode(ino, false)
}

fn close(fs: &View, ino: Ino) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Flush, &who);
    code(Blocking::run(|r| {
        fs.flush(&cx, ino, Fh(0), LockOwner(0), r)
    }))
}

fn read(fs: &View, ino: Ino) -> Vec<u8> {
    let read = fs.do_read(ino, 0, 1 << 20).unwrap();
    read.contiguous().unwrap().to_vec()
}

fn open(fs: &View, ino: Ino, flags: OpenFlags) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Open, &who);
    code(Blocking::run(|r| {
        fs.open(&cx, ino, flags, OpenOwner::NONE, r)
    }))
    .map(drop)
}

fn lookup(fs: &View, parent: Ino, name: &str) -> Result<Ino, Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Lookup, &who);
    let entry = code(Blocking::run(|r| {
        fs.lookup(&cx, parent, Name::new(name), r)
    }));
    entry.map(|entry| entry.attr.ino)
}

fn setattr(fs: &View, ino: Ino, fh: Option<Fh>, set: &SetAttr) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Setattr, &who);
    code(Blocking::run(|r| fs.setattr(&cx, ino, fh, set, r))).map(drop)
}

fn setxattr(fs: &View, ino: Ino) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Setxattr, &who);
    let (name, flags) = (
        XattrName::new("user.x"),
        constellation_vfs::SetXattrFlags::empty(),
    );
    code(Blocking::run(|r| {
        fs.setxattr(&cx, ino, name, b"1", flags, r)
    }))
}

fn cut(size: u64) -> SetAttr {
    SetAttr {
        size: Some(size),
        ..SetAttr::default()
    }
}

/// An `fsync` through another view while the rename waits for the sequencer: it
/// waits too, and its bytes are then in the file that the rename left, or it
/// fails. Before: it answered success, and the publish that was already on its
/// way dropped the bytes.
#[test]
fn an_fsync_during_a_publish_is_in_the_file_it_leaves() {
    for ends in ENDS {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        let b = &node.b;
        write(b, ino, b"SECOND").unwrap();
        let (synced, answer) = std::thread::scope(|scope| {
            let mut writer = None;
            let (_, answer) = node.publish(ends, || {
                writer = Some(scope.spawn(move || b.flush_inode(ino, false)));
                std::thread::sleep(A_WHILE);
            });
            (writer.unwrap().join().unwrap(), answer)
        });
        let private = node.private().map(|ino| read(b, ino));
        let out = node.published().map(|ino| read(b, ino));
        let (first, second) = (Some(b"first".to_vec()), Some(b"SECOND".to_vec()));
        match ends {
            Ends::Runs => {
                assert_eq!((answer, synced), (Ok(()), Ok(())), "{ends:?}");
                assert_eq!((private, out), (None, second), "{ends:?}");
            }
            Ends::Refused => {
                assert_eq!((answer, synced), (Err(Code::NoSpace), Ok(())), "{ends:?}");
                assert_eq!((private, out), (second, None), "{ends:?}");
            }
            // A descriptor from before has the published file.
            Ends::InDoubt { ran: true } => {
                assert_eq!((answer, synced), (Err(Code::Io), Ok(())), "{ends:?}");
                assert_eq!((private, out), (first, second), "{ends:?}");
            }
            Ends::InDoubt { ran: false } => {
                assert_eq!(answer, Err(Code::Io), "{ends:?}");
                assert_eq!(synced, Err(Code::Stale), "{ends:?}: no such file");
                assert_eq!((private, out), (first, None), "{ends:?}");
            }
        }
    }
}

/// So do the other changes of the file: they are in the file that is left.
#[test]
fn other_changes_wait_for_a_publish_too() {
    for ends in [Ends::Runs, Ends::Refused] {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        let (b, tmp) = (&node.b, node.tmp);
        let (changes, removed, answer) = std::thread::scope(|scope| {
            let mut threads = None;
            let (_, answer) = node.publish(ends, || {
                let changes = scope.spawn(move || {
                    let mode = SetAttr {
                        mode: Some(0o600),
                        ..SetAttr::default()
                    };
                    setattr(b, ino, Some(Fh(0)), &mode)?;
                    setattr(b, ino, Some(Fh(0)), &cut(3))?;
                    setxattr(b, ino)
                });
                std::thread::sleep(A_WHILE);
                assert!(!changes.is_finished(), "{ends:?}: did not wait");
                threads = Some(changes);
            });
            let changes = threads.unwrap().join().unwrap();
            let who = Caller::root();
            let cx = OpCtx::new(OpKind::Unlink, &who);
            let removed = Blocking::run(|r| b.unlink(&cx, tmp, Name::new("f"), r));
            (changes, code(removed), answer)
        });
        assert_eq!(changes, Ok(()), "{ends:?}");
        if ends == Ends::Runs {
            assert_eq!((answer, removed), (Ok(()), Err(Code::NotFound)));
            let out = node.meta.lookup(ROOT_INO, "out").unwrap().unwrap();
            assert_eq!((out.mode & 0o777, out.size), (0o600, 3));
            assert_eq!(node.meta.get_xattr(ino, "user.x").unwrap().unwrap(), b"1");
            assert_eq!(read(b, ino), b"fir");
        } else {
            assert_eq!((answer, removed), (Err(Code::NoSpace), Ok(())));
        }
    }
}

/// A wait for a rename ends, with an error, and what was written stays.
#[test]
fn a_wait_for_a_publish_is_bounded() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    write(&node.b, ino, b"SECOND").unwrap();
    let (_, answer) = node.publish(Ends::Refused, || {
        let mut soon = Some(Instant::now() + A_WHILE);
        assert_eq!(node.b.await_publish(ino, &mut soon), Err(Code::Io));
        // Nor does anybody wait with the inode's operation lock.
        let _op = node.b.inode_ops.lock(ino);
        let started = Instant::now();
        assert_eq!(node.b.flush_inode(ino, false), Err(Code::Io));
        assert!(started.elapsed() < Duration::from_secs(5), "waited");
    });
    assert_eq!(answer, Err(Code::NoSpace));
    node.b.flush_inode(ino, false).unwrap();
    assert_eq!(read(&node.a, ino), b"SECOND");
}

/// Whatever a publish that ends in doubt needs is there before it is sent, or
/// it is not sent and the file is as before. Before: the number was fetched
/// after the doubt, and without one both files kept the old one.
#[test]
fn a_publish_that_could_not_be_kept_apart_is_not_sent() {
    for (fault, drains) in [
        (Some("allocate ino"), true),
        (Some("scratch publish end"), false),
        (None, false),
    ] {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        let arm = || {
            if let Some(what) = fault {
                fail_reads_on_this_thread_for_tests(what, 0, 1);
            }
        };
        let doubt = Ends::InDoubt { ran: false };
        let (sent, answer) = node.publish_with(arm, drains, doubt, &mut || {});
        assert_eq!(answer, Err(Code::Io), "{fault:?}");
        assert!(
            sent.is_none(),
            "{fault:?}: sent without a number for the private file"
        );
        let private = node.private().unwrap();
        // (Frozen without an end: in doubt like any other.)
        assert_eq!(private == ino, fault != Some("scratch publish end"));
        assert_eq!(read(&node.b, private), b"first");
        store(&node.b, private, b"SECOND").unwrap();
        assert_eq!(read(&node.a, private), b"SECOND");
        assert_eq!(node.published(), None);
        assert_eq!(node.a.cache.named_chunks().len(), 1, "named for nobody");
    }
}

/// While the private file cannot get its own number, nothing is confirmed for
/// either file, what it has can be read, and `status` names it. Before: a
/// warning in the log, and both went on under one number.
#[test]
fn two_files_with_one_number_take_no_change() {
    const APART: &str = "scratch move apart";
    for ran in [true, false] {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        write(&node.b, ino, b"SECOND").unwrap();
        // The rename's own attempt fails, on its thread.
        let arm = || fail_reads_on_this_thread_for_tests(APART, 0, 1);
        let ends = Ends::InDoubt { ran };
        let (sent, answer) = node.publish_with(arm, true, ends, &mut || {});
        assert_eq!(answer, Err(Code::Io));
        let publish = sent.unwrap();

        fail_reads_on_this_thread_for_tests(APART, 0, 1000);
        for fs in [&node.a, &node.b] {
            assert_eq!(write(fs, ino, b"third"), Err(Code::Io), "write, {ran}");
            assert_eq!(open(fs, ino, RDWR), Err(Code::Io), "open, {ran}");
            assert_eq!(setattr(fs, ino, Some(Fh(0)), &cut(0)), Err(Code::Io));
            assert_eq!(setxattr(fs, ino), Err(Code::Io));
            assert_eq!(rename(fs, node.tmp), Err(Code::Io), "rename, {ran}");
            assert_eq!(lookup(fs, node.tmp, "f"), Ok(ino));
            assert_eq!(open(fs, ino, OpenFlags::READ), Ok(()));
        }
        // (Not `fs.fsync`, which asks `a`'s sequencer.)
        assert_eq!(
            node.b.flush_inode(ino, false),
            Err(Code::Io),
            "fsync, {ran}"
        );
        assert_eq!(close(&node.b, ino), Err(Code::Io), "close, {ran}");
        assert_eq!(read(&node.a, ino), b"first");
        let named = crate::held::status(&node.meta).scratch_in_doubt;
        assert_eq!(named.len(), 1);
        let file = &named[0];
        assert_eq!((file.ino, file.parent, &*file.name), (ino, node.tmp, "f"));
        assert!(armed_read_faults_for_tests(APART) > 0, "not enough faults");

        // Another node writes to the published file: the private name does not
        // lead there.
        if ran {
            let mut other = node.meta.manifest(ino).unwrap().unwrap();
            other = Manifest {
                file_len: 3,
                ..Manifest::decode(&other).unwrap()
            }
            .encode();
            node.meta.set_manifest(ino, &other, 3).unwrap();
            assert_eq!(lookup(&node.a, node.tmp, "f"), Err(Code::Io));
        }

        fail_reads_on_this_thread_for_tests(APART, 0, 0);
        let private = lookup(&node.a, node.tmp, "f").unwrap();
        assert_ne!(private, ino, "one number for two files");
        assert!(crate::held::status(&node.meta).scratch_in_doubt.is_empty());
        store(&node.b, private, b"mine!").unwrap();
        if !ran {
            execute_mutate(&node.meta, &publish.0, Some(publish.1)).unwrap();
        }
        assert_eq!(read(&node.a, private), b"mine!");
        assert_eq!(read(&node.a, ino), if ran { &b"fir"[..] } else { b"first" });
    }
}

/// The publish ran, and only its end failed: the same.
#[test]
fn a_publish_whose_end_fails_leaves_two_files() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    let arm = || fail_reads_on_this_thread_for_tests("scratch publish end", 0, 1);
    let (_, answer) = node.publish_with(arm, true, Ends::Runs, &mut || {});
    assert_eq!(answer, Err(Code::Io));
    let private = node.private().unwrap();
    assert_ne!(private, ino, "one number for two files");
    store(&node.b, private, b"mine!").unwrap();
    assert_eq!(read(&node.b, ino), b"first");
}

/// The kernel takes the private name for the published file for as long as it
/// knows the entry. Whatever may have come by that name is sent back to look it
/// up, and a descriptor is not. Before: `open("tmp/f", O_TRUNC)` after the
/// failed rename emptied the published file.
#[test]
fn the_private_name_does_not_lead_to_the_published_file() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    let (_, answer) = node.publish(Ends::InDoubt { ran: true }, || {});
    assert_eq!(answer, Err(Code::Io));
    let since = Instant::now();
    for fs in [&node.a, &node.b] {
        for flags in [RDWR, OpenFlags::READ, OpenFlags::WRITE | OpenFlags::TRUNC] {
            assert_eq!(open(fs, ino, flags), Err(Code::Stale), "{flags:?}");
        }
        assert_eq!(
            setattr(fs, ino, None, &cut(0)),
            Err(Code::Stale),
            "truncate"
        );
        assert_eq!(setxattr(fs, ino), Err(Code::Stale), "setxattr");
    }
    let private = lookup(&node.a, node.tmp, "f").unwrap();
    assert_ne!(private, ino);
    open(&node.b, private, RDWR).unwrap();
    setattr(&node.b, private, None, &cut(0)).unwrap();
    assert_eq!(
        read(&node.b, ino),
        b"first",
        "the published file was changed"
    );
    store(&node.b, ino, b"later").unwrap();
    assert_eq!(read(&node.b, ino), b"later", "through a descriptor");
    // The name is known for one second at most.
    assert!(since.elapsed() < Duration::from_secs(1), "too slow to tell");
    std::thread::sleep(Duration::from_millis(2100));
    open(&node.b, ino, RDWR).unwrap();
}

/// The node stops at each step of a publish and starts again: the published
/// file is whole or not there, and nothing of the private one is left, which a
/// mount drops. Until then the bytes are in the one or the other.
#[test]
fn a_crash_during_a_publish_leaves_the_file_whole() {
    let content = b"first".to_vec();
    for (stop, ends) in [
        ("frozen", Ends::Runs),
        ("answered", Ends::Runs),
        ("answered", Ends::Refused),
        ("answered", Ends::InDoubt { ran: true }),
        ("answered", Ends::InDoubt { ran: false }),
        ("over", Ends::Runs),
        ("over", Ends::InDoubt { ran: true }),
    ] {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("meta");
        let meta = Meta::open(&path).unwrap();
        meta.set_node_prefix(1).unwrap();
        let node = Node::new(meta, None);
        let ino = node.file(&content);
        let before = || {
            let hook = move |step| {
                if step == stop {
                    std::panic::resume_unwind(Box::new("stopped"));
                }
            };
            PUBLISH_STEPS.with(|steps| steps.set(Box::new(hook)));
        };
        let run =
            std::panic::AssertUnwindSafe(|| node.publish_with(before, true, ends, &mut || {}));
        let stopped = std::panic::catch_unwind(run).is_err();
        assert_eq!(stopped, stop != "over");
        let disk = node.stop();

        let meta = Meta::open(&path).unwrap();
        let ran = stop != "frozen" && matches!(ends, Ends::Runs | Ends::InDoubt { ran: true });
        let private = |meta: &Meta| {
            let tmp = meta.lookup(ROOT_INO, "tmp").unwrap().unwrap().ino;
            meta.scratch_lookup(tmp, "f").unwrap()
        };
        let what = format!("{stop}, {ends:?}");
        let gone = stop == "over" && ends == Ends::Runs;
        assert_eq!(private(&meta).is_none(), gone, "{what}");
        meta.scratch_purge_all().unwrap();
        assert!(private(&meta).is_none(), "{what}");
        let node = Node::new(meta, Some(disk));
        assert_eq!(node.published(), ran.then_some(ino), "{what}");
        if ran {
            assert_eq!(read(&node.b, ino), content, "{what}");
        }
        // The number is free of its past.
        assert!(!node.meta.scratch_in_doubt(ino), "{what}");
        node.file(b"again");
        assert_eq!(node.publish(Ends::Runs, || {}).1, Ok(()), "{what}");
    }
}

/// Renames with every end, writes through both views before, during and after
/// them, S3 and store failures and restarts, against a model of the two files.
#[test]
fn the_two_files_are_what_was_confirmed() {
    let seeds: Vec<u64> = match std::env::var("SCRATCH_PUBLISH_SEEDS") {
        Ok(n) => (0..n.parse().unwrap()).collect(),
        Err(_) => (0..12).collect(),
    };
    for seed in seeds {
        one_run(seed);
    }
}

fn one_run(seed: u64) {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    let mut below = |n: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 33) % n
    };
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("meta");
    let meta = Meta::open(&path).unwrap();
    meta.set_node_prefix(1).unwrap();
    let mut node = Node::new(meta, None);
    // What each file has, and a publish that has not landed yet.
    let (mut private, mut out): (Option<Vec<u8>>, Option<Vec<u8>>) = (None, None);
    let mut late: Option<((MutateOp, Rid), Vec<u8>)> = None;
    let mut trace = Vec::new();
    for step in 0..40u32 {
        // (Of one length: a write replaces the whole content.)
        let new = format!("{seed:04} {step:04}").into_bytes();
        let does = below(10);
        trace.push(does);
        match does {
            0..=2 => {
                let fs = if below(2) == 0 { &node.a } else { &node.b };
                match node.private() {
                    Some(ino) => store(fs, ino, &new).unwrap(),
                    None => drop(node.file(&new)),
                }
                private = Some(new);
            }
            3 => {
                if let Some(ino) = node.published() {
                    store(&node.b, ino, &new).unwrap();
                    out = Some(new);
                }
            }
            4 => {
                // The publish in doubt arrives after all.
                if let Some(((op, rid), content)) = late.take() {
                    execute_mutate(&node.meta, &op, Some(rid)).unwrap();
                    out = Some(content);
                }
            }
            5 => {
                // A restart: the purge.
                let disk = node.stop();
                let meta = Meta::open(&path).unwrap();
                meta.scratch_purge_all().unwrap();
                node = Node::new(meta, Some(disk));
                private = None;
            }
            _ => {
                let Some(ino) = node.private() else {
                    continue;
                };
                // (One in doubt at a time: the model has one place for it.)
                let ends = match below(5) {
                    0 | 1 => Ends::Runs,
                    2 => Ends::Refused,
                    3 => Ends::InDoubt { ran: true },
                    _ if late.is_none() => Ends::InDoubt { ran: false },
                    _ => Ends::Refused,
                };
                let drains = below(6) != 0;
                let fault = match below(8) {
                    0 => Some("scratch publish end"),
                    1 => Some("scratch move apart"),
                    2 => Some("allocate ino"),
                    _ => None,
                };
                let arm = || {
                    if let Some(what) = fault {
                        fail_reads_on_this_thread_for_tests(what, 0, 1);
                    }
                };
                let during = below(2) == 0;
                // Written before the rename and stored during it, or both then.
                let written = below(2) == 0;
                let b = &node.b;
                let before = private.clone().unwrap();
                if written {
                    write(b, ino, &new).unwrap();
                }
                let finish = |new: &[u8]| match written {
                    true => b.flush_inode(ino, false),
                    false => store(b, ino, new),
                };
                let (sent, answer, synced) = std::thread::scope(|scope| {
                    let mut writer = None;
                    let (new, finish) = (&new, &finish);
                    let mut meanwhile = || {
                        if during {
                            writer = Some(scope.spawn(move || finish(new)));
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    };
                    let (sent, answer) = node.publish_with(arm, drains, ends, &mut meanwhile);
                    (sent, answer, writer.map(|w| w.join().unwrap()))
                });
                let synced = synced.or_else(|| written.then(|| finish(&new)));
                if synced.is_some_and(|synced| synced.is_err()) {
                    // The descriptor's last close.
                    b.drop_writes(ino);
                }
                let ran = matches!(ends, Ends::Runs | Ends::InDoubt { ran: true });
                let landed = sent.is_some() && ran;
                if landed {
                    out = Some(before.clone());
                }
                if answer.is_ok() {
                    private = None;
                }
                if synced == Some(Ok(())) {
                    // In the file that has the number the writer knew.
                    match node.private() == Some(ino) {
                        true => private = Some(new),
                        false => out = Some(new),
                    }
                }
                if ends == (Ends::InDoubt { ran: false }) {
                    late = sent.map(|publish| (publish, before));
                }
                let what = format!("seed {seed}, {trace:?}, {ends:?}, {fault:?}, {synced:?}");
                let ended = fault != Some("scratch publish end");
                assert_eq!(
                    answer.is_ok(),
                    landed && ends == Ends::Runs && ended,
                    "{what}"
                );
                let refused = [Code::Io, Code::Stale, Code::NotFound];
                assert!(
                    synced.is_none_or(|synced| synced.err().is_none_or(|e| refused.contains(&e))),
                    "{what}"
                );
            }
        }
        // (Reading the names lets a file that waits for its number have it.)
        let what = format!("seed {seed}, {trace:?}");
        let name = |parent, name: &str| lookup(&node.b, parent, name).ok();
        let got = name(node.tmp, "f").map(|ino| read(&node.b, ino));
        assert_eq!(got, private, "private, {what}");
        let got = node.published().map(|ino| read(&node.b, ino));
        assert_eq!(got, out, "published, {what}");
    }
}
