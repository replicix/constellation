//! A rename out of a scratch directory leads to one file or, in doubt, to two,
//! and what is written at any moment is in the right one or was refused.

use super::durable_ack_tests::holder_fs;
use super::ops::PUBLISH_STEPS;
use super::staged_damage_tests::Files;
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
    /// An error that a refusal can have too, but it ran.
    RanWithAnError,
    InDoubt {
        ran: bool,
    },
}

const ENDS: [Ends; 5] = [
    Ends::Runs,
    Ends::Refused,
    Ends::RanWithAnError,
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
                            Ends::RanWithAnError => {
                                run();
                                ClientReply::Outcome(MutateOutcome::Errno(Code::Io))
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
    try_read(fs, ino).unwrap()
}

fn try_read(fs: &View, ino: Ino) -> Result<Vec<u8>, Code> {
    let read = fs.do_read(ino, 0, 1 << 20)?;
    Ok(read.contiguous().unwrap().to_vec())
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
            Ends::RanWithAnError | Ends::InDoubt { ran: true } => {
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

/// A close, an `fsync` and a `syncfs` that fail before they try to publish leave the
/// writes too: `status` names the file until they are out. Also if a read has the
/// session at that moment.
#[test]
fn what_fails_before_the_publish_is_listed() {
    type Fails = fn(&View, Ino) -> Result<(), Code>;
    let ways: [(&str, Fails); 4] = [
        ("close", close),
        ("release", |fs, ino| {
            let who = Caller::root();
            let cx = OpCtx::new(OpKind::Release, &who);
            let flags = OpenFlags::WRITE;
            code(Blocking::run(|r| {
                fs.release(&cx, ino, Fh(0), flags, None, r)
            }))
        }),
        ("fsync", |fs, ino| Files::new(fs).fsync(ino, Fh(0))),
        ("syncfs", |fs, _| Files::new(fs).sync_view()),
    ];
    for (what, fails) in ways {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        write(&node.b, ino, b"SECOND").unwrap();
        assert_eq!(node.b.failed_files(9), [], "{what}: only written so far");
        let (_, answer) = node.publish(Ends::Refused, || {
            // (Nobody waits for the rename with this lock.)
            let _op = node.b.inode_ops.lock(ino);
            assert_eq!(fails(&node.b, ino), Err(Code::Io), "{what}");
            let listed = node.b.failed_files(9);
            let [file] = &listed[..] else {
                panic!("{what}: {listed:?}");
            };
            assert_eq!((&*file.path, file.size), ("/tmp/f", 6), "{what}");
            // The failure can be noted while a read has the session.
            let writes = &node.b.writes;
            writes.forget_failed(ino);
            let ws = writes.detach(ino).unwrap();
            node.b.note_left(ino, Code::Io);
            writes.reattach(ino, ws);
            assert_eq!(node.b.failed_files(9).len(), 1, "{what}: a read runs");
        });
        assert_eq!(answer, Err(Code::NoSpace), "{what}");
        node.b.flush_inode(ino, false).unwrap();
        assert_eq!(node.b.failed_files(9), [], "{what}: published");
        assert_eq!(read(&node.a, ino), b"SECOND");
    }
}

/// Writes that were not published do not hold a private file as a descriptor does: it
/// would not go when its name does.
#[test]
fn a_private_file_is_not_held_for_its_unpublished_writes() {
    use crate::holds::OpenHandles;
    let node = Node::in_memory();
    let ino = node.file(b"first");
    write(&node.b, ino, b"SECOND").unwrap();
    node.b.note_left(ino, Code::Io);
    assert_eq!(node.b.failed_files(9).len(), 1, "setup");
    assert!(!node.b.open_inos().contains(&ino));
}

/// A cut of a private file joins its unpublished writes, also if they can't be published:
/// no other node has a newer version of it.
#[test]
fn a_cut_of_a_private_file_joins_its_unpublished_writes() {
    let mut node = Node::in_memory();
    let ino = node.file(&[1; 20_000]);
    write(&node.b, ino, b"SE").unwrap();
    node.b.note_left(ino, Code::Io);
    // (Nothing that the file had can be read.)
    let empty = Node::in_memory();
    (node.b.cache, node.b.store) = (empty.b.cache.clone(), empty.b.store.clone());
    assert_eq!(node.b.flush_inode(ino, false), Err(Code::Io), "setup");
    let fh = Files::new(&node.b).open(ino);
    let set = constellation_vfs::SetAttr {
        size: Some(1),
        ..Default::default()
    };
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Setattr, &who);
    let cut = Blocking::run(|r| node.b.setattr(&cx, ino, Some(fh), &set, r));
    assert_eq!(cut.map(drop).map_err(|e| e.code()), Ok(()));
    assert!(node.b.writes.has_session(ino));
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

type ByPath = (&'static str, fn(&View, Ino) -> Result<(), Code>);

/// Every change that names its file by the path, and an open for one.
const BY_PATH: [ByPath; 10] = [
    ("truncate", |fs, ino| setattr(fs, ino, None, &cut(2))),
    ("chmod", |fs, ino| {
        let mode = Some(0o600);
        let set = SetAttr {
            mode,
            ..SetAttr::default()
        };
        setattr(fs, ino, None, &set)
    }),
    ("chown", |fs, ino| {
        let uid = Some(7);
        let set = SetAttr {
            uid,
            ..SetAttr::default()
        };
        setattr(fs, ino, None, &set)
    }),
    ("utimens", |fs, ino| {
        let set = SetAttr {
            mtime: Some(constellation_vfs::TimeSet::At(77_000_000_000)),
            ..SetAttr::default()
        };
        setattr(fs, ino, None, &set)
    }),
    ("truncate and chmod", |fs, ino| {
        let mode = Some(0o600);
        setattr(fs, ino, None, &SetAttr { mode, ..cut(2) })
    }),
    ("setxattr", setxattr),
    ("removexattr", |fs, ino| {
        let who = Caller::root();
        let cx = OpCtx::new(OpKind::Removexattr, &who);
        let name = XattrName::new("user.old");
        code(Blocking::run(|r| fs.removexattr(&cx, ino, name, r)))
    }),
    ("link", |fs, ino| {
        let who = Caller::root();
        let cx = OpCtx::new(OpKind::Link, &who);
        let name = Name::new("second");
        code(Blocking::run(|r| fs.link(&cx, ino, ROOT_INO, name, r))).map(drop)
    }),
    ("open", |fs, ino| open(fs, ino, RDWR)),
    ("the truncate of a create", |fs, ino| {
        let mut waiter = super::lock_gate::Waiter::cancel(None);
        fs.setattr_size(FileRef::found(ino, Instant::now()), 0, &mut waiter)
    }),
];

/// When the rename comes that overtakes a change.
#[derive(Debug, Clone, Copy)]
enum Overtakes {
    /// The change arrives while it runs.
    Runs,
    /// All of it, right before the change reads the private row for this time
    /// (after so many others).
    Read(u32),
    /// The same, and the change goes on when the kernel has forgotten the name.
    Late(u32),
    /// As [`Self::Read`], for the private manifest.
    Manifest(u32),
    /// And for its attributes.
    Xattrs(u32),
}

/// Run `then` before this thread reads `what`, after `times` others.
fn before_read(what: &'static str, times: u32, then: Box<dyn FnOnce()>) {
    let next: Box<dyn FnOnce()> = match times {
        0 => then,
        _ => Box::new(move || before_read(what, times - 1, then)),
    };
    constellation_meta::run_before_read_on_this_thread_for_tests(what, next);
}

/// `change`, with a publish that `ends` so at `when`; `None`: it does not read
/// the private row, or manifest, that often.
fn overtaken<T: Send>(
    node: &Node,
    ino: Ino,
    change: impl Fn(&View, Ino) -> T + Send + Sync,
    ends: Ends,
    when: Overtakes,
) -> Option<T> {
    let (b, change) = (&node.b, &change);
    std::thread::scope(|scope| {
        let (what, times) = match when {
            Overtakes::Runs => {
                let mut thread = None;
                let _ = node.publish(ends, || {
                    thread = Some(scope.spawn(move || change(b, ino)));
                    std::thread::sleep(A_WHILE);
                });
                return Some(thread.unwrap().join().unwrap());
            }
            Overtakes::Read(times) | Overtakes::Late(times) => ("scratch_getattr", times),
            Overtakes::Manifest(times) => ("scratch_manifest", times),
            Overtakes::Xattrs(times) => ("scratch xattrs", times),
        };
        let (send, begin) = std::sync::mpsc::channel::<()>();
        let (over, wait) = std::sync::mpsc::channel::<()>();
        let thread = scope.spawn(move || {
            let rename = move || {
                send.send(()).unwrap();
                wait.recv_timeout(Duration::from_secs(20)).unwrap();
            };
            before_read(what, times, Box::new(rename));
            change(b, ino)
        });
        if begin.recv().is_err() {
            let _ = thread.join().unwrap();
            return None;
        }
        let _ = node.publish(ends, || {});
        if matches!(when, Overtakes::Late(_)) {
            std::thread::sleep(constellation_meta::SCRATCH_NAME_KNOWN + A_WHILE / 3);
        }
        over.send(()).unwrap();
        Some(thread.join().unwrap())
    })
}

/// What `f` had before, and what a change can have made of it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    cut: bool,
    set: (u32, u32, u32),
    time: bool,
    xattrs: (bool, bool),
}

const UNCHANGED: Seen = Seen {
    cut: false,
    set: (0o644, 0, 1),
    time: false,
    xattrs: (true, false),
};

impl Node {
    fn seen(&self, ino: Ino, private: bool) -> Option<Seen> {
        let attr = match private {
            true => self.meta.scratch_getattr(ino).unwrap()?,
            false => self.meta.getattr(ino).unwrap()?,
        };
        let has = |name| {
            let value = match private {
                true => self.meta.scratch_get_xattr(ino, name).unwrap(),
                false => self.meta.get_xattr(ino, name).unwrap(),
            };
            value.is_some()
        };
        Some(Seen {
            cut: read(&self.a, ino).len() < 5,
            set: (attr.mode & 0o777, attr.uid, attr.nlink),
            time: attr.mtime_ns == 77_000_000_000,
            xattrs: (has("user.old"), has("user.x")),
        })
    }
}

/// Another program's descriptor of the file, that can write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Writer {
    None,
    Idle,
    Unsaved,
}

/// One change by path, with a rename that `ends` so at `when`. `None`: it does
/// not read the private row that often. An error: what is wrong.
fn by_path(
    (what, change): ByPath,
    ends: Ends,
    writer: Writer,
    when: Overtakes,
) -> Option<Result<(), String>> {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    let set = constellation_meta::SetXattrMode::Set;
    (node.meta)
        .scratch_set_xattr(ino, "user.old", b"1", set)
        .unwrap();
    let b = &node.b;
    if writer != Writer::None {
        open(b, ino, RDWR).unwrap();
    }
    if writer == Writer::Unsaved {
        write(b, ino, b"WROTE").unwrap();
    }
    let changed = overtaken(&node, ino, change, ends, when)?;
    let mut wrong = Vec::new();
    if what == "open" && changed.is_ok() {
        // Where does it lead?
        let written = store(b, ino, b"NEW");
        let out = node.published().map(|out| read(&node.a, out));
        if written.is_err() || out.is_none_or(|out| !out.starts_with(b"NEW")) {
            wrong.push("a write through it is not in the published file");
        }
    }
    if writer == Writer::None {
        if b.writes.has_session(ino) {
            wrong.push("a session is left");
        }
    } else if b.flush_inode(ino, false).is_ok() && writer == Writer::Unsaved {
        // Its close: what it wrote is where its descriptor leads.
        if let Some(out) = node.published() {
            let data = read(&node.a, out);
            if what != "open" && !b"WROTE".starts_with(&data) {
                wrong.push("what the writer wrote is gone");
            }
        }
    }
    let private = node.private();
    let mine = private.and_then(|ino| node.seen(ino, true));
    let out = node.meta.getattr(ino).unwrap();
    let out = out.and_then(|_| node.seen(ino, false));
    let before = matches!(when, Overtakes::Read(_));
    let right = match (&mine, &out) {
        // The rename succeeded: there is one file.
        (None, Some(out)) if ends == Ends::Runs => match changed {
            Err(Code::CrossDevice) => what == "link" && *out == UNCHANGED,
            done => done.is_ok() && (*out != UNCHANGED || what == "open"),
        },
        // There are two. The published one has the change only if it was stored
        // before the rename, and then the private one has it too.
        (Some(mine), out) if ends != Ends::Runs => {
            let ran = ends == Ends::InDoubt { ran: true };
            let untouched = out.as_ref().is_none_or(|out| *out == UNCHANGED);
            out.is_some() == ran
                && (untouched || out.as_ref() == Some(mine))
                && match changed {
                    Err(Code::CrossDevice) => what == "link" && *mine == UNCHANGED,
                    Err(Code::Stale) => before || *mine == UNCHANGED,
                    Ok(()) => before && *mine != UNCHANGED && !matches!(what, "open" | "link"),
                    Err(_) => false,
                }
        }
        _ => false,
    };
    if !right {
        wrong.push("not in the right file");
    }
    if changed == Err(Code::Stale) {
        // The kernel looks the name up, and asks again.
        let link = Err(Code::CrossDevice);
        let expected = if what == "link" { link } else { Ok(()) };
        if private.is_none_or(|private| change(b, private) != expected) {
            wrong.push("refused again");
        }
    }
    if wrong.is_empty() {
        return Some(Ok(()));
    }
    let wrong = wrong.join(", ");
    Some(Err(format!(
        "{what}, {ends:?}, writer {writer:?}, {when:?}: {changed:?}, {wrong}\n    private {mine:?}\n    published {out:?}"
    )))
}

/// A change by the private name, through another view, that a rename overtakes,
/// at every point where the change can notice it, or could miss it: it is in the
/// file that the name leads to, or it is sent back to look the name up and no
/// file has it. The published file has it only if it was stored before the
/// rename read the file. Before: a truncate that waited for the rename cut the
/// published file, and answered success; one beside a program that writes left
/// the cut to that program's close; and whoever waited for longer than two
/// seconds changed the published file.
#[test]
fn a_change_by_path_is_in_the_file_of_that_name() {
    let (mut wrong, mut cases) = (Vec::new(), 0);
    let ends = [
        Ends::Runs,
        Ends::InDoubt { ran: true },
        Ends::InDoubt { ran: false },
    ];
    let writers = [Writer::None, Writer::Idle, Writer::Unsaved];
    let kinds = || (ends.into_iter()).flat_map(|ends| writers.map(|writer| (ends, writer)));
    for op in BY_PATH {
        for (ends, writer) in kinds() {
            for when in std::iter::once(Overtakes::Runs).chain((0..).map(Overtakes::Read)) {
                let Some(done) = by_path(op, ends, writer, when) else {
                    break;
                };
                cases += 1;
                wrong.extend(done.err());
            }
        }
        // (These sleep most of the time.)
        let late: Vec<_> = std::thread::scope(|scope| {
            let late = kinds().map(|(ends, writer)| {
                scope.spawn(move || by_path(op, ends, writer, Overtakes::Late(0)))
            });
            let late: Vec<_> = late.collect();
            late.into_iter().map(|case| case.join().unwrap()).collect()
        });
        for done in late {
            cases += 1;
            let unread = || Err(format!("{}: the private row is not read", op.0));
            wrong.extend(done.unwrap_or_else(unread).err());
        }
    }
    println!("{cases} cases");
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A create that found the private name, whose publish then ends in doubt before
/// the create uses the file: it is sent back, and the published file is not cut.
#[test]
fn a_create_whose_name_a_rename_took_away_is_sent_back() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    let opened = std::thread::scope(|scope| {
        let (send, begin) = std::sync::mpsc::channel::<()>();
        let (over, wait) = std::sync::mpsc::channel::<()>();
        let (b, tmp) = (&node.b, node.tmp);
        let create = scope.spawn(move || {
            let hook = move |step| {
                if step == "looked up" {
                    send.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(20)).unwrap();
                }
            };
            PUBLISH_STEPS.with(|steps| steps.set(Box::new(hook)));
            let flags = OpenFlags::WRITE | OpenFlags::TRUNC;
            let mut waiter = super::lock_gate::Waiter::cancel(None);
            b.open_existing(tmp, "f", flags, &Caller::root(), true, &mut waiter)
        });
        begin.recv_timeout(Duration::from_secs(20)).unwrap();
        let (_, answer) = node.publish(Ends::InDoubt { ran: true }, || {});
        assert_eq!(answer, Err(Code::Io));
        over.send(()).unwrap();
        create.join().unwrap()
    });
    assert_eq!(opened.map(drop), Err(Code::Stale));
    assert_eq!(node.published(), Some(ino));
    assert_eq!(read(&node.b, ino), b"first", "the published file was cut");
    assert_eq!(read(&node.b, node.private().unwrap()), b"first");
}

/// A truncate by path that a rename and the removal of the new name overtake:
/// a program that still has the file open keeps what it wrote. Before: it was
/// taken for stored, and dropped.
#[test]
fn a_truncate_of_a_file_that_is_gone_leaves_the_writes_of_its_descriptors() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    for fs in [&node.a, &node.b] {
        open(fs, ino, RDWR).unwrap();
    }
    write(&node.b, ino, b"WROTE").unwrap();
    let truncated = std::thread::scope(|scope| {
        let (send, begin) = std::sync::mpsc::channel::<()>();
        let (over, wait) = std::sync::mpsc::channel::<()>();
        let b = &node.b;
        let truncate = scope.spawn(move || {
            let hook = move |step| {
                if step == "truncate by name" {
                    send.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(20)).unwrap();
                }
            };
            ops::PUBLISH_STEPS.with(|steps| steps.set(Box::new(hook)));
            setattr(b, ino, None, &cut(2))
        });
        begin.recv_timeout(Duration::from_secs(20)).unwrap();
        node.publish(Ends::Runs, || {}).1.unwrap();
        let unlink = MutateOp::Unlink {
            parent: ROOT_INO,
            name: "out".into(),
        };
        execute_mutate(&node.meta, &unlink, None).unwrap();
        over.send(()).unwrap();
        truncate.join().unwrap()
    });
    assert_eq!(read(&node.b, ino), b"WROTE");
    assert_eq!(truncated, Err(Code::Stale));
}

/// Without a rename: what a program wrote and did not save yet is cut too, and
/// stored with the truncate.
#[test]
fn a_truncate_by_path_cuts_what_is_not_saved_yet() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    open(&node.b, ino, RDWR).unwrap();
    write(&node.b, ino, b"WROTE").unwrap();
    assert_eq!(setattr(&node.b, ino, None, &cut(2)), Ok(()));
    for fs in [&node.a, &node.b] {
        assert_eq!(read(fs, ino), b"WR");
    }
}

/// After a rename in doubt the private file has another number, and nothing has
/// the old one until the publish arrives. A read or seek through a descriptor
/// from before finds no file then, or the published one, also if it arrives
/// while they look: never an empty file.
#[test]
fn a_read_that_a_late_publish_overtakes_is_not_of_an_empty_file() {
    let content = b"published";
    for seeks in [false, true] {
        let look = |fs: &View, ino| {
            if !seeks {
                return try_read(fs, ino);
            }
            let data = fs.seek_sparse(ino, 0, constellation_vfs::SeekWhence::Data)?;
            Ok(content[usize::try_from(data).unwrap()..].to_vec())
        };
        let node = Node::in_memory();
        let ino = node.file(content);
        let (publish, renamed) = node.publish(Ends::InDoubt { ran: false }, || {});
        renamed.unwrap_err();
        assert_ne!(node.private(), Some(ino), "setup: not in doubt");
        assert_eq!(look(&node.b, ino), Err(Code::NotFound), "seeks: {seeks}");
        // It arrives after they looked in the shared namespace.
        let ((op, rid), meta) = (publish.unwrap(), node.meta.clone());
        let arrives = move || drop(execute_mutate(&meta, &op, Some(rid)).unwrap());
        before_read("scratch_manifest", 0, Box::new(arrives));
        assert_eq!(look(&node.b, ino), Err(Code::NotFound), "seeks: {seeks}");
        assert_eq!(node.published(), Some(ino), "setup: it did not arrive");
        assert_eq!(look(&node.b, ino).unwrap(), content);
    }
}

/// A private file without content is one: it reads as empty.
#[test]
fn an_empty_private_file_is_not_a_missing_one() {
    let node = Node::in_memory();
    let ino = node.meta.allocate_ino(node.tmp).unwrap();
    let made = node.meta.scratch_create(node.tmp, "f", ino, 0o644, 0, 0);
    made.unwrap();
    assert_eq!(try_read(&node.b, ino), Ok(Vec::new()));
    let hole = constellation_vfs::SeekWhence::Hole;
    let seek = node.b.seek_sparse(ino, 0, hole);
    assert_eq!(seek, Err(Code::NoDeviceOrAddress));
}

/// A `touch` by path of a file that has unsaved writes, when a rename has just
/// begun: it waits. Before: `EIO`, as it held the lock that such a wait must not
/// hold.
#[test]
fn a_touch_waits_for_a_rename_that_has_just_begun() {
    let touch = BY_PATH.into_iter().find(|op| op.0 == "utimens").unwrap();
    for times in 0.. {
        let node = Node::in_memory();
        let ino = node.file(b"first");
        open(&node.b, ino, RDWR).unwrap();
        write(&node.b, ino, b"WROTE").unwrap();
        let (send, begin) = std::sync::mpsc::channel::<()>();
        let (over, wait) = std::sync::mpsc::channel::<()>();
        let b = &node.b;
        let done = std::thread::scope(|scope| {
            let thread = scope.spawn(move || {
                let begun = move || {
                    send.send(()).unwrap();
                    wait.recv_timeout(Duration::from_secs(20)).unwrap();
                };
                before_read("scratch_getattr", times, Box::new(begun));
                touch.1(b, ino)
            });
            if begin.recv().is_err() {
                let _ = thread.join().unwrap();
                return None;
            }
            let (_, renamed) = node.publish(Ends::Runs, || {
                over.send(()).unwrap();
                std::thread::sleep(A_WHILE);
            });
            assert_eq!(renamed, Ok(()));
            Some(thread.join().unwrap())
        });
        let Some(done) = done else {
            assert!(times > 0, "it does not read the private row");
            return;
        };
        assert_eq!(done, Ok(()), "before read {times}");
    }
}

/// An error that says nothing about whether the publish ran, when it did.
#[test]
fn a_publish_that_ran_and_failed_leaves_two_files() {
    let node = Node::in_memory();
    let ino = node.file(b"first");
    let (_, answer) = node.publish(Ends::RanWithAnError, || {});
    assert_eq!(answer, Err(Code::Io));
    let private = node.private().unwrap();
    assert_ne!(private, ino, "one number for two files");
    store(&node.b, private, b"mine!").unwrap();
    assert_eq!(node.published(), Some(ino));
    assert_eq!(read(&node.b, ino), b"first");
}

/// The shared namespace has no such file yet, and then the private one is gone:
/// a rename came in between. Before: a read answered zeros, and a `stat`, an
/// open or a write that there is no such file.
#[test]
fn a_file_published_between_two_lookups_is_found() {
    type Use = fn(&View, Ino) -> Result<Vec<u8>, Code>;
    let uses: [(&str, Use, &[u8]); 6] = [
        ("read", try_read, b"first"),
        (
            "stat",
            |fs, ino| {
                let attr = fs.current_attr(ino)?.ok_or(Code::NotFound)?;
                Ok(vec![0; usize::try_from(attr.size).unwrap()])
            },
            &[0; 5],
        ),
        (
            "open",
            |fs, ino| open(fs, ino, OpenFlags::READ).map(|()| Vec::new()),
            b"",
        ),
        (
            "write",
            |fs, ino| {
                fs.do_write(ino, 1, b"XY")?;
                fs.flush_inode(ino, false)?;
                try_read(fs, ino)
            },
            b"fXYst",
        ),
        (
            "getxattr",
            |fs, ino| {
                let who = Caller::root();
                let cx = OpCtx::new(OpKind::Getxattr, &who);
                let name = XattrName::new("user.old");
                code(Blocking::run(|r| fs.getxattr(&cx, ino, name, r)))
            },
            b"1",
        ),
        (
            "listxattr",
            |fs, ino| {
                let who = Caller::root();
                let cx = OpCtx::new(OpKind::Listxattr, &who);
                let names = code(Blocking::run(|r| fs.listxattr(&cx, ino, r)))?;
                Ok(vec![0; names.len()])
            },
            &[0],
        ),
    ];
    let mut wrong = Vec::new();
    for (what, using, expected) in uses {
        for when in [Overtakes::Read, Overtakes::Manifest, Overtakes::Xattrs] {
            for when in (0..).map(when) {
                let node = Node::in_memory();
                let ino = node.file(b"first");
                let set = constellation_meta::SetXattrMode::Set;
                (node.meta)
                    .scratch_set_xattr(ino, "user.old", b"1", set)
                    .unwrap();
                let Some(got) = overtaken(&node, ino, using, Ends::Runs, when) else {
                    break;
                };
                if got.as_deref() != Ok(expected) {
                    wrong.push(format!("{what}, {when:?}: {got:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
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
    let (mut private, mut out): (Option<File>, Option<File>) = (None, None);
    let mut late: Option<((MutateOp, Rid), File)> = None;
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
                private.get_or_insert_default().data = new;
            }
            3 => {
                if let Some(ino) = node.published() {
                    store(&node.b, ino, &new).unwrap();
                    out.as_mut().unwrap().data = new;
                }
            }
            4 => {
                // The publish in doubt arrives after all.
                if let Some(((op, rid), file)) = late.take() {
                    execute_mutate(&node.meta, &op, Some(rid)).unwrap();
                    lands(&node, &mut out, file);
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
                let ends = match below(6) {
                    0 | 1 => Ends::Runs,
                    2 => Ends::Refused,
                    3 => Ends::InDoubt { ran: true },
                    4 => Ends::RanWithAnError,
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
                // What another program does during the rename.
                let change = match below(6) {
                    0 => Change::None,
                    1 => Change::Written,
                    2 => Change::WrittenThen,
                    3 => Change::Truncate,
                    4 => Change::Chmod(0o600 + step % 0o77),
                    _ => Change::TruncateOfCreate,
                };
                let b = &node.b;
                if change == Change::Written {
                    write(b, ino, &new).unwrap();
                }
                let before = private.clone().unwrap();
                // (Not in the thread, which may start after the rename: the name
                // led to `ino` before it.)
                let looked_up = Instant::now();
                let finish = |new: &[u8]| match change {
                    Change::None => Ok(()),
                    // Written before the rename and stored during it, or both then.
                    Change::Written => b.flush_inode(ino, false),
                    Change::WrittenThen => store(b, ino, new),
                    Change::Truncate => setattr(b, ino, None, &cut(4)),
                    Change::TruncateOfCreate => {
                        let mut waiter = super::lock_gate::Waiter::cancel(None);
                        b.setattr_size(FileRef::found(ino, looked_up), 4, &mut waiter)
                    }
                    Change::Chmod(mode) => {
                        let mode = Some(mode);
                        let set = SetAttr {
                            mode,
                            ..SetAttr::default()
                        };
                        setattr(b, ino, None, &set)
                    }
                };
                let (sent, answer, done) = std::thread::scope(|scope| {
                    let mut other = None;
                    let (new, finish) = (&new, &finish);
                    let mut meanwhile = || {
                        other = Some(scope.spawn(move || finish(new)));
                        std::thread::sleep(Duration::from_millis(5));
                    };
                    let (sent, answer) = node.publish_with(arm, drains, ends, &mut meanwhile);
                    (sent, answer, other.map(|other| other.join().unwrap()))
                });
                // (Not sent: it comes after the rename.)
                let done = done.unwrap_or_else(|| finish(&new));
                if done.is_err() {
                    // The descriptor's last close.
                    b.drop_writes(ino);
                }
                let what =
                    format!("seed {seed}, {trace:?}, {ends:?}, {fault:?}, {change:?}, {done:?}");
                let ran = !matches!(ends, Ends::Refused | Ends::InDoubt { ran: false });
                let landed = sent.is_some() && ran;
                if landed {
                    lands(&node, &mut out, before.clone());
                }
                if answer.is_ok() {
                    private = None;
                }
                // The file that has the number now. None: the publish found the
                // same content there already.
                let apart = answer.is_err() && node.private() != Some(ino);
                let has = if node.private() == Some(ino) {
                    private.as_mut()
                } else if node.published() == Some(ino) {
                    out.as_mut()
                } else {
                    None
                };
                match (change, done, has) {
                    (Change::None, ..) => {}
                    // By a descriptor.
                    (Change::Written | Change::WrittenThen, Ok(()), Some(has)) => has.data = new,
                    (Change::Written | Change::WrittenThen, Err(e), None) => {
                        assert!([Code::Stale, Code::NotFound].contains(&e), "{what}");
                    }
                    // By the name, which two files have had.
                    (_, Err(Code::Stale), _) if apart => {}
                    (Change::Chmod(mode), Ok(()), Some(has)) if !apart => has.mode = mode,
                    (Change::Truncate | Change::TruncateOfCreate, Ok(()), Some(has)) if !apart => {
                        has.data.truncate(4);
                    }
                    (_, Err(Code::Stale | Code::NotFound), None) => {}
                    // Of no file, like one that was unlinked and reaped: the
                    // create finds no attributes then and begins again.
                    (Change::TruncateOfCreate, Ok(()), None) => {
                        assert_eq!(b.current_attr(ino), Ok(None), "{what}");
                        b.drop_writes(ino);
                    }
                    _ => panic!("{what}, apart: {apart}"),
                }
                if ends == (Ends::InDoubt { ran: false }) {
                    late = sent.map(|publish| (publish, before));
                }
                let ended = fault != Some("scratch publish end");
                let runs = landed && ends == Ends::Runs && ended;
                assert_eq!(answer.is_ok(), runs, "{what}");
            }
        }
        // (Reading the names lets a file that waits for its number have it.)
        let what = format!("seed {seed}, {trace:?}");
        let file = |ino, attr: Option<FileAttr>| File {
            data: read(&node.b, ino),
            mode: attr.unwrap().mode & 0o777,
        };
        let named = lookup(&node.b, node.tmp, "f")
            .ok()
            .filter(|_| node.private().is_some());
        let got = named.map(|ino| file(ino, node.meta.scratch_getattr(ino).unwrap()));
        assert_eq!(got, private, "private, {what}");
        let got = node
            .published()
            .map(|ino| file(ino, node.meta.getattr(ino).unwrap()));
        assert_eq!(got, out, "published, {what}");
    }
}

/// The publish of `file` runs. Over the same content it may leave what is there.
fn lands(node: &Node, out: &mut Option<File>, mut file: File) {
    if let Some(old) = out.as_ref().filter(|old| old.data == file.data) {
        let attr = node.meta.lookup(ROOT_INO, "out").unwrap().unwrap();
        if attr.mode & 0o777 == old.mode {
            file.mode = old.mode;
        }
    }
    *out = Some(file);
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct File {
    data: Vec<u8>,
    mode: u32,
}

impl Default for File {
    fn default() -> Self {
        Self {
            data: Vec::new(),
            mode: 0o644,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    None,
    Written,
    WrittenThen,
    Truncate,
    TruncateOfCreate,
    Chmod(u32),
}
