//! A truncate that fails has cut nothing: not a byte that an `fsync` answered
//! for, nor one that is only written, whatever the reason and whichever call
//! publishes the file next. One in doubt has either cut the file or not, and
//! what is published next agrees with that.

use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_authority::ClientReply;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{execute_mutate, MutateOp, MutateOutcome};
use constellation_vfs::{
    Blocking, Caller, CancelToken, Durability, FallocateMode, Fh, LockOwner, Name, OpCtx, OpKind,
    OpenFlags, SetAttr, Vfs, WriteData,
};

const CHUNK: u64 = constellation_fs_core::DEFAULT_CHUNK_SIZE as u64;

/// Two chunks and a half.
fn content() -> Vec<u8> {
    (0..CHUNK * 5 / 2).map(|i| (i % 251) as u8 + 1).collect()
}

/// What the sequencer makes of the truncate.
#[derive(Clone, Copy, Debug)]
enum Fails {
    With(Code),
    LockLapsed,
    /// Refused for good at its deadline.
    Abandoned,
    /// In doubt: it ran, or it never does.
    InDoubt {
        ran: bool,
    },
    /// The engine is on its way out.
    NoAnswer,
}

#[derive(Clone, Copy, Debug)]
enum Way {
    Ftruncate,
    OpenTrunc,
}

fn truncate(fs: &View, ino: Ino, size: u64, way: Way) -> Result<(), Code> {
    let who = Caller::root();
    match way {
        Way::OpenTrunc => fs.setattr_size(
            FileRef::found(ino, Instant::now()),
            size,
            &mut super::lock_gate::Waiter::cancel(None),
        ),
        Way::Ftruncate => {
            let set = SetAttr {
                size: Some(size),
                ..SetAttr::default()
            };
            let cx = OpCtx::new(OpKind::Setattr, &who);
            Blocking::run(|r| fs.setattr(&cx, ino, None, &set, r))
                .map(|_| ())
                .map_err(|e| e.code())
        }
    }
}

fn write(fs: &View, ino: Ino, at: u64, data: &[u8], stop: Stop) -> Result<(), Code> {
    let who = Caller::root();
    let cx = stop.of(OpCtx::new(OpKind::Write, &who));
    let data = WriteData::Borrowed(data);
    Blocking::run(|r| fs.write(&cx, ino, Fh(0), at, data, OpenFlags::empty(), r))
        .map(|_| ())
        .map_err(|e| e.code())
}

/// What ends a wait early.
#[derive(Clone, Copy)]
enum Stop<'a> {
    Nothing,
    Signal(&'a CancelToken),
    Deadline(std::time::Instant),
}

impl<'a> Stop<'a> {
    fn of<'c>(self, mut cx: OpCtx<'c>) -> OpCtx<'c>
    where
        'a: 'c,
    {
        match self {
            Stop::Nothing => {}
            Stop::Signal(token) => cx.cancel = Some(token),
            Stop::Deadline(at) => cx.deadline = Some(at),
        }
        cx
    }
}

fn size(fs: &View, ino: Ino) -> u64 {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Getattr, &who);
    Blocking::run(|r| fs.getattr(&cx, ino, None, r))
        .unwrap()
        .size
}

fn close(fs: &View, ino: Ino) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Flush, &who);
    Blocking::run(|r| fs.flush(&cx, ino, Fh(0), LockOwner(0), r)).map_err(|e| e.code())
}

fn read(fs: &View, ino: Ino) -> Vec<u8> {
    let read = fs.do_read(ino, 0, 64 << 20).unwrap();
    read.contiguous().unwrap().to_vec()
}

/// `f` with [`content`], published (`synced`) or only written; a truncate to
/// `size` that `fails` at the sequencer, if it is asked; a close. What the
/// truncate answered, what `f` read then, and what is published in the end.
fn run(way: Way, size: u64, synced: bool, fails: Fails) -> (Result<(), Code>, Vec<u8>, Vec<u8>) {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_node_prefix(1).unwrap();
    let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
    let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    // (Open: it is closed at the end.)
    fs.opens.lock().unwrap().insert(ino, 1);
    fs.writers.lock().unwrap().insert(ino, 1);
    fs.do_write(ino, 0, &content()).unwrap();
    if synced {
        fs.flush_inode(ino, false).unwrap();
    }
    // (Another node is the sequencer from now on.)
    fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    let fs = &fs;
    std::thread::scope(|scope| {
        let mut core = Sequencer(&mut core);
        let program = scope.spawn(move || {
            let answer = truncate(fs, ino, size, way);
            let open = read(fs, ino);
            close(fs, ino).unwrap();
            assert!(!fs.writes.has_session(ino), "not published");
            (answer, open, read(fs, ino))
        });
        let mut refused = false;
        let started = std::time::Instant::now();
        while !program.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                    let execute = || match execute_mutate(&meta, &op, Some(rid)) {
                        Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                        Err(MetaError::Conflict) => MutateOutcome::Conflict { manifest: None },
                        Err(error) => panic!("{op:?}: {error}"),
                    };
                    let resizes = matches!(op, MutateOp::Setattr { size: Some(_), .. });
                    let answer = if !resizes {
                        ClientReply::Outcome(execute())
                    } else {
                        refused = true;
                        match fails {
                            Fails::With(code) => ClientReply::Outcome(MutateOutcome::Errno(code)),
                            Fails::LockLapsed => ClientReply::Outcome(MutateOutcome::LockLapsed),
                            Fails::Abandoned => ClientReply::Outcome(MutateOutcome::Abandoned),
                            Fails::InDoubt { ran } => {
                                if ran {
                                    execute();
                                }
                                ClientReply::InDoubt
                            }
                            Fails::NoAnswer => continue,
                        }
                    };
                    let _ = reply.send(answer);
                }
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    let _ = reply.send(Ok(()));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
            assert!(started.elapsed() < PATIENCE, "stuck");
        }
        assert!(refused || !synced, "setup: the sequencer was asked");
        program.join().unwrap()
    })
}

/// All cases of `fails`, and those that lost bytes.
fn lost(fails: Fails, code: Code) -> Vec<String> {
    let mut lost = Vec::new();
    for way in [Way::Ftruncate, Way::OpenTrunc] {
        for size in [0, CHUNK / 2, CHUNK * 9 / 4] {
            for synced in [true, false] {
                let (answer, open, published) = run(way, size, synced, fails);
                let mut left = content();
                match answer {
                    // Writes that are not published yet: cut here, and
                    // published so by the close.
                    Ok(()) if !synced => left.truncate(size as usize),
                    answer => assert_eq!(answer, Err(code), "{way:?} to {size}"),
                }
                if open != left || published != left {
                    lost.push(format!(
                        "{way:?} to {size}, synced: {synced}: {} bytes left, {} published of {}",
                        open.len(),
                        published.len(),
                        left.len()
                    ));
                }
            }
        }
    }
    lost
}

macro_rules! cuts_nothing {
    ($($name:ident: $fails:expr => $code:expr;)*) => {$(
        #[test]
        fn $name() {
            let lost = lost($fails, $code);
            assert!(lost.is_empty(), "LOST by a truncate that failed: {lost:#?}");
        }
    )*};
}

cuts_nothing! {
    a_truncate_refused_for_a_missing_file: Fails::With(Code::NotFound) => Code::NotFound;
    a_truncate_refused_read_only: Fails::With(Code::ReadOnly) => Code::ReadOnly;
    a_truncate_interrupted: Fails::With(Code::Intr) => Code::Intr;
    a_truncate_refused_with_an_io_error: Fails::With(Code::Io) => Code::Io;
    a_truncate_under_an_ended_lock: Fails::LockLapsed => Code::Io;
    a_truncate_refused_for_good: Fails::Abandoned => Code::Io;
    a_truncate_nobody_answers: Fails::NoAnswer => Code::Io;
    a_truncate_in_doubt_that_never_ran: Fails::InDoubt { ran: false } => Code::Io;
}

/// It ran, and the answer was lost: the old bytes do not come back over it.
#[test]
fn a_truncate_in_doubt_that_ran() {
    for way in [Way::Ftruncate, Way::OpenTrunc] {
        for size in [0, CHUNK / 2, CHUNK * 9 / 4] {
            for synced in [true, false] {
                let (answer, _, published) = run(way, size, synced, Fails::InDoubt { ran: true });
                let case = format!("{way:?} to {size}, synced: {synced}");
                assert!(answer == Err(Code::Io) || !synced, "{case}: {answer:?}");
                assert!(
                    published == content()[..size as usize],
                    "{case}: {} bytes",
                    published.len()
                );
            }
        }
    }
}

/// A file with [`content`], published, on a node that is not the sequencer:
/// what it asks comes out of the receiver.
fn on_a_peer() -> (View, tempfile::TempDir, Asked, Arc<Meta>, Ino) {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_node_prefix(1).unwrap();
    let (mut fs, dir, core) = holder_fs(meta.clone(), false);
    let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    // (Open: it is closed at the end.)
    fs.opens.lock().unwrap().insert(ino, 1);
    fs.writers.lock().unwrap().insert(ino, 1);
    fs.do_write(ino, 0, &content()).unwrap();
    fs.flush_inode(ino, false).unwrap();
    fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
    (fs, dir, core, meta, ino)
}

/// Has the sequencer do what it was asked for, and answers.
type Answer = Box<dyn FnOnce(&Meta) + Send>;
type Asked = tokio::sync::mpsc::UnboundedReceiver<SyncRequest>;

/// How long a test waits for something that is due at once.
const PATIENCE: Duration = Duration::from_secs(120);

/// The sequencer's side of a test. A test that fails while a program still
/// waits for an answer lets go of it, as an engine on its way out does: the
/// failure would otherwise wait for that program for ever.
struct Sequencer<'a>(&'a mut Asked);

impl Sequencer<'_> {
    fn try_recv(&mut self) -> Result<SyncRequest, tokio::sync::mpsc::error::TryRecvError> {
        self.0.try_recv()
    }
}

impl Drop for Sequencer<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.close();
            while self.0.try_recv().is_ok() {}
        }
    }
}

/// What `program` returns, which has nothing left to ask for.
fn finished<T>(program: std::thread::ScopedJoinHandle<'_, T>, core: &mut Asked) -> T {
    let mut core = Sequencer(core);
    let started = std::time::Instant::now();
    while !program.is_finished() {
        match core.try_recv() {
            Ok(SyncRequest::Submit { op, .. }) => panic!("one change too many: {op:?}"),
            Ok(SyncRequest::DrainInode { reply, .. }) => {
                let _ = reply.send(Ok(()));
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
        assert!(started.elapsed() < PATIENCE, "stuck");
    }
    program.join().unwrap()
}

/// The next change the node asks the sequencer for, and how to answer it.
fn next_change(core: &mut Asked) -> (MutateOp, Answer) {
    let mut core = Sequencer(core);
    let started = std::time::Instant::now();
    loop {
        match core.try_recv() {
            Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                let run = op.clone();
                let answer = move |meta: &Meta| {
                    let records = execute_mutate(meta, &run, Some(rid)).unwrap();
                    let done = MutateOutcome::Accepted { epoch: 1, records };
                    let _ = reply.send(ClientReply::Outcome(done));
                };
                return (op, Box::new(answer));
            }
            Ok(SyncRequest::DrainInode { reply, .. }) => {
                let _ = reply.send(Ok(()));
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
        assert!(started.elapsed() < PATIENCE, "nothing asked");
    }
}

/// While the sequencer has a truncate, nothing changes the file here, so that
/// a refusal leaves it as it was; everything that changes nothing goes on.
#[test]
fn a_truncate_at_the_sequencer_holds_back_changes_only() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    let fs = &fs;
    std::thread::scope(|scope| {
        let core = Sequencer(&mut core);
        let cut = scope.spawn(move || truncate(fs, ino, CHUNK, Way::Ftruncate));
        let (op, answer) = next_change(core.0);
        let cuts = matches!(op, MutateOp::Setattr { size: Some(size), .. } if size == CHUNK);
        assert!(cuts, "{op:?}");

        assert!(read(fs, ino) == content(), "a read");
        assert_eq!(size(fs, ino), content().len() as u64, "a stat");
        let asked = changes_of((fs, &mut *core.0, &meta, ino), |fs, ino| {
            close(fs, ino).unwrap();
            fs.flush_inode(ino, true).unwrap();
        });
        assert!(asked.is_empty(), "{asked:?}");

        let signal = CancelToken::new();
        signal.cancel();
        let killed = Stop::Signal(&signal);
        assert_eq!(write(fs, ino, 0, b"new", killed), Err(Code::Intr));
        let past = Stop::Deadline(std::time::Instant::now());
        assert_eq!(write(fs, ino, 0, b"new", past), Err(Code::Io));
        let who = Caller::root();
        let cx = killed.of(OpCtx::new(OpKind::Fallocate, &who));
        let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
        let punched = Blocking::run(|r| fs.fallocate(&cx, ino, Fh(0), 0, 9, punch, r));
        assert_eq!(punched.map_err(|e| e.code()), Err(Code::Intr));
        let mut stopped = super::lock_gate::Waiter::cancel(Some(&signal));
        assert_eq!(
            fs.setattr_size(FileRef::found(ino, Instant::now()), 0, &mut stopped),
            Err(Code::Intr)
        );
        assert!(!fs.writes.has_session(ino), "a change did not wait");

        let writer = scope.spawn(move || write(fs, ino, 3, b"new", Stop::Nothing));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!writer.is_finished(), "a write did not wait");
        answer(&meta);
        finished(cut, core.0).unwrap();
        finished(writer, core.0).unwrap();
    });
    let mut expected = content();
    expected.truncate(CHUNK as usize);
    expected[3..6].copy_from_slice(b"new");
    assert!(read(fs, ino) == expected);
}

/// Cut together with writes that are not published: at once for everybody on
/// this node, without a question to the sequencer.
#[test]
fn a_truncate_of_unpublished_writes_is_seen_here_at_once() {
    for way in [Way::Ftruncate, Way::OpenTrunc] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        write(&fs, ino, 0, b"new", Stop::Nothing).unwrap();
        let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
            truncate(fs, ino, CHUNK / 2, way).unwrap();
        });
        assert!(asked.is_empty(), "{way:?}: asked the sequencer: {asked:?}");
        assert_eq!(size(&fs, ino), CHUNK / 2, "{way:?}: stat");
        assert_eq!(read(&fs, ino).len() as u64, CHUNK / 2, "{way:?}: read");
        // An append of another handle goes where `stat` says the end is.
        let end = size(&fs, ino);
        write(&fs, ino, end, b"more", Stop::Nothing).unwrap();
        assert_eq!(&read(&fs, ino)[end as usize..], b"more", "{way:?}: append");
        // Longer again: zeros, not what was cut.
        let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
            truncate(fs, ino, CHUNK, way).unwrap();
        });
        assert!(asked.is_empty(), "{way:?}: asked the sequencer: {asked:?}");
        let tail = &read(&fs, ino)[end as usize + 4..];
        assert_eq!(tail.len() as u64, CHUNK - end - 4);
        assert!(tail.iter().all(|byte| *byte == 0), "{way:?}: the cut bytes");
    }
}

/// By its path, a file that no handle has open, or only one that cannot write:
/// no close publishes the cut, so it goes to the sequencer, and what a session
/// still holds goes first.
#[test]
fn a_truncate_that_no_close_publishes_is_published() {
    for read_only in [false, true] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        write(&fs, ino, 0, b"new", Stop::Nothing).unwrap();
        if !read_only {
            fs.opens.lock().unwrap().remove(&ino);
        }
        fs.writers.lock().unwrap().remove(&ino);
        let fs = &fs;
        std::thread::scope(|scope| {
            let core = Sequencer(&mut core);
            let cut = scope.spawn(move || truncate(fs, ino, CHUNK / 2, Way::Ftruncate));
            let (op, answer) = next_change(core.0);
            assert!(matches!(op, MutateOp::SetManifest { .. }), "{op:?}");
            answer(&meta);
            let (op, answer) = next_change(core.0);
            let cuts = matches!(op, MutateOp::Setattr { size: Some(_), .. });
            assert!(cuts, "{op:?}");
            answer(&meta);
            finished(cut, core.0).unwrap();
        });
        assert!(!fs.writes.has_session(ino), "left for a close");
        assert_eq!(size(fs, ino), CHUNK / 2);
    }
}

/// Runs `program` on a peer and answers what it asks: the changes, in order.
fn changes_of(
    (fs, core, meta, ino): (&View, &mut Asked, &Meta, Ino),
    program: impl FnOnce(&View, Ino) + Send,
) -> Vec<&'static str> {
    let mut changes = Vec::new();
    std::thread::scope(|scope| {
        let program = scope.spawn(move || program(fs, ino));
        let mut core = Sequencer(core);
        let started = std::time::Instant::now();
        while !program.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                    changes.push(match op {
                        MutateOp::Setattr { size: Some(_), .. } => "size",
                        MutateOp::SetManifest { .. } => "manifest",
                        _ => "other",
                    });
                    let records = execute_mutate(meta, &op, Some(rid)).unwrap();
                    let done = MutateOutcome::Accepted { epoch: 1, records };
                    let _ = reply.send(ClientReply::Outcome(done));
                }
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    let _ = reply.send(Ok(()));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
            assert!(started.elapsed() < PATIENCE, "stuck");
        }
        program.join().unwrap();
    });
    changes
}

/// `truncate(2)` twice, of a file nobody has open: no close comes, and both
/// are committed when they return.
#[test]
fn two_truncates_by_path_are_both_committed() {
    for sizes in [[CHUNK, CHUNK / 2], [CHUNK * 3, CHUNK]] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        fs.opens.lock().unwrap().remove(&ino);
        fs.writers.lock().unwrap().remove(&ino);
        for size in sizes {
            changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
                truncate(fs, ino, size, Way::Ftruncate).unwrap();
            });
            // (The row, not what a session here would show.)
            let committed = meta.getattr(ino).unwrap().unwrap().size;
            assert_eq!(committed, size, "{sizes:?}");
        }
    }
}

/// What a truncate of a file without unpublished writes asks the sequencer
/// for. A longer file gets its manifest with the close: only that shows
/// another node's close that the file is longer.
#[test]
fn what_a_truncate_of_an_idle_file_asks_for() {
    for (to, expected) in [
        (CHUNK, vec!["size"]),
        (0, vec!["size"]),
        (CHUNK * 3, vec!["size", "manifest"]),
    ] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
            truncate(fs, ino, to, Way::Ftruncate).unwrap();
            close(fs, ino).unwrap();
        });
        assert_eq!(asked, expected, "to {to}");
        assert_eq!(fs.load_manifest(ino).unwrap().file_len, to);
    }
}

/// A cut among unpublished writes is durable with the `fsync` after it, which
/// answers only once the sequencer has committed both.
#[test]
fn an_fsync_waits_for_the_cut_in_the_session() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    write(&fs, ino, 0, b"new", Stop::Nothing).unwrap();
    truncate(&fs, ino, CHUNK / 2, Way::Ftruncate).unwrap();
    let fs = &fs;
    std::thread::scope(|scope| {
        let core = Sequencer(&mut core);
        let fsync = scope.spawn(move || {
            let who = Caller::root();
            let cx = OpCtx::new(OpKind::Fsync, &who);
            Blocking::run(|r| fs.fsync(&cx, ino, Fh(0), Durability::Configured, r))
                .map_err(|e| e.code())
        });
        let (op, answer) = next_change(core.0);
        let cut = matches!(op, MutateOp::SetManifest { size, .. } if size == CHUNK / 2);
        assert!(cut, "{op:?}");
        std::thread::sleep(Duration::from_millis(100));
        assert!(!fsync.is_finished(), "answered before the commit");
        answer(&meta);
        finished(fsync, core.0).unwrap();
    });
    assert_eq!(meta.getattr(ino).unwrap().unwrap().size, CHUNK / 2);
}

/// The other attributes of the same call are refused: nothing is cut either.
#[test]
fn a_truncate_refused_for_its_other_attributes_cuts_nothing() {
    let (fs, _dir, mut core, _meta, ino) = on_a_peer();
    write(&fs, ino, 0, &content()[..3], Stop::Nothing).unwrap();
    let fs = &fs;
    std::thread::scope(|scope| {
        let mut core = Sequencer(&mut core);
        let set = scope.spawn(move || {
            let who = Caller::root();
            let cx = OpCtx::new(OpKind::Setattr, &who);
            let set = SetAttr {
                size: Some(0),
                mode: Some(0o600),
                ..SetAttr::default()
            };
            Blocking::run(|r| fs.setattr(&cx, ino, None, &set, r)).map_err(|e| e.code())
        });
        let started = std::time::Instant::now();
        while !set.is_finished() {
            if let Ok(SyncRequest::Submit { op, reply, .. }) = core.try_recv() {
                let sized = matches!(op, MutateOp::Setattr { size: Some(_), .. });
                assert!(!sized, "{op:?}");
                let refused = MutateOutcome::Errno(Code::Perm);
                let _ = reply.send(ClientReply::Outcome(refused));
            }
            std::thread::sleep(Duration::from_millis(1));
            assert!(started.elapsed() < PATIENCE, "stuck");
        }
        assert_eq!(set.join().unwrap().unwrap_err(), Code::Perm);
    });
    assert!(read(fs, ino) == content());
}

/// The next change the node asks for: `then` once it is done and before the
/// node hears so, as when another node's change follows at once.
fn done_and_then(core: &mut Asked, meta: &Meta, then: impl FnOnce(&Meta)) {
    let mut core = Sequencer(core);
    let started = std::time::Instant::now();
    loop {
        match core.try_recv() {
            Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                let records = execute_mutate(meta, &op, Some(rid)).unwrap();
                then(meta);
                let done = MutateOutcome::Accepted { epoch: 1, records };
                let _ = reply.send(ClientReply::Outcome(done));
                return;
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
        assert!(started.elapsed() < PATIENCE, "nothing asked");
    }
}

/// Another node's close: `len` bytes, all zeros, as the whole file.
fn elsewhere(meta: &Meta, ino: Ino, seq: u64, len: u64) {
    let current = meta.manifest(ino).unwrap();
    let mut new = Manifest::empty(CHUNK as u32);
    new.file_len = len;
    let op = MutateOp::SetManifest {
        ino,
        base_manifest: current,
        manifest: new.encode(),
        size: len,
        mtime_ns: None,
        ctime_ns: None,
    };
    execute_mutate(meta, &op, Some(rid_elsewhere(seq))).unwrap();
}

fn rid_elsewhere(seq: u64) -> constellation_meta::Rid {
    constellation_meta::Rid {
        node: 7,
        incarnation: 1,
        seq,
    }
}

fn committed(meta: &Meta, ino: Ino) -> u64 {
    meta.getattr(ino).unwrap().unwrap().size
}

/// What another node writes after the truncate, and is told is written,
/// before this node hears that its truncate is done, stays: here, and
/// when a later program here opens the file for writing and closes it.
#[test]
fn a_write_that_follows_a_truncate_elsewhere_is_not_cut() {
    let mut cut = Vec::new();
    for way in [Way::Ftruncate, Way::OpenTrunc] {
        for writer in [true, false] {
            for to in [0, CHUNK / 2, CHUNK * 3] {
                let (fs, _dir, mut core, meta, ino) = on_a_peer();
                if !writer {
                    fs.opens.lock().unwrap().remove(&ino);
                    fs.writers.lock().unwrap().remove(&ino);
                }
                let len = CHUNK + 600;
                std::thread::scope(|scope| {
                    let fs = &fs;
                    let program = scope.spawn(move || truncate(fs, ino, to, way));
                    done_and_then(&mut core, &meta, |meta| elsewhere(meta, ino, 1, len));
                    finished(program, &mut core).unwrap();
                });
                let seen = size(&fs, ino);
                let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
                    close(fs, ino).unwrap();
                });
                let left = committed(&meta, ino);
                if (seen, left) != (len, len) || !asked.is_empty() {
                    cut.push(format!(
                        "{way:?} to {to}, writer: {writer}: {seen} here, {left} of {len} left"
                    ));
                }
            }
        }
    }
    assert!(cut.is_empty(), "CUT a second time: {cut:#?}");
}

/// A truncate that made the file longer is done as well: a cut by another
/// node that follows it is not undone by the close here.
#[test]
fn a_cut_that_follows_an_extension_elsewhere_stays() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
        truncate(fs, ino, CHUNK * 3, Way::Ftruncate).unwrap();
    });
    assert_eq!(asked, ["size"]);
    let cut = cut_elsewhere(ino, CHUNK);
    execute_mutate(&meta, &cut, Some(rid_elsewhere(1))).unwrap();
    close_answered(&fs, &mut core, &meta, ino);
    assert_eq!(committed(&meta, ino), CHUNK);
}

/// Cut and written anew by another node, still longer than the file was
/// before: nothing of this node's is newer, so it stays that long.
#[test]
fn an_extension_gives_way_to_what_another_node_writes_after_it() {
    for writer in [true, false] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        if !writer {
            fs.writers.lock().unwrap().remove(&ino);
        }
        std::thread::scope(|scope| {
            let fs = &fs;
            let program = scope.spawn(move || truncate(fs, ino, CHUNK * 5, Way::Ftruncate));
            done_and_then(&mut core, &meta, |_| {});
            if writer {
                finished(program, &mut core).unwrap();
                elsewhere(&meta, ino, 1, CHUNK * 3);
                close_answered(fs, &mut core, &meta, ino);
            } else {
                overtaken(&mut core, &meta, |meta| elsewhere(meta, ino, 1, CHUNK * 3));
                finished(program, &mut core).unwrap();
            }
        });
        assert_eq!(committed(&meta, ino), CHUNK * 3, "writer: {writer}");
        assert_eq!(size(&fs, ino), CHUNK * 3, "writer: {writer}");
        assert!(!fs.writes.has_session(ino), "writer: {writer}");
    }
}

/// The next change the node asks for comes too late: `first` is done before it.
fn overtaken(core: &mut Asked, meta: &Meta, first: impl FnOnce(&Meta)) {
    let mut core = Sequencer(core);
    let started = std::time::Instant::now();
    loop {
        match core.try_recv() {
            Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                first(meta);
                let refused = execute_mutate(meta, &op, Some(rid)).unwrap_err();
                assert!(matches!(refused, MetaError::Conflict), "{op:?}: {refused}");
                let conflict = MutateOutcome::Conflict { manifest: None };
                let _ = reply.send(ClientReply::Outcome(conflict));
                return;
            }
            Ok(SyncRequest::DrainInode { reply, .. }) => {
                let _ = reply.send(Ok(()));
            }
            Ok(_) => {}
            Err(_) => std::thread::sleep(Duration::from_millis(1)),
        }
        assert!(started.elapsed() < PATIENCE, "nothing asked");
    }
}

/// A close whose commits may be refused for a base that is not current.
fn close_answered(fs: &View, core: &mut Asked, meta: &Meta, ino: Ino) {
    std::thread::scope(|scope| {
        let program = scope.spawn(move || close(fs, ino));
        let mut core = Sequencer(core);
        let started = std::time::Instant::now();
        while !program.is_finished() {
            match core.try_recv() {
                Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                    let outcome = match execute_mutate(meta, &op, Some(rid)) {
                        Ok(records) => MutateOutcome::Accepted { epoch: 1, records },
                        Err(MetaError::Conflict) => MutateOutcome::Conflict { manifest: None },
                        Err(error) => panic!("{op:?}: {error}"),
                    };
                    let _ = reply.send(ClientReply::Outcome(outcome));
                }
                Ok(SyncRequest::DrainInode { reply, .. }) => {
                    let _ = reply.send(Ok(()));
                }
                Ok(_) => {}
                Err(_) => std::thread::sleep(Duration::from_millis(1)),
            }
            assert!(started.elapsed() < PATIENCE, "stuck");
        }
        program.join().unwrap().unwrap();
    });
}

/// By its path, a file nobody has open for writing: the longer manifest is
/// published by the truncate itself, and nothing is left here that would
/// hide what other nodes do to the file.
#[test]
fn a_truncate_by_path_leaves_no_session() {
    for (to, expected) in [
        (CHUNK, vec!["size"]),
        (0, vec!["size"]),
        (CHUNK * 3, vec!["size", "manifest"]),
    ] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        fs.opens.lock().unwrap().remove(&ino);
        fs.writers.lock().unwrap().remove(&ino);
        let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
            truncate(fs, ino, to, Way::Ftruncate).unwrap();
        });
        assert_eq!(asked, expected, "to {to}");
        assert!(!fs.writes.has_session(ino), "to {to}: left for nobody");
        elsewhere(&meta, ino, 1, 600);
        assert_eq!(size(&fs, ino), 600, "to {to}");
    }
}

/// What `program` returns when every manifest it asks for fails.
fn manifests_fail<T>(program: std::thread::ScopedJoinHandle<'_, T>, core: &mut Asked) -> T {
    let mut core = Sequencer(core);
    let started = std::time::Instant::now();
    while !program.is_finished() {
        if let Ok(SyncRequest::Submit { op, reply, .. }) = core.try_recv() {
            assert!(matches!(op, MutateOp::SetManifest { .. }), "{op:?}");
            let _ = reply.send(ClientReply::Outcome(MutateOutcome::Errno(Code::Io)));
        }
        std::thread::sleep(Duration::from_millis(1));
        assert!(started.elapsed() < PATIENCE, "stuck");
    }
    program.join().unwrap()
}

/// The same, and the longer manifest cannot be published: the truncate says
/// that something failed, and still leaves nothing here.
#[test]
fn an_extension_by_path_whose_manifest_fails_leaves_no_session() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    fs.opens.lock().unwrap().remove(&ino);
    fs.writers.lock().unwrap().remove(&ino);
    std::thread::scope(|scope| {
        let fs = &fs;
        let program = scope.spawn(move || truncate(fs, ino, CHUNK * 3, Way::Ftruncate));
        done_and_then(&mut core, &meta, |_| {});
        assert_eq!(manifests_fail(program, &mut core), Err(Code::Io));
    });
    assert!(!fs.writes.has_session(ino));
    // The size is committed: zeros up to it, here as on every node.
    let mut longer = content();
    longer.resize(CHUNK as usize * 3, 0);
    assert_eq!(committed(&meta, ino), CHUNK * 3);
    assert!(read(&fs, ino) == longer, "not zeros");
    elsewhere(&meta, ino, 1, 600);
    assert_eq!(size(&fs, ino), 600);
}

/// Another node's cut arrives while the truncate makes the manifest longer:
/// the file stays as short as that node made it.
#[test]
fn a_cut_that_arrives_during_an_extension_stays() {
    for writer in [true, false] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        if !writer {
            fs.writers.lock().unwrap().remove(&ino);
        }
        let (here, arrives) = (meta.clone(), cut_elsewhere(ino, CHUNK));
        changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
            super::ops::BEFORE_LONGER.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    execute_mutate(&here, &arrives, Some(rid_elsewhere(1))).unwrap();
                }));
            });
            truncate(fs, ino, CHUNK * 3, Way::Ftruncate).unwrap();
        });
        close_answered(&fs, &mut core, &meta, ino);
        assert_eq!(committed(&meta, ino), CHUNK, "writer: {writer}");
        assert!(!fs.writes.has_session(ino), "writer: {writer}");
    }
}

fn cut_elsewhere(ino: Ino, to: u64) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(to),
        atime_ns: None,
        mtime_ns: None,
    }
}

/// A truncate by path while the last descriptor that can write is closed and
/// has published already: what it leaves to that close is published all the
/// same, a longer length and a cut among unpublished writes.
#[test]
fn what_a_truncate_leaves_to_a_close_that_has_published_is_published() {
    for (unpublished, to) in [(false, CHUNK * 3), (true, CHUNK / 2)] {
        let (fs, _dir, mut core, meta, ino) = on_a_peer();
        let fs = Arc::new(fs);
        let other = fs.clone();
        changes_of((&fs, &mut core, &meta, ino), move |fs, ino| {
            super::ops::BEFORE_WRITER_GONE.with(|hook| {
                *hook.borrow_mut() = Some(Box::new(move || {
                    if unpublished {
                        write(&other, ino, 0, b"new", Stop::Nothing).unwrap();
                    }
                    truncate(&other, ino, to, Way::Ftruncate).unwrap();
                }));
            });
            release(fs, ino).unwrap();
        });
        assert!(!fs.writes.has_session(ino), "to {to}: left for nobody");
        assert_eq!(committed(&meta, ino), to);
        assert_eq!(fs.load_manifest(ino).unwrap().file_len, to);
        elsewhere(&meta, ino, 1, 600);
        assert_eq!(size(&fs, ino), 600, "to {to}");
    }
}

/// The last descriptor goes.
fn release(fs: &View, ino: Ino) -> Result<(), Code> {
    let who = Caller::root();
    let cx = OpCtx::new(OpKind::Release, &who);
    let flags = OpenFlags::WRITE;
    Blocking::run(|r| fs.release(&cx, ino, Fh(0), flags, None, r)).map_err(|e| e.code())
}

/// The close that should publish the longer length cannot: the size is
/// committed all the same, and nothing stays that hides later changes.
#[test]
fn a_length_that_the_last_close_cannot_publish_leaves_no_session() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
        truncate(fs, ino, CHUNK * 3, Way::Ftruncate).unwrap();
    });
    std::thread::scope(|scope| {
        let fs = &fs;
        let program = scope.spawn(move || release(fs, ino));
        assert_eq!(manifests_fail(program, &mut core), Err(Code::Io));
    });
    assert!(!fs.writes.has_session(ino));
    elsewhere(&meta, ino, 1, 600);
    assert_eq!(size(&fs, ino), 600);
}

/// A rename out of a scratch directory is in doubt and runs, before the answer
/// or later. The published file and the private one are two files from then on:
/// what is written to one, also through a descriptor from before the rename, is
/// not taken for the other's. Fails before: both had one inode number, and
/// what was written to the published file went to the private one, with
/// success, until the next mount dropped it.
#[test]
fn a_scratch_file_whose_publish_is_in_doubt_is_another_file() {
    for ran_at_once in [true, false] {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        meta.set_node_prefix(1).unwrap();
        let (mut fs, _dir, mut core) = holder_fs(meta.clone(), false);
        let tmp = meta.mkdir(ROOT_INO, "tmp", 0o755, 0, 0).unwrap().ino;
        let mark = constellation_meta::SetXattrMode::Set;
        meta.set_xattr(tmp, constellation_meta::SCRATCH_XATTR, b"1", mark)
            .unwrap();
        let ino = meta.allocate_ino(tmp).unwrap();
        meta.scratch_create(tmp, "f", ino, 0o644, 0, 0).unwrap();
        fs.opens.lock().unwrap().insert(ino, 1);
        fs.writers.lock().unwrap().insert(ino, 1);
        write(&fs, ino, 0, b"first", Stop::Nothing).unwrap();
        fs.sync.as_mut().unwrap().lease = Arc::new(crate::lease::LeaseView::default());
        let fs = &fs;
        let publish = std::thread::scope(|scope| {
            let program = scope.spawn(move || {
                let who = Caller::root();
                let cx = OpCtx::new(OpKind::Rename, &who);
                let (from, to) = (Name::new("f"), Name::new("out"));
                let none = constellation_vfs::RenameFlags::empty();
                Blocking::run(|r| {
                    let r = constellation_vfs::Unit(r);
                    fs.rename(&cx, tmp, from, ROOT_INO, to, none, r)
                })
                .map_err(|e| e.code())
            });
            let mut core = Sequencer(&mut core);
            let started = std::time::Instant::now();
            let publish = loop {
                match core.try_recv() {
                    Ok(SyncRequest::Submit { op, rid, reply, .. }) => {
                        assert!(matches!(op, MutateOp::Publish { .. }), "{op:?}");
                        if ran_at_once {
                            execute_mutate(&meta, &op, Some(rid)).unwrap();
                        }
                        let _ = reply.send(ClientReply::InDoubt);
                        break (op, rid);
                    }
                    Ok(SyncRequest::DrainInode { reply, .. }) => {
                        let _ = reply.send(Ok(()));
                    }
                    Ok(_) => {}
                    Err(_) => std::thread::sleep(Duration::from_millis(1)),
                }
                assert!(started.elapsed() < PATIENCE, "nothing asked");
            };
            assert_eq!(finished(program, core.0), Err(Code::Io));
            publish
        });

        let private = meta.scratch_lookup(tmp, "f").unwrap().unwrap().ino;
        assert_ne!(private, ino, "one inode number for two files");
        assert_eq!(read(fs, private), b"first");
        write(fs, private, 0, b"mine!", Stop::Nothing).unwrap();
        fs.flush_inode(private, false).unwrap();
        // The old number keeps nothing: only what was just written is named.
        assert_eq!(fs.cache.named_chunks().len(), 1, "named for nobody");
        if !ran_at_once {
            let stale = fs.do_read(ino, 0, 9).map(|_| ());
            assert_eq!(stale, Err(Code::NotFound), "read of no file");
            execute_mutate(&meta, &publish.0, Some(publish.1)).unwrap();
        }
        assert_eq!(meta.lookup(ROOT_INO, "out").unwrap().unwrap().ino, ino);
        assert_eq!(read(fs, ino), b"first", "published");

        let asked = changes_of((fs, &mut core, &meta, ino), |fs, ino| {
            write(fs, ino, 0, b"later", Stop::Nothing).unwrap();
            close(fs, ino).unwrap();
        });
        assert_eq!(asked, ["manifest"], "published in the shared file");
        assert_eq!(read(fs, ino), b"later");
        assert_eq!(read(fs, private), b"mine!");
    }
}

/// While both areas have an inode, the shared one is the file.
#[test]
fn the_shared_record_decides_over_a_scratch_one() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    meta.scratch_create(7_000_000, "f", ino, 0o600, 0, 0)
        .unwrap();
    assert!(meta.scratch_getattr(ino).unwrap().is_none());
    assert!(meta.scratch_manifest(ino).unwrap().is_none());
    let asked = changes_of((&fs, &mut core, &meta, ino), |fs, ino| {
        write(fs, ino, 0, b"new", Stop::Nothing).unwrap();
        close(fs, ino).unwrap();
    });
    assert_eq!(asked, ["manifest"]);
}
