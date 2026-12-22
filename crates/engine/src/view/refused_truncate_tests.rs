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
    Blocking, Caller, CancelToken, Durability, FallocateMode, Fh, LockOwner, OpCtx, OpKind,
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
        Way::OpenTrunc => fs.setattr_size(ino, size, &mut super::lock_gate::Waiter::cancel(None)),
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
            assert!(started.elapsed() < Duration::from_secs(60), "stuck");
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

/// The next change the node asks the sequencer for, and how to answer it.
fn next_change(core: &mut Asked) -> (MutateOp, Answer) {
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
        assert!(started.elapsed() < Duration::from_secs(60), "nothing asked");
    }
}

/// While the sequencer has a truncate, nothing changes the file here, so that
/// a refusal leaves it as it was; everything that changes nothing goes on.
#[test]
fn a_truncate_at_the_sequencer_holds_back_changes_only() {
    let (fs, _dir, mut core, meta, ino) = on_a_peer();
    let fs = &fs;
    std::thread::scope(|scope| {
        let cut = scope.spawn(move || truncate(fs, ino, CHUNK, Way::Ftruncate));
        let (op, answer) = next_change(&mut core);
        let cuts = matches!(op, MutateOp::Setattr { size: Some(size), .. } if size == CHUNK);
        assert!(cuts, "{op:?}");

        assert!(read(fs, ino) == content(), "a read");
        assert_eq!(size(fs, ino), content().len() as u64, "a stat");
        close(fs, ino).unwrap();
        fs.flush_inode(ino, true).unwrap();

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
        assert_eq!(fs.setattr_size(ino, 0, &mut stopped), Err(Code::Intr));
        assert!(!fs.writes.has_session(ino), "a change did not wait");

        let writer = scope.spawn(move || write(fs, ino, 3, b"new", Stop::Nothing));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!writer.is_finished(), "a write did not wait");
        answer(&meta);
        cut.join().unwrap().unwrap();
        writer.join().unwrap().unwrap();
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
        let (fs, _dir, mut core, _meta, ino) = on_a_peer();
        write(&fs, ino, 0, b"new", Stop::Nothing).unwrap();
        truncate(&fs, ino, CHUNK / 2, way).unwrap();
        while let Ok(asked) = core.try_recv() {
            let change = matches!(asked, SyncRequest::Submit { .. });
            assert!(!change, "{way:?}: asked the sequencer");
        }
        assert_eq!(size(&fs, ino), CHUNK / 2, "{way:?}: stat");
        assert_eq!(read(&fs, ino).len() as u64, CHUNK / 2, "{way:?}: read");
        // An append of another handle goes where `stat` says the end is.
        let end = size(&fs, ino);
        write(&fs, ino, end, b"more", Stop::Nothing).unwrap();
        assert_eq!(&read(&fs, ino)[end as usize..], b"more", "{way:?}: append");
        // Longer again: zeros, not what was cut.
        truncate(&fs, ino, CHUNK, way).unwrap();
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
            let cut = scope.spawn(move || truncate(fs, ino, CHUNK / 2, Way::Ftruncate));
            let (op, answer) = next_change(&mut core);
            assert!(matches!(op, MutateOp::SetManifest { .. }), "{op:?}");
            answer(&meta);
            let (op, answer) = next_change(&mut core);
            let cuts = matches!(op, MutateOp::Setattr { size: Some(_), .. });
            assert!(cuts, "{op:?}");
            answer(&meta);
            cut.join().unwrap().unwrap();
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
            assert!(started.elapsed() < Duration::from_secs(60), "stuck");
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
        let fsync = scope.spawn(move || {
            let who = Caller::root();
            let cx = OpCtx::new(OpKind::Fsync, &who);
            Blocking::run(|r| fs.fsync(&cx, ino, Fh(0), Durability::Configured, r))
                .map_err(|e| e.code())
        });
        let (op, answer) = next_change(&mut core);
        let cut = matches!(op, MutateOp::SetManifest { size, .. } if size == CHUNK / 2);
        assert!(cut, "{op:?}");
        std::thread::sleep(Duration::from_millis(100));
        assert!(!fsync.is_finished(), "answered before the commit");
        answer(&meta);
        while !fsync.is_finished() {
            if let Ok(SyncRequest::DrainInode { reply, .. }) = core.try_recv() {
                let _ = reply.send(Ok(()));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        fsync.join().unwrap().unwrap();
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
            assert!(started.elapsed() < Duration::from_secs(60), "stuck");
        }
        assert_eq!(set.join().unwrap().unwrap_err(), Code::Perm);
    });
    assert!(read(fs, ino) == content());
}
