//! A save that failed stays on its node and is tried again later. Another node may
//! have saved a newer version by then, and was told so: that one stays as it is, and
//! what the failed save held is kept beside it.

use super::chunk_image_tests::{pattern, read_all, shared, view};
use super::commit_doubt_tests::{conflict_copy, old, sequencer, with, Nodes, CHUNK};
use super::flush::{CUT_UNCLEAR, GRANT_ENDED};
use super::staged_damage_tests::Files;
use super::*;
use crate::kernel_inval::KernelInvalidator;
use constellation_authority::ClientReply;
use constellation_meta::MutateOutcome;
use constellation_vfs::{
    Blocking, Caller, CancelToken, Durability, FallocateMode, Fh, LockOwner, OpCtx, OpKind, Vfs,
    WriteData,
};
use std::sync::atomic::{AtomicU32, Ordering};

/// Inside chunk 1: what it builds on is read when it is published.
const AT: usize = 18;
const FAILED: &[u8] = b"FAILED, kept";

/// The whole file saved again on node 2: another length, and other bytes wherever
/// the failed save has some.
fn newer() -> Vec<u8> {
    b"NEWER ".repeat(13)
}

fn save_there(nodes: &Nodes, content: &[u8]) {
    nodes.there.truncate(nodes.ino, 0).unwrap();
    nodes
        .there
        .do_write(nodes.ino, 0, content)
        .and_then(|_| nodes.there.flush_inode(nodes.ino, false))
        .unwrap();
}

/// How the writes came to node 1.
#[derive(Clone, Copy, Debug)]
enum Session {
    Write,
    /// The kernel writes a page of a mapping back.
    Mapping,
    /// Cut through the descriptor, then written.
    CutAndWrite,
}

impl Session {
    fn run(self, nodes: &Nodes, files: &Files, fh: Fh) {
        let ino = nodes.ino;
        match self {
            Session::Write => files.write(ino, fh, AT as u64, FAILED),
            Session::CutAndWrite => {
                nodes.here.truncate(ino, 40).unwrap();
                files.write(ino, fh, AT as u64, FAILED);
            }
            Session::Mapping => {
                let caller = Caller::new(0, 0, None);
                let cx = OpCtx::new(OpKind::Write, &caller).with_page_writeback(true);
                let data = WriteData::Borrowed(FAILED);
                Blocking::run(|r| {
                    (nodes.here).write(&cx, ino, Fh(4242), AT as u64, data, OpenFlags::WRITE, r)
                })
                .unwrap();
            }
        }
    }

    /// The file as the failed save wanted it.
    fn wanted(self) -> Vec<u8> {
        let mut file = with(old(), AT, FAILED);
        if let Session::CutAndWrite = self {
            file.truncate(40);
        }
        file
    }

    const ALL: [Session; 3] = [Session::Write, Session::Mapping, Session::CutAndWrite];
}

/// What tries it again on node 1.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Trigger {
    /// Opened for writing and closed, nothing written.
    Close,
    /// `sync FILE`.
    Fsync,
    /// The view's own sync, before the machine sleeps or the mount goes to another
    /// process. (No program reaches it: Linux keeps `syncfs` from a FUSE server.)
    SyncView,
    Append,
    TruncateByPath,
    /// An unmount, or `umount --check`.
    Unmount,
}

impl Trigger {
    fn run(self, nodes: &Nodes) -> bool {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        match self {
            Trigger::Close => files.close(ino, files.open(ino)).is_ok(),
            Trigger::Fsync => {
                let fh = files.open(ino);
                let synced = files.fsync(ino, fh);
                files.close(ino, fh).and(synced).is_ok()
            }
            Trigger::SyncView => files.sync_view().is_ok(),
            Trigger::Append => {
                let fh = files.open(ino);
                let end = read_all(&nodes.here, ino).len() as u64;
                files.write(ino, fh, end, b"one more");
                files.close(ino, fh).is_ok()
            }
            Trigger::TruncateByPath => files.truncate(ino, 40).is_ok(),
            Trigger::Unmount => (nodes.here)
                .publish_left(Duration::from_secs(60), true)
                .is_empty(),
        }
    }

    const ALL: [Trigger; 6] = [
        Trigger::Close,
        Trigger::Fsync,
        Trigger::SyncView,
        Trigger::Append,
        Trigger::TruncateByPath,
        Trigger::Unmount,
    ];
}

/// The chunk that the failed save is laid over.
fn built_on(nodes: &Nodes) -> (ChunkHash, Vec<u8>) {
    let manifest = nodes.here.load_manifest(nodes.ino).unwrap();
    let hash = nodes.here.chunk_list(&manifest).unwrap()[&1];
    (hash, nodes.s.cache.get(&hash).unwrap().expect("cached"))
}

/// Node 1's program saves the file, and its `fsync` and close fail: a chunk that the
/// save builds on cannot be read. S3 is there all the time. Then it can be read again.
fn failed_save(nodes: &mut Nodes, session: Session) {
    let (hash, bytes) = built_on(nodes);
    let before = nodes.s.meta.manifest(nodes.ino).unwrap();
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        session.run(nodes, &files, fh);
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(files.fsync(nodes.ino, fh), Err(Code::Io));
        assert_eq!(files.close(nodes.ino, fh), Err(Code::Io));
    });
    let cache = &nodes.s.cache;
    cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
    assert!(nodes.here.writes.has_session(nodes.ino), "setup: not kept");
    let now = nodes.s.meta.manifest(nodes.ino).unwrap();
    assert!(now == before, "setup: published");
    assert!(listed(nodes), "setup: not in the status");
}

/// `status` names the file among those that could not be published.
fn listed(nodes: &Nodes) -> bool {
    let files = nodes.here.failed_files(10);
    nodes.here.failed_count() == 1 && files.len() == 1 && files[0].path.ends_with('f')
}

/// The newer version stays byte for byte, whatever tries the failed save again.
#[test]
fn a_kept_save_leaves_a_newer_version_alone() {
    let mut wrong = Vec::new();
    for session in Session::ALL {
        for trigger in Trigger::ALL {
            let mut nodes = Nodes::new();
            failed_save(&mut nodes, session);
            save_there(&nodes, &newer());
            let ok = nodes.served(|nodes| trigger.run(nodes));
            let (file, newer) = (nodes.file(), newer());
            // (A program's own append or cut may follow the newer version.)
            let kept = match trigger {
                Trigger::Append => file.starts_with(&newer),
                Trigger::TruncateByPath => file == newer || file == newer[..40],
                _ => file == newer,
            };
            let copies = nodes.here.meta.pending_replays().unwrap().len();
            // (An unmount names what would be lost, and the copy is there.)
            let named = trigger == Trigger::Unmount && !ok;
            if !kept || copies != 1 || named {
                let file = String::from_utf8_lossy(&file).into_owned();
                wrong.push(format!(
                    "{session:?}, {trigger:?}: ok {ok}, {copies} copies, {file:?}"
                ));
                continue;
            }
            assert!(
                conflict_copy(&nodes.here).starts_with(&session.wanted()),
                "{session:?}, {trigger:?}: the copy has other bytes"
            );
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Nobody has changed the file: the next try publishes the save, and no copy is made.
#[test]
fn a_kept_save_of_an_unchanged_file_is_published() {
    for session in Session::ALL {
        for trigger in Trigger::ALL {
            let mut nodes = Nodes::new();
            failed_save(&mut nodes, session);
            assert!(nodes.served(|nodes| trigger.run(nodes)));
            let (file, mut wanted) = (nodes.file(), session.wanted());
            match trigger {
                Trigger::Append => wanted.extend(b"one more"),
                Trigger::TruncateByPath => wanted.resize(40, 0),
                _ => {}
            }
            assert!(file == wanted, "{session:?}, {trigger:?}");
            assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
        }
    }
}

/// The program still has the file open: it hears that its save is not in the file.
#[test]
fn the_program_whose_save_gave_way_gets_an_error() {
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    let again = nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        files.write(ino, fh, AT as u64, FAILED);
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        assert!(listed(nodes), "setup: not in the status");
        save_there(nodes, &newer());
        let again = files.fsync(ino, fh);
        let _ = files.close(ino, fh);
        again
    });
    assert_eq!(nodes.file(), newer());
    assert_eq!(again, Err(Code::Io));
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// The save was forwarded: the sequencer could not write it (its disk is full), or
/// it never ran.
#[test]
fn a_forwarded_save_that_failed_leaves_a_newer_version_alone() {
    let mut wrong = Vec::new();
    for in_doubt in [false, true] {
        let mut nodes = Nodes::new();
        let h = nodes.here.sync.as_mut().unwrap();
        h.lease = Arc::new(crate::lease::LeaseView::default());
        let (here, ino) = (&nodes.here, nodes.ino);
        here.do_write(ino, AT as u64, FAILED).unwrap();
        let first = Mutex::new(None);
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                *first.lock().unwrap() = Some(rid);
                match in_doubt {
                    true => ClientReply::InDoubt,
                    false => ClientReply::Outcome(MutateOutcome::Errno(Code::Io)),
                }
            },
        );
        assert_eq!(closed, Err(Code::Io));
        assert_eq!(nodes.file(), old(), "setup: published");
        assert!(listed(&nodes), "setup: not in the status");
        // (As every call does that answers the error.)
        nodes.here.note_left(ino, Code::Io);
        save_there(&nodes, &newer());
        let first = first.into_inner().unwrap();
        let closed = nodes.close(
            false,
            |_| {},
            |n, op, rid| match Some(rid) == first {
                true => ClientReply::Outcome(MutateOutcome::Abandoned),
                false => sequencer(&n.s, op, rid),
            },
        );
        let file = nodes.file();
        if file != newer() {
            let file = String::from_utf8_lossy(&file).into_owned();
            wrong.push(format!("in doubt: {in_doubt}, {closed:?}: {file:?}"));
            continue;
        }
        assert_eq!(closed, Err(Code::Io));
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The newer version has the bytes that the failed save was made on: saved all the
/// same, and after it. Its record has arrived here before the next try. This test does
/// not cover a try before that: the save is published over the newer version then
/// (ADR-173, limits).
#[test]
fn a_kept_save_leaves_the_old_content_saved_again_alone() {
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    save_there(&nodes, &old());
    arrives(&nodes, record_of(&nodes));
    nodes.served(|nodes| Trigger::Close.run(nodes));
    assert!(nodes.file() == old(), "the failed save replaced it");
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Another node deletes the file, or puts another one in its place, as an editor
/// does when it saves: the kept writes do not go without a trace.
#[test]
fn a_kept_save_of_a_file_replaced_elsewhere_is_kept_aside() {
    let mut wrong = Vec::new();
    use constellation_fs_core::types::ROOT_INO;
    for replaced in [false, true] {
        for trigger in [Trigger::SyncView, Trigger::Unmount] {
            let mut nodes = Nodes::new();
            failed_save(&mut nodes, Session::Write);
            let meta = &nodes.s.meta;
            if replaced {
                meta.create(ROOT_INO, "f.tmp", 0o644, 0, 0).unwrap();
                meta.rename(ROOT_INO, "f.tmp", ROOT_INO, "f").unwrap();
            } else {
                meta.unlink(ROOT_INO, "f").unwrap();
            }
            nodes.served(|nodes| trigger.run(nodes));
            let marked = nodes.here.writes.gave_way(nodes.ino);
            assert_eq!(marked, None, "no close is left to forget it");
            let copies = nodes.here.meta.pending_replays().unwrap().len();
            let left = nodes.here.writes.has_session(nodes.ino);
            if copies != 1 {
                wrong.push(format!(
                    "replaced: {replaced}, {trigger:?}: {copies} copies, session left: {left}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

fn s3_is_away() -> Result<(), crate::sync::SyncFailure> {
    Err(crate::sync::SyncFailure {
        class: crate::sync::ErrorClass::Transient,
        message: "S3 is away".into(),
    })
}

/// Node 1 is not the holder: its `fsync` uploads before it commits.
fn not_the_holder(nodes: &mut Nodes) {
    let h = nodes.here.sync.as_mut().unwrap();
    h.lease = Arc::new(crate::lease::LeaseView::default());
}

/// The same, and its `close` does too.
fn uploads_first(nodes: &mut Nodes) {
    not_the_holder(nodes);
    let mode = &nodes.here.sync.as_ref().unwrap().write_mode;
    mode.set(crate::writeback::WriteMode::Through);
}

fn fsync(nodes: &Nodes, fh: Fh, cancel: &CancelToken) -> Result<(), Code> {
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Fsync, &caller).with_cancel(cancel);
    Blocking::run(|r| (nodes.here).fsync(&cx, nodes.ino, fh, Durability::Local, r))
        .map_err(|e| e.code())
}

/// The program is killed while its `fsync` waits for S3, so it hears no answer. Its
/// save has failed all the same.
#[test]
fn a_save_whose_program_died_waiting_leaves_a_newer_version_alone() {
    let mut nodes = Nodes::new();
    not_the_holder(&mut nodes);
    let mode = &nodes.here.sync.as_ref().unwrap().write_mode;
    mode.set(crate::writeback::WriteMode::Through);
    let killed = CancelToken::new();
    nodes.served_with(
        |nodes| {
            let fh = Files::new(&nodes.here).open(nodes.ino);
            Session::Write.run(nodes, &Files::new(&nodes.here), fh);
            assert!(fsync(nodes, fh, &killed).is_err());
            let caller = Caller::new(0, 0, None);
            let cx = OpCtx::new(OpKind::Release, &caller).with_cancel(&killed);
            let flags = OpenFlags::WRITE | OpenFlags::READ;
            let _ = Blocking::run(|r| nodes.here.release(&cx, nodes.ino, fh, flags, None, r));
        },
        |_| {
            killed.cancel();
            s3_is_away()
        },
    );
    assert!(nodes.here.writes.has_session(nodes.ino), "setup: not kept");
    assert_eq!(nodes.file(), old(), "setup: published");
    assert!(listed(&nodes), "setup: not in the status");
    save_there(&nodes, &newer());
    nodes.served(|nodes| Trigger::Close.run(nodes));
    assert!(nodes.file() == newer(), "the failed save is over it");
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Node 1's `fsync` waits for S3 while `meanwhile` is done on node 2: what it answers,
/// and then what the close does. `fails`: its first try fails, and a later one does not.
fn waiting(
    nodes: &mut Nodes,
    fails: bool,
    write: impl FnOnce(&Nodes, &Files, Fh) + Send,
    meanwhile: impl FnOnce(&Nodes),
) -> [Result<(), Code>; 2] {
    not_the_holder(nodes);
    let mut meanwhile = Some(meanwhile);
    nodes.served_with(
        |nodes| {
            let files = Files::new(&nodes.here);
            let fh = files.open(nodes.ino);
            write(nodes, &files, fh);
            let synced = fsync(nodes, fh, &CancelToken::new());
            [synced, files.close(nodes.ino, fh)]
        },
        |nodes| match meanwhile.take() {
            Some(meanwhile) => {
                meanwhile(nodes);
                match fails {
                    true => s3_is_away(),
                    false => Ok(()),
                }
            }
            None => Ok(()),
        },
    )
}

/// Node 2 saves the whole file while the `fsync` waits, and no try of that has failed:
/// the two saves overlap, and the later one's bytes are laid over the other.
#[test]
fn a_save_that_still_waits_is_merged_with_one_made_meanwhile() {
    let mut nodes = Nodes::new();
    let write = |nodes: &Nodes, files: &Files, fh| Session::Write.run(nodes, files, fh);
    let synced = waiting(&mut nodes, false, write, |nodes| {
        save_there(nodes, &newer());
    });
    assert_eq!(synced, [Ok(()); 2]);
    assert_eq!(nodes.file(), with(newer(), AT, FAILED));
    assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
}

/// The same after a try that failed: what both wrote is the newer one's.
#[test]
fn a_waiting_save_that_failed_once_gives_way_where_both_wrote() {
    type Write = fn(&Nodes, &Files, Fh);
    type Meanwhile = fn(&Nodes);
    let write: Write = |nodes, files, fh| Session::Write.run(nodes, files, fh);
    let append: Write = |nodes, files, fh| {
        files.write(nodes.ino, fh, old().len() as u64, b"one more");
    };
    let punch: Write = |nodes, _, _| {
        let (chunk, mode) = (
            CHUNK as u64,
            FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE,
        );
        nodes
            .here
            .do_fallocate(nodes.ino, chunk, chunk, mode)
            .unwrap();
    };
    let cases: [(&str, Write, Meanwhile); 4] = [
        ("saved whole", write, |nodes| save_there(nodes, &newer())),
        ("both appended", append, |nodes| {
            nodes.write_there(old().len(), b"there");
        }),
        ("cut before the append", append, |nodes| {
            nodes.there.truncate(nodes.ino, 10).unwrap();
            nodes.there.flush_inode(nodes.ino, false).unwrap();
        }),
        ("written where it punched", punch, |nodes| {
            nodes.write_there(CHUNK + 2, b"there");
        }),
    ];
    for (what, write, meanwhile) in cases {
        let mut nodes = Nodes::new();
        let there = Mutex::new(Vec::new());
        let synced = waiting(&mut nodes, true, write, |nodes| {
            meanwhile(nodes);
            *there.lock().unwrap() = nodes.file();
        });
        assert_eq!(synced, [Err(Code::Io), Ok(())], "{what}");
        assert_eq!(nodes.file(), there.into_inner().unwrap(), "{what}");
        assert_eq!(
            nodes.here.meta.pending_replays().unwrap().len(),
            1,
            "{what}"
        );
    }
}

/// If the two can't be compared, the call fails after that one try, and its save is kept
/// and listed. From then on it gives way to any newer version: the close does that.
#[test]
fn a_waiting_save_that_cannot_be_compared_is_kept() {
    const WHOLE: &[u8] = b"all of a chunk!!";
    let mut nodes = Nodes::new();
    not_the_holder(&mut nodes);
    let tries = AtomicU32::new(0);
    nodes.served_with(
        |nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let fh = files.open(ino);
            // (Of a chunk written whole, nothing else has to be read.)
            files.write(ino, fh, CHUNK as u64, WHOLE);
            assert_eq!(fsync(nodes, fh, &CancelToken::new()), Err(Code::Io));
            assert_eq!(tries.load(Ordering::Relaxed), 2, "tried on");
            assert!(listed(nodes));
            assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
            assert_eq!(files.close(ino, fh), Err(Code::Io));
        },
        |nodes| {
            if tries.fetch_add(1, Ordering::Relaxed) > 0 {
                return Ok(());
            }
            let (hash, _) = built_on(nodes);
            nodes.write_there(CHUNK, b"!");
            nodes.s.cache.remove(&hash).unwrap();
            s3_is_away()
        },
    );
    assert_eq!(nodes.file(), with(old(), CHUNK, b"!"));
    assert_eq!(nodes.here.meta.pending_replays().unwrap().len(), 1);
}

/// A flush that no program waits for: as long as a chunk can't be read, each try fails,
/// and the save stays listed. The first one that can read it compares.
#[test]
fn a_flush_that_could_not_compare_does_it_at_the_next_try() {
    for (at, both_wrote) in [(AT, true), (AT + FAILED.len(), false)] {
        let mut nodes = Nodes::new();
        nodes.served(|nodes| {
            let (here, ino) = (&nodes.here, nodes.ino);
            here.do_write(ino, AT as u64, FAILED).unwrap();
            let fails = |tries| {
                let (hash, bytes) = built_on(nodes);
                nodes.s.cache.remove(&hash).unwrap();
                for _ in 0..tries {
                    assert_eq!(here.flush_inode(ino, false), Err(Code::Io));
                    assert!(listed(nodes));
                    assert!(here.meta.pending_replays().unwrap().is_empty());
                }
                let cache = &nodes.s.cache;
                cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            };
            fails(1);
            nodes.write_there(at, b"!");
            fails(3);
            let wanted = if both_wrote { Err(Code::Io) } else { Ok(()) };
            assert_eq!(here.flush_inode(ino, false), wanted);
            assert!(!here.writes.has_session(ino));
        });
        let there = with(old(), at, b"!");
        if both_wrote {
            assert_eq!(nodes.file(), there);
            assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
        } else {
            assert_eq!(nodes.file(), with(there, AT, FAILED));
            assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
        }
    }
}

/// `sealed_chunk_tests` has the same two closes with a newer version that leaves the
/// places alone where this node wrote, and there they are merged. Here it has other bytes
/// there: the second close gives way. The file is opened before or across a cut.
#[test]
fn a_close_after_a_failed_one_gives_way_where_both_wrote() {
    const OWN: &[u8] = b"written here";
    let own_at = 24;
    for (across_a_cut, chunks) in [(false, 4), (true, 5)] {
        let mut nodes = Nodes::new();
        let new = pattern(chunks * CHUNK, 77);
        nodes.served(|nodes| {
            let (here, ino, cache) = (&nodes.here, nodes.ino, &nodes.s.cache);
            if across_a_cut {
                let before = here.load_manifest(ino).unwrap();
                nodes.there.truncate(ino, 8).unwrap();
                nodes.there.flush_inode(ino, false).unwrap();
                here.write_state(&mut here.writes.lock(ino), ino, &before)
                    .unwrap();
            }
            here.do_write(ino, own_at as u64, OWN).unwrap();
            nodes.write_there(0, &new);
            let (hash, bytes) = built_on(nodes);
            cache.remove(&hash).unwrap();
            assert_eq!(here.flush_inode(ino, false), Err(Code::Io));
            assert!(here.writes.has_session(ino), "cut: {across_a_cut}");
            cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            assert_eq!(here.flush_inode(ino, false), Err(Code::Io));
            assert!(!here.writes.has_session(ino), "cut: {across_a_cut}");
        });
        assert_eq!(nodes.file(), new, "cut: {across_a_cut}");
        let opened = match across_a_cut {
            true => old()[..8].to_vec(),
            false => old(),
        };
        let copy = conflict_copy(&nodes.here);
        assert_eq!(copy, with(opened, own_at, OWN), "cut: {across_a_cut}");
    }
}

/// No conflict copy can be queued: the save stays here until there can be one.
#[test]
fn a_save_that_both_wrote_stays_while_it_cannot_be_kept_aside() {
    let mut nodes = Nodes::new();
    // (Without a core nothing can be queued.)
    let sync = nodes.here.sync.take();
    let (here, ino, cache) = (&nodes.here, nodes.ino, &nodes.s.cache);
    here.do_write(ino, AT as u64, FAILED).unwrap();
    let (hash, bytes) = built_on(&nodes);
    cache.remove(&hash).unwrap();
    assert_eq!(here.flush_inode(ino, false), Err(Code::Io));
    cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
    nodes.write_there(AT, b"!");
    assert_eq!(here.flush_inode(ino, false), Err(Code::Io));
    assert!(listed(&nodes), "given up without a copy");
    assert_eq!(nodes.file(), with(old(), AT, b"!"));
    nodes.here.sync = sync;
    let flushed = nodes.served(|nodes| nodes.here.flush_inode(ino, false));
    assert_eq!(flushed, Err(Code::Io));
    assert_eq!(nodes.file(), with(old(), AT, b"!"));
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// A file that was cut can keep its last chunk as it was. What that has behind the
/// file's end is not content: node 2, which only makes the file longer, changes nothing.
#[test]
fn what_a_chunk_has_behind_the_end_of_the_file_is_not_compared() {
    let mut nodes = Nodes::new();
    nodes.served(|nodes| cut(nodes, None, 40)).unwrap();
    let manifest = nodes.there.load_manifest(nodes.ino).unwrap();
    let last = nodes.there.chunk_list(&manifest).unwrap()[&2];
    let stored = nodes.s.cache.get(&last).unwrap().expect("cached");
    assert_eq!(stored.len(), CHUNK, "setup: the chunk was cut");
    let append = |nodes: &Nodes, files: &Files, fh| files.write(nodes.ino, fh, 40, b"one more");
    let synced = waiting(&mut nodes, true, append, |nodes| {
        nodes.there.truncate(nodes.ino, 48).unwrap();
        nodes.there.flush_inode(nodes.ino, false).unwrap();
    });
    assert_eq!(synced, [Ok(()); 2]);
    assert_eq!(nodes.file(), with(old()[..40].to_vec(), 40, b"one more"));
}

/// And what only one of them wrote is merged, also in one chunk.
#[test]
fn a_waiting_save_that_failed_once_is_merged_with_other_parts() {
    let mut nodes = Nodes::new();
    let write = |nodes: &Nodes, files: &Files, fh| Session::Write.run(nodes, files, fh);
    let at = AT + FAILED.len();
    let synced = waiting(&mut nodes, true, write, |nodes| {
        nodes.write_there(at, b"!");
        nodes.write_there(40, b"there");
    });
    assert_eq!(synced, [Ok(()); 2]);
    let there = with(with(old(), at, b"!"), 40, b"there");
    assert_eq!(nodes.file(), with(there, AT, FAILED));
    assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
}

/// A page written back with no descriptor left: no call waits for its publication.
#[test]
fn a_page_that_no_call_waits_for_leaves_a_newer_version_alone() {
    let mut wrong = Vec::new();
    for trigger in [Trigger::Close, Trigger::SyncView, Trigger::Unmount] {
        let mut nodes = Nodes::new();
        nodes.served(|nodes| Session::Mapping.run(nodes, &Files::new(&nodes.here), Fh(0)));
        assert!(nodes.here.writes.has_session(nodes.ino), "setup: not kept");
        assert_eq!(nodes.file(), old(), "setup: published");
        save_there(&nodes, &newer());
        nodes.served(|nodes| trigger.run(nodes));
        if nodes.file() != newer() {
            wrong.push(trigger);
            continue;
        }
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
    }
    assert!(wrong.is_empty(), "the page is over it: {wrong:?}");
}

/// Two programs on two nodes have the file open and write different parts of it: both
/// are in the file, whoever closes last.
#[test]
fn writes_to_different_parts_of_an_open_file_are_merged() {
    let mut nodes = Nodes::new();
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        Session::Write.run(nodes, &files, fh);
        nodes.write_there(40, b"there");
        assert_eq!(files.close(nodes.ino, fh), Ok(()));
    });
    assert_eq!(nodes.file(), with(with(old(), 40, b"there"), AT, FAILED));
    assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
}

/// A try to publish on node 1, and whether it did.
type Try = fn(&Nodes, Fh) -> bool;

/// Everything that publishes an open file's writes, besides its program's `fsync` and
/// close.
const TRIES: [(&str, Try); 4] = [
    ("a suspend", |nodes, _| Trigger::SyncView.run(nodes)),
    ("an unmount check", |nodes, _| Trigger::Unmount.run(nodes)),
    ("a lock's release", |nodes, _| {
        use crate::locks::LockFlush;
        let grant = constellation_meta::locks::GrantId { node: 2, seq: 1 };
        nodes.here.flush_for_lock(nodes.ino, grant).ok
    }),
    ("an O_SYNC write", |nodes, fh| {
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Write, &caller);
        let (flags, at) = (OpenFlags::WRITE | OpenFlags::SYNC, AT as u64);
        let data = WriteData::Borrowed(FAILED);
        Blocking::run(|r| nodes.here.write(&cx, nodes.ino, fh, at, data, flags, r)).is_ok()
    }),
];

/// The file is still open, and it was not its program's `fsync` or close that failed.
#[test]
fn a_save_that_failed_in_the_background_leaves_a_newer_version_alone() {
    let mut wrong = Vec::new();
    for (what, publish) in TRIES {
        let mut nodes = Nodes::new();
        let (hash, bytes) = built_on(&nodes);
        let closed = nodes.served(|nodes| {
            let files = Files::new(&nodes.here);
            let fh = files.open(nodes.ino);
            Session::Write.run(nodes, &files, fh);
            nodes.s.cache.remove(&hash).unwrap();
            assert!(!publish(nodes, fh), "setup: {what} published");
            let cache = &nodes.s.cache;
            cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            assert!(listed(nodes), "setup: {what}: not in the status");
            save_there(nodes, &newer());
            files.close(nodes.ino, fh)
        });
        if nodes.file() != newer() {
            wrong.push(format!("{what}: {closed:?}"));
            continue;
        }
        assert_eq!(closed, Err(Code::Io), "{what}");
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
    }
    assert!(wrong.is_empty(), "the save is over it: {wrong:?}");
}

/// The last change of the file's content, as its record arrives on node 1.
fn record_of(nodes: &Nodes) -> constellation_meta::LogRecord {
    let attr = nodes.s.meta.getattr(nodes.ino).unwrap().unwrap();
    constellation_meta::LogRecord::WriteManifest {
        ino: nodes.ino,
        base_manifest: None,
        manifest: nodes.s.meta.manifest(nodes.ino).unwrap().unwrap(),
        size: attr.size,
        time_ns: attr.ctime_ns,
        mtime_ns: attr.mtime_ns,
    }
}

fn arrives(nodes: &Nodes, record: constellation_meta::LogRecord) {
    if let Some(changes) = nodes.here.changes_to_kept(&[record]) {
        nodes.here.give_way(&changes);
    }
}

/// The newer version arrives on node 1, and nothing tries the failed save again: reads
/// there see the newer one all the same. Also one with the bytes that the failed save
/// was made on.
#[test]
fn a_kept_save_gives_way_when_a_newer_version_arrives() {
    for content in [newer(), old()] {
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        save_there(&nodes, &content);
        assert!(read_all(&nodes.here, nodes.ino) != content, "setup");
        arrives(&nodes, record_of(&nodes));
        assert!(read_all(&nodes.here, nodes.ino) == content);
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
        assert!(!listed(&nodes), "still in the status");
    }
}

/// The record of the version that the failed save was made on arrives late: nothing
/// is newer, and the save is published by the next try.
#[test]
fn a_kept_save_does_not_give_way_to_what_it_was_made_on() {
    let mut nodes = Nodes::new();
    let record = record_of(&nodes);
    failed_save(&mut nodes, Session::Write);
    arrives(&nodes, record);
    assert!(listed(&nodes));
    assert!(nodes.served(|nodes| Trigger::Close.run(nodes)));
    assert_eq!(nodes.file(), with(old(), AT, FAILED));
    assert!(nodes.here.meta.pending_replays().unwrap().is_empty());
}

/// Writes that no call has failed for do not give way to a newer version that arrives:
/// their close merges them with it.
#[test]
fn writes_of_an_open_file_do_not_give_way_when_a_newer_version_arrives() {
    let mut nodes = Nodes::new();
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        Session::Write.run(nodes, &files, fh);
        nodes.write_there(40, b"there");
        arrives(nodes, record_of(nodes));
        assert_eq!(files.close(nodes.ino, fh), Ok(()));
    });
    assert_eq!(nodes.file(), with(with(old(), 40, b"there"), AT, FAILED));
}

/// The name of the copy that node 1 has queued, and whose it will be.
fn copy_of(nodes: &Nodes) -> Vec<(String, u32)> {
    let queued = nodes.here.meta.pending_replays().unwrap();
    let copies = queued.into_iter().map(|copy| match copy.op {
        constellation_meta::MutateOp::Publish { name, uid, .. } => (name, uid),
        op => panic!("{op:?}"),
    });
    copies.collect()
}

/// The file is deleted elsewhere, and its deletion arrives: the copy has the file's
/// name and owner. Deleted on the node that has the kept writes, where they could be
/// read, they go with it.
#[test]
fn a_kept_save_is_kept_aside_only_if_another_node_deleted_the_file() {
    use constellation_fs_core::types::ROOT_INO;
    use constellation_vfs::Name;
    let mut nodes = Nodes::new();
    let owner = constellation_vfs::SetAttr {
        uid: Some(7),
        ..Default::default()
    };
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Setattr, &caller);
    Blocking::run(|r| nodes.there.setattr(&cx, nodes.ino, None, &owner, r)).unwrap();
    failed_save(&mut nodes, Session::Write);
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    let _ = nodes.s.meta.reap_orphan(nodes.ino);
    arrives(
        &nodes,
        constellation_meta::LogRecord::Unlink {
            parent: ROOT_INO,
            name: "f".into(),
            time_ns: 0,
        },
    );
    assert_eq!(copy_of(&nodes), [("f".to_string(), 7)]);
    assert!(!nodes.here.writes.has_session(nodes.ino));

    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        let cx = OpCtx::new(OpKind::Unlink, &caller);
        Blocking::run(|r| nodes.here.unlink(&cx, ROOT_INO, Name::new("f"), r)).unwrap();
        let _ = files.close(nodes.ino, fh);
    });
    assert_eq!(copy_of(&nodes), []);
    assert!(!nodes.here.writes.has_session(nodes.ino));
}

/// No copy can be queued: the writes stay, and the call says that it failed.
#[test]
fn a_kept_save_stays_while_it_cannot_be_kept_aside() {
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    // (Without a core nothing can be queued.)
    let sync = nodes.here.sync.take();
    assert!(!Trigger::Close.run(&nodes));
    assert!(listed(&nodes), "given up without a copy");
    assert_eq!(nodes.file(), newer());
    nodes.here.sync = sync;
    assert!(!nodes.served(|nodes| Trigger::Close.run(nodes)));
    assert_eq!(nodes.file(), newer());
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// The log says which file, and why there is a copy.
#[test]
fn the_log_names_a_kept_save_that_gave_way() {
    use tracing_subscriber::layer::SubscriberExt;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    let log = crate::log_buffer::LogBuffer::default();
    let lines = tracing_subscriber::fmt::layer().with_writer(log.clone());
    let lines = tracing_subscriber::registry().with(lines.with_ansi(false));
    nodes.served(|nodes| tracing::subscriber::with_default(lines, || Trigger::SyncView.run(nodes)));
    let log = log.tail(100);
    let line = log.iter().find(|line| line.contains("conflict copy"));
    let line = line.unwrap_or_else(|| panic!("{log:#?}"));
    assert!(
        line.contains("path=\"/f\"") && line.contains(super::give_way::NEWER_VERSION),
        "{line}"
    );
}

/// The newer version is an empty file (`: > file` on node 2), which comes as a cut.
#[test]
fn a_kept_save_gives_way_to_a_cut() {
    for arrives_first in [false, true] {
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        nodes
            .s
            .meta
            .setattr(nodes.ino, None, None, None, Some(0), None, None)
            .unwrap();
        if arrives_first {
            let record = constellation_meta::LogRecord::Setattr {
                ino: nodes.ino,
                mode: None,
                uid: None,
                gid: None,
                size: Some(0),
                atime_ns: None,
                mtime_ns: None,
                time_ns: constellation_meta::hlc::now_ns(),
            };
            arrives(&nodes, record);
            assert!(!listed(&nodes), "nothing has given way");
        }
        nodes.served(|nodes| Trigger::Close.run(nodes));
        assert_eq!(nodes.file(), b"", "arrives first: {arrives_first}");
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
    }
}

/// Node 1's close ends in doubt, and its commit landed. What is written there
/// afterwards gives way to a newer version only if a call failed since.
#[test]
fn what_was_written_since_a_landed_save_gives_way_if_a_call_failed_since() {
    for failed_since in [false, true] {
        let mut nodes = Nodes::new();
        let ino = nodes.ino;
        nodes.here.do_write(ino, AT as u64, FAILED).unwrap();
        let closed = nodes.close(
            true,
            |_| {},
            |n, op, rid| {
                sequencer(&n.s, op, rid);
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        nodes.here.note_left(ino, Code::Io);
        let landed = with(old(), AT, FAILED);
        assert_eq!(nodes.file(), landed, "setup: it landed");
        // (Its own commit arrives: nobody here knows yet that it is that one.)
        arrives(&nodes, record_of(&nodes));
        assert!(nodes.here.writes.has_session(ino), "not asked for first");

        nodes.here.do_write(ino, 40, b"since").unwrap();
        if failed_since {
            nodes.here.note_left(ino, Code::Io);
        }
        nodes.write_there(0, b"there");
        let newer = with(landed.clone(), 0, b"there");
        let closed = nodes.close_until_known();
        if failed_since {
            assert_eq!((closed, nodes.file()), (Err(Code::Io), newer));
            assert_eq!(conflict_copy(&nodes.here), with(landed, 40, b"since"));
        } else {
            let merged = with(newer, 40, b"since");
            assert_eq!((closed, nodes.file()), (Ok(()), merged));
        }
    }
}

/// A commit of the kept writes themselves runs late, and its record arrives after that:
/// it is no newer version, and the rest is published by the next close. So it is if the
/// commit has a later time than what was written since: node 2 changed the mode before.
#[test]
fn a_kept_save_does_not_give_way_to_its_own_commit() {
    for mode_changed in [false, true] {
        let mut nodes = Nodes::new();
        let ino = nodes.ino;
        not_the_holder(&mut nodes);
        nodes.here.do_write(ino, AT as u64, FAILED).unwrap();
        let first = Mutex::new(None);
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                *first.lock().unwrap() = Some(rid);
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        nodes.here.do_write(ino, 40, b"since").unwrap();
        if mode_changed {
            let meta = &nodes.s.meta;
            meta.setattr(ino, Some(0o600), None, None, None, None, None)
                .unwrap();
        }
        let first = first.into_inner().unwrap();
        let closed = nodes.close(
            false,
            |_| {},
            |n, op, rid| match Some(rid) == first {
                true => sequencer(&n.s, op, rid),
                false => ClientReply::Outcome(MutateOutcome::Errno(Code::Io)),
            },
        );
        assert_eq!(closed, Err(Code::Io));
        nodes.here.note_left(ino, Code::Io);
        let landed = with(old(), AT, FAILED);
        assert_eq!(nodes.file(), landed, "setup: it landed");
        arrives(&nodes, record_of(&nodes));
        assert!(
            listed(&nodes),
            "gave way to itself, mode changed: {mode_changed}"
        );
        assert_eq!(nodes.close_until_known(), Ok(()));
        assert_eq!(nodes.file(), with(landed, 40, b"since"));
    }
}

/// The kept writes went into a conflict copy while a program had the file open: its
/// next call says so, whichever it is.
#[test]
fn a_program_hears_of_a_save_that_gave_way_in_the_background() {
    for call in ["fsync", "close", "an O_SYNC write"] {
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        let answer = nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let fh = files.open(ino);
            save_there(nodes, &newer());
            arrives(nodes, record_of(nodes));
            let answer = match call {
                "fsync" => files.fsync(ino, fh),
                "close" => return files.close(ino, fh),
                _ => match TRIES[3].1(nodes, fh) {
                    true => Ok(()),
                    false => Err(Code::Io),
                },
            };
            assert_eq!(files.close(ino, fh), Ok(()), "{call}: said twice");
            answer
        });
        assert_eq!(answer, Err(Code::Io), "{call}");
    }
}

/// A page of a mapping is written back while a program has the file open for writing:
/// its close publishes the page, merged with what node 2 wrote meanwhile.
#[test]
fn a_page_of_an_open_file_is_merged() {
    let mut nodes = Nodes::new();
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        Session::Mapping.run(nodes, &files, fh);
        nodes.write_there(40, b"there");
        assert_eq!(files.close(nodes.ino, fh), Ok(()));
    });
    assert_eq!(nodes.file(), with(with(old(), 40, b"there"), AT, FAILED));
}

/// A descriptor's release, which no program waits for.
fn release(nodes: &Nodes, fh: Fh) {
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Release, &caller);
    let flags = OpenFlags::WRITE | OpenFlags::READ;
    let _ = Blocking::run(|r| nodes.here.release(&cx, nodes.ino, fh, flags, None, r));
}

/// The kernel writes a page back while the last descriptor's release is at work, and
/// node 2 saves the file: no program waits for the page, so it is not laid over that.
#[test]
fn a_page_that_comes_during_a_release_leaves_a_newer_version_alone() {
    const LIMIT: Duration = Duration::from_secs(60);
    let mut nodes = Nodes::new();
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        let (published, has_published) = std::sync::mpsc::channel();
        let (go_on, may_go_on) = std::sync::mpsc::channel();
        std::thread::scope(|threads| {
            threads.spawn(move || {
                super::ops::BEFORE_WRITER_GONE.with(|hook| {
                    *hook.borrow_mut() = Some(Box::new(move || {
                        published.send(()).unwrap();
                        may_go_on.recv_timeout(LIMIT).unwrap();
                    }));
                });
                release(nodes, fh);
            });
            has_published.recv_timeout(LIMIT).unwrap();
            Session::Mapping.run(nodes, &files, fh);
            save_there(nodes, &newer());
            go_on.send(()).unwrap();
        });
    });
    assert_eq!(nodes.file(), newer());
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Node 1 is cut off, and its program is killed: while its `fsync` waits, or so that
/// no call of it comes here at all. The descriptor's release waits for S3 then. Node 2
/// saves the file, node 1 is connected again, and nothing touches the file there.
#[test]
fn a_dead_programs_save_leaves_a_newer_version_alone_without_a_trigger() {
    let mut wrong = Vec::new();
    for waited in [true, false] {
        let mut nodes = Nodes::new();
        not_the_holder(&mut nodes);
        // (The release waits for its upload.)
        let mode = &nodes.here.sync.as_ref().unwrap().write_mode;
        mode.set(crate::writeback::WriteMode::Through);
        let killed = CancelToken::new();
        let mut released = !waited;
        let mut saved_there = false;
        nodes.served_with(
            |nodes| {
                let files = Files::new(&nodes.here);
                let fh = files.open(nodes.ino);
                Session::Write.run(nodes, &files, fh);
                if waited {
                    assert!(fsync(nodes, fh, &killed).is_err());
                }
                release(nodes, fh);
            },
            |nodes| {
                if !std::mem::replace(&mut released, true) {
                    killed.cancel();
                    return s3_is_away();
                }
                if !std::mem::replace(&mut saved_there, true) {
                    assert_eq!(nodes.file(), old(), "setup: published");
                    save_there(nodes, &newer());
                }
                Ok(())
            },
        );
        assert!(saved_there, "setup: the release did not wait");
        if nodes.file() != newer() {
            let file = String::from_utf8_lossy(&nodes.file()).into_owned();
            wrong.push(format!("waited: {waited}: {file:?}"));
            continue;
        }
        assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
        assert!(!nodes.here.writes.has_session(nodes.ino));
    }
    assert!(wrong.is_empty(), "the save is over it: {wrong:?}");
}

/// The release can't publish the save, and another program has the file open for writing.
/// Nobody hears of that failure; the save counts as failed all the same, and the other
/// program's close does not lay it over the newer version.
#[test]
fn a_save_whose_release_failed_leaves_a_newer_version_alone() {
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    let closed = nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let (fh, other) = (files.open(ino), files.open(ino));
        files.write(ino, fh, AT as u64, FAILED);
        nodes.s.cache.remove(&hash).unwrap();
        release(nodes, fh);
        assert!(nodes.here.writes.has_session(ino), "setup: not kept");
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        save_there(nodes, &newer());
        files.close(ino, other)
    });
    assert_eq!(nodes.file(), newer());
    assert_eq!(closed, Err(Code::Io));
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Node 1's cache disk is full of chunks still to be uploaded, and S3 and the other
/// node are there all the time. Then there is room again.
#[test]
fn a_save_that_met_a_full_disk_leaves_a_newer_version_alone() {
    const ROOM: usize = 4096;
    let mut wrong = Vec::new();
    for trigger in [
        Trigger::Close,
        Trigger::Fsync,
        Trigger::Append,
        Trigger::Unmount,
    ] {
        let mut s = shared();
        s.cache = Arc::new(DiskCache::open(s.dir.path().join("small"), ROOM as u64).unwrap());
        let mut nodes = Nodes::on(s);
        let others = vec![9; ROOM - old().len()];
        let hash = nodes.s.store.hash(&others);
        nodes.served(|nodes| {
            let files = Files::new(&nodes.here);
            let fh = files.open(nodes.ino);
            Session::Write.run(nodes, &files, fh);
            let cache = &nodes.s.cache;
            cache.insert(&hash, &others, ChunkState::Dirty).unwrap();
            assert_eq!(files.fsync(nodes.ino, fh), Err(Code::NoSpace));
            assert_eq!(files.close(nodes.ino, fh), Err(Code::NoSpace));
        });
        nodes.s.cache.remove(&hash).unwrap();
        assert!(listed(&nodes), "setup: not in the status");
        save_there(&nodes, &newer());
        nodes.served(|nodes| trigger.run(nodes));
        let file = nodes.file();
        if !file.starts_with(&newer()) || (trigger != Trigger::Append && file != newer()) {
            wrong.push(trigger);
            continue;
        }
        assert!(conflict_copy(&nodes.here).starts_with(&with(old(), AT, FAILED)));
    }
    assert!(wrong.is_empty(), "the save is over it: {wrong:?}");
}

fn deletion() -> constellation_meta::LogRecord {
    constellation_meta::LogRecord::Unlink {
        parent: constellation_fs_core::types::ROOT_INO,
        name: "f".into(),
        time_ns: 0,
    }
}

/// How node 1's program removes the file's name.
#[derive(Clone, Copy, Debug)]
enum Removal {
    Unlink,
    /// Another file is renamed over it, as an editor saves.
    RenameOver,
}

impl Removal {
    fn run(self, nodes: &Nodes) -> Result<(), Code> {
        use constellation_fs_core::types::ROOT_INO;
        use constellation_vfs::{Name, RenameFlags, Unit};
        let caller = Caller::new(0, 0, None);
        let (f, other) = (Name::new("f"), Name::new("other"));
        let answer = match self {
            Removal::Unlink => {
                let cx = OpCtx::new(OpKind::Unlink, &caller);
                Blocking::run(|r| nodes.here.unlink(&cx, ROOT_INO, f, r))
            }
            Removal::RenameOver => {
                let cx = OpCtx::new(OpKind::Rename, &caller);
                let flags = RenameFlags::empty();
                Blocking::run(|r| {
                    (nodes.here).rename(&cx, ROOT_INO, other, ROOT_INO, f, flags, Unit(r))
                })
            }
        };
        answer.map_err(|e| e.code())
    }
}

/// The log's record of a removal made here arrives before the answer: it is this
/// node's own all the same, and the kept writes go with the file.
#[test]
fn a_removal_made_here_is_known_before_its_answer() {
    use constellation_fs_core::types::ROOT_INO;
    for removal in [Removal::Unlink, Removal::RenameOver] {
        let mut nodes = Nodes::new();
        nodes.s.meta.create(ROOT_INO, "other", 0o644, 0, 0).unwrap();
        failed_save(&mut nodes, Session::Write);
        let (removed, is_removed) = std::sync::mpsc::channel();
        let (go_on, goes_on) = std::sync::mpsc::channel();
        nodes.served(|nodes| {
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    is_removed.recv().unwrap();
                    assert!(nodes.here.unlinked(nodes.ino), "setup");
                    arrives(nodes, deletion());
                    go_on.send(()).unwrap();
                });
                constellation_meta::set_after_write_hook_for_tests(Some(Box::new(move || {
                    removed.send(()).unwrap();
                    goes_on.recv().unwrap();
                })));
                let answer = removal.run(nodes);
                constellation_meta::set_after_write_hook_for_tests(None);
                assert_eq!(answer, Ok(()), "{removal:?}");
            });
        });
        assert_eq!(copy_of(&nodes), [], "{removal:?}");
        assert!(!nodes.here.writes.has_session(nodes.ino), "{removal:?}");
        let marked = nodes.here.writes.is_removed_here(nodes.ino);
        assert!(!marked, "{removal:?}: marked for good");
    }
}

/// The removal here fails, as another node has deleted the file meanwhile: that was not
/// this node's, and the kept writes are kept aside.
#[test]
fn a_removal_that_failed_here_does_not_take_the_kept_writes_with_it() {
    use constellation_fs_core::types::ROOT_INO;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    let attr = nodes.s.meta.getattr(nodes.ino).unwrap().unwrap();
    nodes.here.unlinking(&attr);
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    arrives(&nodes, deletion());
    assert_eq!(copy_of(&nodes).len(), 0, "setup: taken for this node's");
    nodes.here.unlink_failed(nodes.ino);
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
    assert!(!nodes.here.writes.has_session(nodes.ino));
}

/// The file had another name after all when it was removed here: a later deletion by
/// another node is not this node's.
#[test]
fn a_file_that_kept_a_name_was_not_removed_here() {
    use constellation_fs_core::types::ROOT_INO;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    let attr = nodes.s.meta.getattr(nodes.ino).unwrap().unwrap();
    nodes.here.unlinking(&attr);
    nodes.s.meta.link(nodes.ino, ROOT_INO, "second").unwrap();
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    nodes.here.reap_after_unlink(nodes.ino);
    nodes.s.meta.unlink(ROOT_INO, "second").unwrap();
    arrives(&nodes, deletion());
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Another node deletes the file while the chunk that the kept writes build on cannot be
/// read: no copy can be made. The writes stay, `status` and the log name them, and the
/// deleted file stays for its chunks. Once the chunk can be read there is a copy.
#[test]
fn kept_writes_of_a_deleted_file_are_named_until_they_are_kept_aside() {
    use crate::holds::OpenHandles;
    use constellation_fs_core::types::ROOT_INO;
    use tracing_subscriber::layer::SubscriberExt;
    for open in [false, true] {
        let mut nodes = Nodes::new();
        let (hash, bytes) = built_on(&nodes);
        failed_save(&mut nodes, Session::Write);
        nodes.s.cache.remove(&hash).unwrap();
        let log = crate::log_buffer::LogBuffer::default();
        let lines = tracing_subscriber::fmt::layer().with_writer(log.clone());
        let lines = tracing_subscriber::registry().with(lines.with_ansi(false));
        nodes.served(|nodes| {
            let files = Files::new(&nodes.here);
            let fh = open.then(|| files.open(nodes.ino));
            nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
            tracing::subscriber::with_default(lines, || {
                arrives(nodes, deletion());
                if let Some(fh) = fh {
                    release(nodes, fh);
                }
                arrives(nodes, deletion());
            });
        });
        let what = format!("open: {open}");
        assert!(nodes.here.writes.has_session(nodes.ino), "{what}: dropped");
        assert!(listed(&nodes), "{what}: not in the status");
        let orphan = nodes.s.meta.getattr(nodes.ino).unwrap();
        assert!(orphan.is_some(), "{what}: reaped");
        assert!(
            nodes.here.open_inos().contains(&nodes.ino),
            "{what}: not held"
        );
        let log = log.tail(100);
        let named = log.iter().filter(|line| line.contains("path=\"/f\""));
        assert_eq!(named.count(), 1, "{what}: {log:#?}");

        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        nodes.served(|nodes| Trigger::Unmount.run(nodes));
        assert_eq!(
            conflict_copy(&nodes.here),
            with(old(), AT, FAILED),
            "{what}"
        );
        assert_eq!(nodes.here.failed_count(), 0, "{what}");
        assert!(nodes.here.open_inos().is_empty(), "{what}: still held");
    }
}

/// One task at a time gives way, whatever arrives while it runs; it does that too.
#[test]
fn changes_that_arrive_meanwhile_are_left_to_the_running_task() {
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    let record = [record_of(&nodes)];
    assert!(nodes.here.collect_arrived(&record));
    for _ in 0..50 {
        assert!(!nodes.here.collect_arrived(&record), "a second task");
    }
    nodes.here.give_way_to_arrived();
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));

    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    // (A name was removed, but not this file's.)
    assert!(nodes.here.collect_arrived(&[deletion()]));
    nodes.here.give_way_to_arrived();
    assert!(nodes.here.collect_arrived(&[deletion()]), "no task is left");
    assert!(!nodes.here.collect_arrived(&[record_of(&nodes)]));
    nodes.here.give_way_to_arrived();
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// The task dies: the next change gets a new one.
#[test]
fn changes_get_a_new_task_after_one_that_panicked() {
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    let record = [record_of(&nodes)];
    assert!(nodes.here.collect_arrived(&record));
    super::give_way::BEFORE_GIVING_WAY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(|| panic!("a test's")));
    });
    let task = std::panic::AssertUnwindSafe(|| nodes.here.give_way_to_arrived());
    assert!(std::panic::catch_unwind(task).is_err());
    assert!(nodes.here.collect_arrived(&record), "no task comes");
    nodes.here.give_way_to_arrived();
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// `umount --check` while a program still has the file open that another node deleted: it
/// goes on reading what it wrote. The unmount itself makes the conflict copy.
#[test]
fn a_check_leaves_kept_writes_of_a_deleted_file_to_who_has_it_open() {
    use constellation_fs_core::types::ROOT_INO;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    nodes.served(|nodes| {
        let files = Files::new(&nodes.here);
        let fh = files.open(nodes.ino);
        nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
        let limit = Duration::from_secs(60);
        assert!(nodes.here.publish_left(limit, false).is_empty());
        assert_eq!(nodes.here.meta.pending_replays().unwrap().len(), 0);
        let read = read_all(&nodes.here, nodes.ino);
        assert_eq!(read, with(old(), AT, FAILED));
        assert!(nodes.here.publish_left(limit, true).is_empty());
        assert_eq!(nodes.here.meta.pending_replays().unwrap().len(), 1);
        let _ = files.close(nodes.ino, fh);
    });
}

/// A program keeps the file open while its saves give way again and again: each older
/// version is noted once.
#[test]
fn an_older_version_is_noted_once() {
    let nodes = Nodes::new();
    let writes = &nodes.here.writes;
    for _ in 0..3 {
        writes.note_gave_way(nodes.ino, vec![b"one".to_vec(), b"two".to_vec()]);
    }
    assert_eq!(writes.gave_way(nodes.ino).unwrap().len(), 2);
}

/// The same, and the kernel lets go of the deleted file: a removal here was tried, and
/// failed.
#[test]
fn a_forget_leaves_kept_writes_that_are_not_kept_aside_yet() {
    use constellation_fs_core::types::ROOT_INO;
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    failed_save(&mut nodes, Session::Write);
    nodes.s.cache.remove(&hash).unwrap();
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    let refs = &nodes.here.unlinked_refs;
    refs.lock().unwrap().insert(nodes.ino, None);
    nodes.here.unlink_failed(nodes.ino);
    assert!(nodes.here.unlinked_referenced(nodes.ino), "setup");
    nodes.here.forget_unlinked(nodes.ino);
    assert!(listed(&nodes), "dropped");
    assert!(nodes.s.meta.getattr(nodes.ino).unwrap().is_some(), "reaped");
    let cache = &nodes.s.cache;
    cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
    nodes.served(|nodes| Trigger::Unmount.run(nodes));
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// What node 1's program saves later.
const AGAIN: &[u8] = b"saved AGAIN";

/// How a program changes a file that has kept writes, through a descriptor it opens.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Later {
    /// `echo > f`: the shell duplicates the descriptor and closes the first one once the
    /// file is cut, and before anything is written.
    Shell,
    /// Cut to nothing, then written.
    Save,
    /// Cut to some length, then written.
    CutShorter,
    Write,
    Append,
    /// A page of a mapping.
    Page,
}

impl Later {
    const ALL: [Later; 6] = [
        Later::Shell,
        Later::Save,
        Later::CutShorter,
        Later::Write,
        Later::Append,
        Later::Page,
    ];

    fn cut(self) -> Option<usize> {
        match self {
            Later::Shell | Later::Save => Some(0),
            Later::CutShorter => Some(20),
            Later::Write | Later::Append | Later::Page => None,
        }
    }

    /// `file` once it is changed so.
    fn over(self, mut file: Vec<u8>) -> Vec<u8> {
        file.truncate(self.cut().unwrap_or(file.len()));
        let at = match self {
            Later::Append => file.len(),
            Later::Write | Later::Page => AT,
            Later::Shell | Later::Save | Later::CutShorter => 0,
        };
        with(file, at, AGAIN)
    }

    /// `between` runs when the file is cut (or opened) and not yet written.
    fn run(self, nodes: &Nodes, fh: Fh, between: impl FnOnce()) -> Result<(), Code> {
        let (files, ino, caller) = (Files::new(&nodes.here), nodes.ino, Caller::new(0, 0, None));
        if let Some(size) = self.cut() {
            let set = constellation_vfs::SetAttr {
                size: Some(size as u64),
                ..Default::default()
            };
            let cx = OpCtx::new(OpKind::Setattr, &caller);
            Blocking::run(|r| nodes.here.setattr(&cx, ino, Some(fh), &set, r))
                .map_err(|e| e.code())?;
        }
        if self == Later::Shell {
            let cx = OpCtx::new(OpKind::Flush, &caller);
            // (The shell does not look at its answer.)
            let _ = Blocking::run(|r| nodes.here.flush(&cx, ino, fh, LockOwner(0), r));
        }
        between();
        match self {
            Later::Page => {
                let cx = OpCtx::new(OpKind::Write, &caller).with_page_writeback(true);
                let data = WriteData::Borrowed(AGAIN);
                let (at, flags) = (AT as u64, OpenFlags::WRITE);
                Blocking::run(|r| nodes.here.write(&cx, ino, fh, at, data, flags, r))
                    .map_err(|e| e.code())?;
            }
            Later::Append => {
                let end = read_all(&nodes.here, ino).len() as u64;
                files.write(ino, fh, end, AGAIN);
            }
            Later::Write => files.write(ino, fh, AT as u64, AGAIN),
            Later::Shell | Later::Save | Later::CutShorter => files.write(ino, fh, 0, AGAIN),
        }
        files.close(ino, fh)
    }
}

/// What became of a [`Later`] change.
#[derive(Debug, PartialEq)]
struct Outcome {
    done: Result<(), Code>,
    file: String,
    copies: Vec<String>,
}

fn outcome(done: Result<(), Code>, file: &[u8], copies: &[Vec<u8>]) -> Outcome {
    let text = |bytes: &[u8]| bytes.escape_ascii().to_string();
    Outcome {
        done,
        file: text(file),
        copies: copies.iter().map(|copy| text(copy)).collect(),
    }
}

fn outcome_of(nodes: &Nodes, done: Result<(), Code>) -> Outcome {
    let none = nodes.here.meta.pending_replays().unwrap().is_empty();
    let copies = (!none).then(|| conflict_copy(&nodes.here));
    outcome(done, &nodes.file(), copies.as_slice())
}

/// When node 2 saves its newer version.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Newer {
    Never,
    Before,
    /// Once the file is cut (or only opened) here, and not written yet.
    Between,
    AfterTheClose,
}

/// A program on node 1 changes the file while its failed save is kept there. A cut makes
/// no mixture: the failed save is published or kept aside first, and what is written then
/// is laid over the cut file. What is written without a cut joins the kept save, and the
/// two are published or kept aside together.
#[test]
fn a_later_change_is_not_mixed_with_a_kept_save() {
    let mut wrong = Vec::new();
    for later in Later::ALL {
        for when in [
            Newer::Never,
            Newer::Before,
            Newer::Between,
            Newer::AfterTheClose,
        ] {
            let mut nodes = Nodes::new();
            failed_save(&mut nodes, Session::Write);
            if when == Newer::Before {
                save_there(&nodes, &newer());
            }
            let done = nodes.served(|nodes| {
                let fh = Files::new(&nodes.here).open(nodes.ino);
                later.run(nodes, fh, || {
                    if when == Newer::Between {
                        save_there(nodes, &newer());
                    }
                })
            });
            if when == Newer::AfterTheClose {
                save_there(&nodes, &newer());
            }
            let failed = with(old(), AT, FAILED);
            let wanted = match (when, later.cut()) {
                (Newer::Never, _) => outcome(Ok(()), &later.over(failed), &[]),
                (Newer::AfterTheClose, _) => outcome(Ok(()), &newer(), &[]),
                (Newer::Before, Some(_)) => outcome(Ok(()), &later.over(newer()), &[failed]),
                // (Two saves that overlap, and neither has failed: merged as ever.)
                (Newer::Between, Some(_)) => outcome(Ok(()), &with(newer(), 0, AGAIN), &[]),
                (Newer::Before | Newer::Between, None) => {
                    outcome(Err(Code::Io), &newer(), &[later.over(failed)])
                }
            };
            let got = outcome_of(&nodes, done);
            if got != wanted {
                wrong.push(format!("{later:?}, {when:?}: {got:#?}, not {wanted:#?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A program cuts the file through the descriptor that its failed writes came through, and
/// they give way in that. What it wrote before the new length is not in the file, so its
/// next `fsync` or close says so. An emptied file misses nothing.
#[test]
fn a_cut_does_not_hide_that_the_programs_own_writes_gave_way() {
    for (size, sync) in [(0, true), (0, false), (40, true), (40, false)] {
        let mut nodes = Nodes::new();
        let (hash, bytes) = built_on(&nodes);
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let fh = files.open(ino);
            files.write(ino, fh, AT as u64, FAILED);
            nodes.s.cache.remove(&hash).unwrap();
            assert_eq!(files.fsync(ino, fh), Err(Code::Io), "setup");
            let cache = &nodes.s.cache;
            cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            save_there(nodes, &newer());
            cut(nodes, Some(fh), size).unwrap();
            let told = if size > 0 { Err(Code::Io) } else { Ok(()) };
            if sync {
                assert_eq!(files.fsync(ino, fh), told, "{size}");
                assert_eq!(files.close(ino, fh), Ok(()), "{size}");
            } else {
                assert_eq!(close_one(nodes, fh), told, "{size}");
                assert_eq!(files.close(ino, fh), told, "{size}");
            }
        });
        assert_eq!(nodes.file(), newer()[..size as usize], "{size}");
        assert_eq!(
            conflict_copy(&nodes.here),
            with(old(), AT, FAILED),
            "{size}"
        );
    }
}

/// Cuts the file through `fh`, or by its path.
fn cut(nodes: &Nodes, fh: Option<Fh>, size: u64) -> Result<(), Code> {
    let set = constellation_vfs::SetAttr {
        size: Some(size),
        ..Default::default()
    };
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Setattr, &caller);
    Blocking::run(|r| nodes.here.setattr(&cx, nodes.ino, fh, &set, r))
        .map(drop)
        .map_err(|e| e.code())
}

/// An open that empties the file.
fn open_emptied(nodes: &Nodes) -> Result<(), Code> {
    use constellation_vfs::{Name, OpenOwner};
    let root = constellation_fs_core::types::ROOT_INO;
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Create, &caller);
    let flags = OpenFlags::WRITE | OpenFlags::READ | OpenFlags::TRUNC;
    let (f, owner) = (Name::new("f"), OpenOwner::NONE);
    Blocking::run(|r| (nodes.here).create(&cx, root, f, 0o644, flags, owner, r))
        .map(drop)
        .map_err(|e| e.code())
}

/// What node 2 saves while a cut is at the sequencer.
const NEWEST: &[u8] = b"saved while node 1's cut was at the sequencer, which refused that";

/// A cut settles the kept writes first, and then the sequencer does not make it. Nothing
/// is given up for it: the writes are in the conflict copy, or still kept if there can be
/// none, and every descriptor is still owed the error, the one that cut too.
#[test]
fn a_cut_that_fails_gives_up_nothing() {
    let refused: fn(&Nodes) -> Option<ClientReply> =
        |_| Some(ClientReply::Outcome(MutateOutcome::Errno(Code::ReadOnly)));
    let away: fn(&Nodes) -> Option<ClientReply> = |_| Some(ClientReply::InDoubt);
    let newest: fn(&Nodes) -> Option<ClientReply> = |nodes| {
        save_there(nodes, NEWEST);
        Some(ClientReply::InDoubt)
    };
    for (fails, newest) in [(refused, false), (away, false), (newest, true)] {
        for case in 0..16 {
            // (A file that is opened for it is emptied.)
            let (size, by) = ([0, 40][case & 1], case >> 1 & 3);
            let readable = case & 8 != 0;
            if by == 3 && size > 0 {
                continue;
            }
            let what = format!("newest {newest}, size {size}, by {by}, readable {readable}");
            let mut nodes = Nodes::new();
            nodes.ask_another();
            let (hash, bytes) = built_on(&nodes);
            let cache = nodes.s.cache.clone();
            let again = || cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            nodes.served(|nodes| {
                let (files, ino) = (Files::new(&nodes.here), nodes.ino);
                let (own, other) = (files.open(ino), files.open(ino));
                files.write(ino, own, AT as u64, FAILED);
                cache.remove(&hash).unwrap();
                assert_eq!(files.fsync(ino, own), Err(Code::Io), "{what}: setup");
                if readable {
                    again();
                    save_there(nodes, &newer());
                }
                *nodes.at_a_cut.lock().unwrap() = Some(fails);
                let cut = match by {
                    0 => cut(nodes, None, size),
                    1 => cut(nodes, Some(own), size),
                    2 => cut(nodes, Some(other), size),
                    _ => open_emptied(nodes),
                };
                assert!(cut.is_err(), "{what}");
                *nodes.at_a_cut.lock().unwrap() = None;
                let copies = nodes.here.meta.pending_replays().unwrap().len();
                assert_eq!(copies, usize::from(readable), "{what}");
                assert_eq!(nodes.here.writes.has_session(ino), !readable, "{what}");
                assert_eq!(nodes.here.failed_count(), u64::from(!readable), "{what}");
                for fh in [own, other] {
                    assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{what}");
                }
                if !readable {
                    again();
                    let reached = newest && size == 0;
                    let told = if reached { Err(Code::Io) } else { Ok(()) };
                    assert_eq!(files.fsync(ino, own), told, "{what}: readable again");
                }
            });
            let failed = with(old(), AT, FAILED);
            // (A cut to a length is not even asked for while the writes are kept.)
            let wanted = match (readable, newest && (readable || size == 0)) {
                (_, true) => (NEWEST.to_vec(), true),
                (true, false) => (newer(), true),
                (false, false) => (failed.clone(), false),
            };
            assert_eq!(nodes.file(), wanted.0, "{what}");
            if wanted.1 {
                assert_eq!(conflict_copy(&nodes.here), failed, "{what}");
            }
        }
    }
}

/// The sequencer makes the cut, and its answer is lost: the kept writes that it was to get
/// rid of are not laid over the emptied file later.
#[test]
fn kept_writes_do_not_come_back_over_a_cut_whose_answer_was_lost() {
    let mut nodes = Nodes::new();
    nodes.ask_another();
    let (hash, bytes) = built_on(&nodes);
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        files.write(ino, fh, AT as u64, FAILED);
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(files.fsync(ino, fh), Err(Code::Io), "setup");
        *nodes.at_a_cut.lock().unwrap() = Some(|nodes| {
            nodes.there.truncate(nodes.ino, 0).unwrap();
            nodes.there.flush_inode(nodes.ino, false).unwrap();
            Some(ClientReply::InDoubt)
        });
        assert!(cut(nodes, Some(fh), 0).is_err());
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    });
    assert_eq!(nodes.file(), b"");
    assert_eq!(conflict_copy(&nodes.here), with(old(), AT, FAILED));
}

/// Writes at `off` through a descriptor opened with `flags`.
fn write_with(
    nodes: &Nodes,
    fh: Fh,
    off: usize,
    data: &[u8],
    flags: OpenFlags,
) -> Result<(), Code> {
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Write, &caller);
    let data = WriteData::Borrowed(data);
    Blocking::run(|r| (nodes.here).write(&cx, nodes.ino, fh, off as u64, data, flags, r))
        .map(drop)
        .map_err(|e| e.code())
}

/// Node 1's kernel is told of changes, once nothing on the file is in flight.
fn with_a_kernel(nodes: &mut Nodes) -> KernelInvalidator {
    let kernel = KernelInvalidator::start_with(Duration::from_secs(60));
    nodes.here.inflight = kernel.inflight();
    kernel
}

fn is_told(kernel: &KernelInvalidator) {
    assert!(kernel.wait_idle(Duration::from_secs(20)), "not told");
}

/// A shell appends a line to a file with a failed save: it opens the file, closes a
/// duplicated descriptor, which makes the save give way to node 2's version, and writes
/// where the kernel remembers the end. That is refused, whether the newer version is
/// longer or shorter. At the real end it can append, also in two pieces, and a write that
/// is no append goes where the program says.
#[test]
fn an_append_does_not_go_to_the_end_of_a_save_that_gave_way() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for (newest, by_other) in [
        (newer(), false),
        (newer(), true),
        (b"SHORT".to_vec(), false),
    ] {
        let what = format!("{} bytes, by another {by_other}", newest.len());
        let mut nodes = Nodes::new();
        let kernel = with_a_kernel(&mut nodes);
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newest);
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let (fh, other) = (files.open(ino), files.open(ino));
            let remembered = old().len();
            assert_ne!(remembered, newest.len());
            let gives_way = if by_other {
                files.fsync(ino, other)
            } else {
                close_one(nodes, fh)
            };
            assert_eq!(gives_way, Err(Code::Io), "{what}: setup");
            let line = write_with(nodes, fh, remembered, b"line", append);
            assert_eq!(line, Err(Code::Io), "{what}");
            let _ = files.fsync(ino, fh);
            assert_eq!(nodes.file(), newest, "{what}");
            let end = newest.len();
            assert_eq!(write_with(nodes, fh, end, b"li", append), Ok(()), "{what}");
            assert_eq!(
                write_with(nodes, fh, end + 2, b"ne", append),
                Ok(()),
                "{what}"
            );
            assert_eq!(
                write_with(nodes, fh, 1, b"xy", OpenFlags::WRITE),
                Ok(()),
                "{what}"
            );
            let caller = Caller::new(0, 0, None);
            let page = OpCtx::new(OpKind::Write, &caller).with_page_writeback(true);
            let data = WriteData::Borrowed(b"z");
            Blocking::run(|r| (nodes.here).write(&page, ino, fh, 3, data, append, r)).unwrap();
            files.fsync(ino, fh).unwrap();
            let _ = files.close(ino, other);
            assert!(
                nodes.here.writes.gave_way(ino).is_some(),
                "{what}: still open"
            );
            is_told(&kernel);
            files.close(ino, fh).unwrap();
            assert!(nodes.here.writes.gave_way(ino).is_none(), "{what}: closed");
        });
        let appended = with([&newest[..], b"line"].concat(), 1, b"xyz");
        assert_eq!(nodes.file(), appended, "{what}");
        assert_eq!(
            conflict_copy(&nodes.here),
            with(old(), AT, FAILED),
            "{what}"
        );
    }
}

/// The save gives way to node 2's version, which is known here only as the sequencer's
/// refusal, and not at all if the sequencer repeats one without it (`told`: false). The
/// old version, which is still shown, is as long as the failed save.
fn gives_way_to_a_refusal(told: bool) -> (Nodes, Fh) {
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    nodes.ask_another();
    let mut theirs = nodes.here.load_manifest(nodes.ino).unwrap();
    theirs.file_len -= 1;
    let refusal = ClientReply::Outcome(MutateOutcome::Conflict {
        manifest: told.then(|| theirs.encode()),
    });
    let fh = Files::new(&nodes.here).open(nodes.ino);
    let closed = nodes.close(false, |_| {}, |_, _, _| refusal.clone());
    assert_eq!(closed, Err(Code::Io), "setup");
    assert!(
        !nodes.here.writes.has_session(nodes.ino),
        "setup: still kept"
    );
    (nodes, fh)
}

/// The same while node 2's version has not arrived: the place looks right, but is not.
#[test]
fn an_append_waits_for_the_version_that_a_save_gave_way_to() {
    let (append, flags) = (OpenFlags::WRITE | OpenFlags::APPEND, OpenFlags::WRITE);
    for told in [true, false] {
        let (mut nodes, fh) = gives_way_to_a_refusal(told);
        nodes.served(|nodes| {
            let (end, ino) = (old().len(), nodes.ino);
            let size = nodes.here.current_attr(ino).unwrap().unwrap().size;
            assert_eq!(size, end as u64);
            let line = write_with(nodes, fh, end, b"line", append);
            assert_eq!(line, Err(Code::Io), "told {told}");
            let line = write_with(nodes, fh, end, b"line", flags);
            assert_eq!(line, Ok(()), "told {told}: no append");
            nodes.here.drop_writes(ino);
            save_there(nodes, &newer());
            let line = write_with(nodes, fh, newer().len(), b"line", append);
            assert_eq!(line, Ok(()), "told {told}");
            let files = Files::new(&nodes.here);
            assert_eq!(files.fsync(ino, fh), Err(Code::Io), "told {told}: owed");
            assert_eq!(files.fsync(ino, fh), Ok(()), "told {told}");
        });
        assert_eq!(nodes.file(), [&newer()[..], b"line"].concat());
    }
}

/// The same if the program writes on meanwhile, and a lock takes those writes: what was
/// waited for has not arrived by that.
#[test]
fn an_append_waits_for_the_newer_version_after_a_lock_took_writes_too() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for way in LOCK_TAKES {
        let (mut nodes, fh) = gives_way_to_a_refusal(true);
        nodes.served(|nodes| {
            let end = old().len();
            assert_eq!(write_with(nodes, fh, 0, b"on", OpenFlags::WRITE), Ok(()));
            a_lock_takes_the_writes(&nodes.here, nodes.ino, way);
            let line = write_with(nodes, fh, end, b"line", append);
            assert_eq!(line, Err(Code::Io), "{way}");
            save_there(nodes, &newer());
            let end = newer().len();
            assert_eq!(write_with(nodes, fh, end, b"line", append), Ok(()), "{way}");
        });
    }
}

/// Two shells append right after each other, or a program's only close makes the save give
/// way and a shell appends then. The file is opened anew, but the kernel has not been told
/// yet and has the old length still: refused, until it has been.
#[test]
fn an_append_right_after_the_last_close_is_refused_too() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for two_appends in [true, false] {
        let mut nodes = Nodes::new();
        let kernel = with_a_kernel(&mut nodes);
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let (remembered, end) = (old().len(), newer().len());
            let first = files.open(ino);
            let in_flight = nodes.here.inflight.enter(&[ino]);
            if two_appends {
                assert_eq!(close_one(nodes, first), Err(Code::Io), "setup");
                let line = write_with(nodes, first, remembered, b"1", append);
                assert_eq!(line, Err(Code::Io));
            }
            // (It has been told already, or its close is what makes the save give way.)
            let told = if two_appends { Ok(()) } else { Err(Code::Io) };
            assert_eq!(files.close(ino, first), told, "{two_appends}");
            let second = files.open(ino);
            let line = write_with(nodes, second, remembered, b"2", append);
            assert_eq!(line, Err(Code::Io), "{two_appends}");
            files.close(ino, second).unwrap();
            drop(in_flight);
            is_told(&kernel);
            let third = files.open(ino);
            assert_eq!(write_with(nodes, third, end, b"3", append), Ok(()));
            files.fsync(ino, third).unwrap();
            files.close(ino, third).unwrap();
            assert!(nodes.here.writes.gave_way(ino).is_none(), "{two_appends}");
        });
        assert_eq!(nodes.file(), [&newer()[..], b"3"].concat());
    }
}

/// A save ends in doubt, and it landed. What was written since gives way to node 2's
/// version, which is known here only as a refusal. Neither the content from before the
/// save nor the save itself, which arrives here then, is that version.
#[test]
fn an_append_waits_for_the_newer_version_after_a_save_in_doubt_too() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for told in [true, false] {
        let mut nodes = Nodes::new();
        let ino = nodes.ino;
        not_the_holder(&mut nodes);
        let fh = Files::new(&nodes.here).open(ino);
        nodes.here.do_write(ino, AT as u64, FAILED).unwrap();
        let first = Mutex::new(None);
        let closed = nodes.close(
            false,
            |_| {},
            |_, op, rid| {
                *first.lock().unwrap() = Some((op.clone(), rid));
                ClientReply::InDoubt
            },
        );
        assert_eq!(closed, Err(Code::Io));
        let (op, landed) = first.into_inner().unwrap().unwrap();
        nodes.here.do_write(ino, 40, b"since").unwrap();
        nodes.here.note_left(ino, Code::Io);
        let mut theirs = nodes.here.load_manifest(ino).unwrap();
        theirs.file_len -= 1;
        let closed = nodes.close(
            false,
            |_| {},
            |_, _, rid| {
                ClientReply::Outcome(match rid == landed {
                    true => MutateOutcome::Accepted {
                        epoch: 1,
                        records: Vec::new(),
                    },
                    false => MutateOutcome::Conflict {
                        manifest: told.then(|| theirs.encode()),
                    },
                })
            },
        );
        assert_eq!(closed, Err(Code::Io));
        assert!(!nodes.here.writes.has_session(ino), "setup: still kept");
        nodes.served(|nodes| {
            let end = old().len();
            let line = write_with(nodes, fh, end, b"line", append);
            assert_eq!(line, Err(Code::Io), "told {told}: the content from before");
            sequencer(&nodes.s, &op, landed);
            assert_eq!(nodes.file(), with(old(), AT, FAILED), "setup: it arrives");
            let line = write_with(nodes, fh, end, b"line", append);
            assert_eq!(line, Err(Code::Io), "told {told}: the save itself");
            save_there(nodes, &newer());
            let end = newer().len();
            assert_eq!(write_with(nodes, fh, end, b"line", append), Ok(()));
        });
    }
}

/// Node 2 has saved the old content again, and that arrives here: the save gives way, and
/// an append at the end of it is right.
#[test]
fn an_append_to_the_old_content_saved_again_is_not_refused() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    save_there(&nodes, &old());
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        arrives(nodes, record_of(nodes));
        assert!(!nodes.here.writes.has_session(ino), "setup: still kept");
        assert_eq!(write_with(nodes, fh, old().len(), b"line", append), Ok(()));
        let _ = files.fsync(ino, fh);
    });
    assert_eq!(nodes.file(), [&old()[..], b"line"].concat());
}

const LOCK_TAKES: [&str; 4] = [GRANT_ENDED, CUT_UNCLEAR, "recalled", "at the flush"];

/// The kept writes go because their lock ended, or because their cut is unclear.
fn a_lock_takes_the_writes(here: &View, ino: Ino, way: &'static str) {
    match way {
        "recalled" => assert!(here.discard_lock_writes(ino)),
        "at the flush" => {
            let gone = Some(Default::default());
            here.writes.lock(ino).get_mut(&ino).unwrap().under = gone;
            assert_eq!(here.flush_inode(ino, false), Err(Code::Io), "setup");
        }
        reason => {
            let ws = here.writes.detach(ino).unwrap();
            here.refuse_session(ino, &ws, reason).unwrap();
            crate::locks::take_lapsed();
            here.end_refused(ino, ws, Code::Io);
        }
    }
    assert!(!here.writes.has_session(ino), "{way}: setup");
}

/// Writes that made the file longer go because their lock ended, or because their cut is
/// unclear: the kernel has their length, as after a save that gave way.
#[test]
fn an_append_does_not_go_to_the_end_of_writes_that_a_lock_took() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for way in LOCK_TAKES {
        let mut nodes = Nodes::new();
        nodes.served(|nodes| {
            let (files, ino, here) = (Files::new(&nodes.here), nodes.ino, &nodes.here);
            let fh = files.open(ino);
            files.write(ino, fh, 70, b"later");
            a_lock_takes_the_writes(here, ino, way);
            let line = write_with(nodes, fh, 75, b"line", append);
            assert_eq!(line, Err(Code::Io), "{way}");
            let end = old().len();
            assert_eq!(write_with(nodes, fh, end, b"line", append), Ok(()), "{way}");
            let _ = files.fsync(ino, fh);
        });
        assert_eq!(nodes.file(), [&old()[..], b"line"].concat(), "{way}");
    }
}

/// The same through a descriptor that an upgrade in place hands over: the kernel keeps its
/// length of the file across that.
#[test]
fn a_handed_over_descriptor_does_not_append_to_a_save_that_gave_way() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    let mut nodes = Nodes::new();
    failed_save(&mut nodes, Session::Write);
    save_there(&nodes, &newer());
    let fh = nodes.served(|nodes| {
        let fh = Files::new(&nodes.here).open(nodes.ino);
        assert_eq!(close_one(nodes, fh), Err(Code::Io), "setup");
        fh
    });
    let snapshot = nodes.here.export_handles();
    let wire = serde_json::to_vec(&snapshot).unwrap();
    let snapshot: HandleTableSnapshot = serde_json::from_slice(&wire).unwrap();
    let mut next = view(&nodes.s, "staging-next", nodes.here.chunk_size, 1 << 30);
    next.sync = nodes.here.sync.take();
    next.import_handles(&snapshot);
    nodes.here = next;
    let kernel = with_a_kernel(&mut nodes);
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let line = write_with(nodes, fh, old().len(), b"line", append);
        assert_eq!(line, Err(Code::Io));
        assert_eq!(
            write_with(nodes, fh, newer().len(), b"line", append),
            Ok(())
        );
        let _ = files.fsync(ino, fh);
        is_told(&kernel);
        files.close(ino, fh).unwrap();
        assert!(nodes.here.writes.gave_way(ino).is_none(), "closed");
    });
    assert_eq!(nodes.file(), [&newer()[..], b"line"].concat());
}

/// Appends are as before where no save gave way: two programs of a node in turns, also
/// while the file is not published, and at a place that is not the end any more, as node 2
/// has saved a newer version. Two programs in turns are never refused after one either.
#[test]
fn appends_to_a_file_without_a_failed_save_are_not_refused() {
    let append = OpenFlags::WRITE | OpenFlags::APPEND;
    for gave_way in [false, true] {
        let mut nodes = Nodes::new();
        if gave_way {
            failed_save(&mut nodes, Session::Write);
            save_there(&nodes, &newer());
        }
        let mut wanted = if gave_way { newer() } else { old() };
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let programs = [files.open(ino), files.open(ino)];
            if gave_way {
                for fh in programs {
                    assert_eq!(files.fsync(ino, fh), Err(Code::Io), "setup");
                }
            }
            for n in 0..12 {
                let fh = programs[n % 2];
                let line = format!("line {n}\n");
                let done = write_with(nodes, fh, wanted.len(), line.as_bytes(), append);
                assert_eq!(done, Ok(()), "{gave_way}, {n}");
                wanted.extend_from_slice(line.as_bytes());
                if n % 3 == 0 {
                    files.fsync(ino, fh).unwrap();
                }
            }
            for fh in programs {
                files.fsync(ino, fh).unwrap();
            }
            assert_eq!(nodes.file(), wanted, "{gave_way}");
            if !gave_way {
                save_there(nodes, &newer());
                let done = write_with(nodes, programs[0], wanted.len(), b"late", append);
                assert_eq!(done, Ok(()), "as before");
            }
            for fh in programs {
                files.close(ino, fh).unwrap();
            }
        });
    }
}

/// Fills `cache` with chunks that are not in S3: nothing can be published then, nor kept
/// as a conflict copy.
fn fill(cache: &DiskCache) -> Vec<ChunkHash> {
    let mut filler = Vec::new();
    for len in [1024, 32, 8] {
        loop {
            let mut data = vec![0; len];
            data[..8].copy_from_slice(&filler.len().to_le_bytes());
            let hash = ChunkHash::of(&data);
            if cache.insert(&hash, &data, ChunkState::Dirty).is_err() {
                break;
            }
            filler.push(hash);
        }
    }
    filler
}

/// Kept writes are left to a cut that empties the file, as the cache is full. While the
/// cut is at the sequencer there is room again, and another thread's `fsync` comes: it
/// does not publish them, before the cut is `made` or after it. (Emptying an `empty` file
/// does not change its content, so they would not give way after it either.)
#[test]
fn a_flush_does_not_publish_what_is_left_to_a_cut() {
    for (empty, made) in [(false, false), (false, true), (true, false), (true, true)] {
        let what = format!("empty {empty}, made {made}");
        let mut s = shared();
        s.cache = Arc::new(DiskCache::open(s.dir.path().join("small"), 1 << 15).unwrap());
        let mut nodes = Nodes::on(s);
        if empty {
            nodes.there.truncate(nodes.ino, 0).unwrap();
            nodes.there.flush_inode(nodes.ino, false).unwrap();
        }
        let before = nodes.file();
        nodes.served(|nodes| {
            let (files, ino, here) = (Files::new(&nodes.here), nodes.ino, &nodes.here);
            let fh = files.open(ino);
            files.write(ino, fh, 0, FAILED);
            let filler = fill(&nodes.s.cache);
            assert!(files.fsync(ino, fh).is_err(), "{what}: setup");
            let file = FileRef::exact(ino);
            let mut waiter = super::lock_gate::Waiter::cancel(None);
            let begun = here.lock_and_begin_truncate(file, 0, None, &mut waiter);
            let (op, truncating, _) = begun.unwrap();
            drop(op);
            let truncating = truncating.unwrap();
            assert!(here.writes.has_session(ino), "{what}: setup");
            let make = || {
                let cut = constellation_meta::MutateOp::Setattr {
                    ino,
                    mode: None,
                    uid: None,
                    gid: None,
                    size: Some(0),
                    atime_ns: None,
                    mtime_ns: None,
                };
                here.change(file, cut).unwrap();
            };
            if made {
                make();
            }
            for hash in &filler {
                nodes.s.cache.remove(hash).unwrap();
            }
            assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{what}");
            let now = if made { Vec::new() } else { before };
            assert_eq!(nodes.file(), now, "{what}");
            if !made {
                make();
            }
            here.end_truncate(truncating, ino, 0).unwrap();
            assert!(!here.writes.has_session(ino), "{what}");
            files.close(ino, fh).unwrap();
        });
        assert_eq!(nodes.file(), b"", "{what}");
        let copies = nodes.here.meta.pending_replays().unwrap();
        assert!(copies.is_empty(), "{what}: {copies:?}");
    }
}

/// A cut clears the error of writes that gave way for it, and no other: not that of writes
/// that were discarded because their lock had ended, here while the cut settles them, or
/// while it is at the sequencer.
#[test]
fn a_cut_does_not_clear_the_error_of_a_lock_that_ended() {
    for (size, meanwhile) in [(0, false), (0, true), (40, false), (40, true)] {
        let what = format!("{size}, meanwhile {meanwhile}");
        let mut nodes = Nodes::new();
        nodes.ask_another();
        let (hash, bytes) = built_on(&nodes);
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let (fh, other) = (files.open(ino), files.open(ino));
            files.write(ino, fh, AT as u64, FAILED);
            nodes.s.cache.remove(&hash).unwrap();
            assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{what}: setup");
            let cache = &nodes.s.cache;
            cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            if meanwhile {
                save_there(nodes, &newer());
                *nodes.at_a_cut.lock().unwrap() = Some(|nodes| {
                    nodes.here.meta.locks().note_discard(nodes.ino);
                    None
                });
            } else {
                let mut writes = nodes.here.writes.lock(ino);
                writes.get_mut(&ino).unwrap().under = Some(Default::default());
            }
            assert_eq!(cut(nodes, Some(other), size), Ok(()), "{what}");
            for fh in [fh, other] {
                assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{what}");
                assert_eq!(files.fsync(ino, fh), Ok(()), "{what}: again");
            }
        });
    }
}

/// The ways to cut a file: through a descriptor (above), by its path, and by an open that
/// asks for it.
#[test]
fn a_cut_by_path_or_open_is_not_mixed_with_a_kept_save() {
    use constellation_fs_core::types::ROOT_INO;
    use constellation_vfs::{Name, OpenOwner};
    for by_open in [false, true] {
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        let done = nodes.served(|nodes| {
            let (files, ino, caller) =
                (Files::new(&nodes.here), nodes.ino, Caller::new(0, 0, None));
            let fh = if by_open {
                let cx = OpCtx::new(OpKind::Create, &caller);
                let flags = OpenFlags::WRITE | OpenFlags::READ | OpenFlags::TRUNC;
                let (f, owner) = (Name::new("f"), OpenOwner::NONE);
                let opened =
                    Blocking::run(|r| nodes.here.create(&cx, ROOT_INO, f, 0o644, flags, owner, r));
                opened.map_err(|e| e.code())?.1.fh
            } else {
                files.truncate(ino, 0)?;
                files.open(ino)
            };
            files.write(ino, fh, 0, AGAIN);
            files.close(ino, fh)
        });
        let wanted = outcome(Ok(()), AGAIN, &[with(old(), AT, FAILED)]);
        assert_eq!(outcome_of(&nodes, done), wanted, "by open: {by_open}");
    }
}

/// The same while the kept save can't be uploaded, so nobody can tell whether there is a
/// newer version: a cut finds the failed save set aside, whatever node 2 has done.
#[test]
fn a_cut_without_s3_keeps_the_failed_save_aside_first() {
    for later in [Later::Shell, Later::Save, Later::CutShorter] {
        for saved_there in [false, true] {
            let mut nodes = Nodes::new();
            failed_save(&mut nodes, Session::Write);
            uploads_first(&mut nodes);
            let mut before = old();
            if saved_there {
                save_there(&nodes, &newer());
                before = newer();
            }
            let mut tries = 0;
            let done = nodes.served_with(
                |nodes| {
                    let fh = Files::new(&nodes.here).open(nodes.ino);
                    later.run(nodes, fh, || {})
                },
                |_| {
                    tries += 1;
                    if tries == 1 {
                        return s3_is_away();
                    }
                    Ok(())
                },
            );
            assert!(tries > 1, "setup");
            let wanted = outcome(Ok(()), &later.over(before), &[with(old(), AT, FAILED)]);
            let what = format!("{later:?}, saved there: {saved_there}");
            assert_eq!(outcome_of(&nodes, done), wanted, "{what}");
        }
    }
}

/// The shell's `>` while S3 is away, with no failed save and no newer version: the close
/// between the cut and the write does not part the two. Also if the program had written
/// to the file before, and that close fails for it.
#[test]
fn a_close_between_a_cut_and_a_write_does_not_part_them() {
    for written in [false, true] {
        let mut nodes = Nodes::new();
        uploads_first(&mut nodes);
        let mut tries = 0;
        let done = nodes.served_with(
            |nodes| {
                let files = Files::new(&nodes.here);
                let fh = files.open(nodes.ino);
                if written {
                    files.write(nodes.ino, fh, AT as u64, FAILED);
                }
                Later::Shell.run(nodes, fh, || {})
            },
            |_| {
                tries += 1;
                if tries == 1 {
                    // (Not waited out: the close between the two fails.)
                    return s3_is_away().map_err(|failure| crate::sync::SyncFailure {
                        class: match written {
                            true => crate::sync::ErrorClass::Permanent,
                            false => failure.class,
                        },
                        ..failure
                    });
                }
                Ok(())
            },
        );
        assert!(tries > 1, "setup");
        // (Nothing here can wait for S3 in a close: the last one fails, and the release
        // after it publishes the file.)
        let answer = if written { Ok(()) } else { Err(Code::Io) };
        let wanted = outcome(answer, AGAIN, &[]);
        assert_eq!(outcome_of(&nodes, done), wanted, "written: {written}");
    }
}

/// The same while nothing can read what the failed save builds on: it can't be set aside
/// either. Emptying the file is the way out of that, and the log says so. A cut to
/// another length fails and cuts nothing.
#[test]
fn a_cut_of_what_cannot_be_read_empties_the_file_or_fails() {
    use tracing_subscriber::layer::SubscriberExt;
    for later in [Later::Shell, Later::Save, Later::CutShorter] {
        let mut nodes = Nodes::new();
        let (hash, _) = built_on(&nodes);
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        nodes.s.cache.remove(&hash).unwrap();
        let log = crate::log_buffer::LogBuffer::default();
        let lines = tracing_subscriber::fmt::layer().with_writer(log.clone());
        let lines = tracing_subscriber::registry().with(lines.with_ansi(false));
        let done = nodes.served(|nodes| {
            tracing::subscriber::with_default(lines, || {
                let fh = Files::new(&nodes.here).open(nodes.ino);
                later.run(nodes, fh, || {})
            })
        });
        let log = log.tail(100);
        let mut dropped = log.iter().filter(|line| line.contains("was emptied"));
        let (wanted, named) = match later {
            Later::CutShorter => (outcome(Err(Code::Io), &newer(), &[]), false),
            _ => (outcome(Ok(()), AGAIN, &[]), true),
        };
        assert_eq!(outcome_of(&nodes, done), wanted, "{later:?}");
        assert_eq!(listed(&nodes), later == Later::CutShorter, "{later:?}");
        let said = dropped.any(|line| line.contains("path=\"/f\""));
        assert_eq!(said, named, "{later:?}: {log:#?}");
    }
}

/// The failed save is kept aside for a cut: a program that had the file open before hears
/// of it, and the one that cuts the file does not, as its own save succeeds, unless it was
/// still to hear of something else.
#[test]
fn a_cut_that_sets_a_failed_save_aside_succeeds() {
    for owed in [false, true] {
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        let (other, done) = nodes.served(|nodes| {
            let files = Files::new(&nodes.here);
            let (other, fh) = (files.open(nodes.ino), files.open(nodes.ino));
            if owed {
                nodes.here.meta.locks().note_discard(nodes.ino);
            }
            let done = Later::Save.run(nodes, fh, || {});
            (files.close(nodes.ino, other), done)
        });
        assert_eq!(other, Err(Code::Io), "owed: {owed}");
        let wanted = if owed { Err(Code::Io) } else { Ok(()) };
        assert_eq!(done, wanted, "owed: {owed}");
        assert_eq!(nodes.file(), AGAIN);
    }
}

/// A close of one of several descriptors that a shell and its children share: the kernel
/// sends a flush for each, and nobody reads the answer of a child's that exits.
fn close_one(nodes: &Nodes, fh: Fh) -> Result<(), Code> {
    let caller = Caller::new(0, 0, None);
    let cx = OpCtx::new(OpKind::Flush, &caller);
    Blocking::run(|r| (nodes.here).flush(&cx, nodes.ino, fh, LockOwner(0), r)).map_err(|e| e.code())
}

/// How a program changes the file through the descriptor that it shares.
#[derive(Clone, Copy, Debug)]
enum Change {
    Write,
    Allocate,
    /// Among writes that are not published yet.
    Cut,
    Copy,
}

impl Change {
    fn run(self, nodes: &Nodes, fh: Fh) {
        let (files, ino, caller) = (Files::new(&nodes.here), nodes.ino, Caller::new(0, 0, None));
        match self {
            Change::Write => files.write(ino, fh, AT as u64, FAILED),
            Change::Allocate => {
                let cx = OpCtx::new(OpKind::Fallocate, &caller);
                let mode = constellation_vfs::FallocateMode::ZERO_RANGE;
                let (at, len) = (AT as u64, 7);
                Blocking::run(|r| nodes.here.fallocate(&cx, ino, fh, at, len, mode, r)).unwrap();
            }
            Change::Cut => {
                let other = files.open(ino);
                files.write(ino, other, AT as u64, FAILED);
                let set = constellation_vfs::SetAttr {
                    size: Some(40),
                    ..Default::default()
                };
                let cx = OpCtx::new(OpKind::Setattr, &caller);
                Blocking::run(|r| nodes.here.setattr(&cx, ino, Some(fh), &set, r)).unwrap();
            }
            Change::Copy => {
                let root = constellation_fs_core::types::ROOT_INO;
                let from = nodes.s.meta.create(root, "from", 0o644, 0, 0).unwrap().ino;
                nodes.here.do_write(from, 0, FAILED).unwrap();
                nodes.here.flush_inode(from, false).unwrap();
                let source = files.open(from);
                let cx = OpCtx::new(OpKind::CopyFileRange, &caller);
                let (at, len) = (AT as u64, FAILED.len() as u64);
                let no_flags = constellation_vfs::CopyFlags::empty();
                let copied = Blocking::run(|r| {
                    (nodes.here)
                        .copy_file_range(&cx, from, source, 0, ino, fh, at, len, no_flags, r)
                });
                assert_eq!(copied.unwrap(), len);
            }
        }
    }
}

/// `{ cmd1; cmd2; } > f`: what cmd1 wrote can't be published when it exits, and gives way
/// to a newer version when cmd2 does. Nobody reads the answers of those two closes, so
/// the shell's own close fails too: an `fsync` says it for good.
#[test]
fn every_close_tells_of_writes_that_gave_way_until_an_fsync_does() {
    for change in [Change::Write, Change::Allocate, Change::Cut, Change::Copy] {
        let mut nodes = Nodes::new();
        let (hash, bytes) = built_on(&nodes);
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let fh = files.open(ino);
            change.run(nodes, fh);
            nodes.s.cache.remove(&hash).unwrap();
            assert_eq!(close_one(nodes, fh), Err(Code::Io), "{change:?}: setup");
            let cache = &nodes.s.cache;
            cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
            save_there(nodes, &newer());
            assert_eq!(close_one(nodes, fh), Err(Code::Io), "{change:?}: cmd2");
            assert_eq!(nodes.here.meta.pending_replays().unwrap().len(), 1, "setup");
            assert_eq!(close_one(nodes, fh), Err(Code::Io), "{change:?}: the shell");
            assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{change:?}: fsync");
            assert_eq!(files.fsync(ino, fh), Ok(()), "{change:?}: fsync again");
            assert_eq!(files.close(ino, fh), Ok(()), "{change:?}: after the fsync");
        });
        assert_eq!(nodes.file(), newer(), "{change:?}");
    }
}

/// This node makes the conflict copy by itself, while another program writes into the kept
/// writes or after that. The program's `fsync`, or else its close, says that its bytes are
/// not in the file, also if a child has closed the file first: one that runs another
/// program closes all that it inherited.
#[test]
fn bytes_in_a_conflict_copy_are_told_of_whoever_makes_it() {
    for case in 0..24 {
        let change = [Change::Write, Change::Allocate, Change::Copy][case / 8];
        let (meanwhile, child, sync) = (case & 1 != 0, case & 2 != 0, case & 4 != 0);
        let what = format!("{change:?}, meanwhile {meanwhile}, child {child}, fsync {sync}");
        let mut nodes = Nodes::new();
        failed_save(&mut nodes, Session::Write);
        save_there(&nodes, &newer());
        assert!(nodes.here.collect_arrived(&[record_of(&nodes)]), "{what}");
        nodes.served(|nodes| {
            let (files, ino) = (Files::new(&nodes.here), nodes.ino);
            let fh = files.open(ino);
            let give_way = || nodes.here.give_way_to_arrived();
            match change {
                _ if !meanwhile => {
                    change.run(nodes, fh);
                    give_way();
                }
                // (A copy lets go of the operation lock after each step.)
                Change::Copy => std::thread::scope(|scope| {
                    let (stepped, step) = std::sync::mpsc::channel();
                    let (gave_way, given) = std::sync::mpsc::channel();
                    scope.spawn(move || {
                        step.recv().unwrap();
                        give_way();
                        gave_way.send(()).unwrap();
                    });
                    let hook: super::copy::StepHook = Box::new(move |_| {
                        stepped.send(()).unwrap();
                        given.recv().unwrap();
                    });
                    super::copy::AFTER_STEP.with(|h| *h.borrow_mut() = Some(hook));
                    change.run(nodes, fh);
                    super::copy::AFTER_STEP.with(|h| *h.borrow_mut() = None);
                }),
                _ => std::thread::scope(|scope| {
                    let op = nodes.here.inode_ops.lock(ino);
                    scope.spawn(give_way);
                    change.run(nodes, fh);
                    drop(op);
                }),
            }
            assert_eq!(
                nodes.here.meta.pending_replays().unwrap().len(),
                1,
                "{what}"
            );
            if child {
                assert_eq!(close_one(nodes, fh), Err(Code::Io), "{what}: the child");
            }
            if sync {
                assert_eq!(files.fsync(ino, fh), Err(Code::Io), "{what}");
            } else {
                assert_eq!(files.close(ino, fh), Err(Code::Io), "{what}");
            }
        });
        assert_eq!(nodes.file(), newer(), "{what}");
    }
}

/// The save gives way in the `fsync` itself: its answer is the report.
#[test]
fn an_fsync_that_gives_way_has_told() {
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        files.write(ino, fh, AT as u64, FAILED);
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(close_one(nodes, fh), Err(Code::Io), "setup");
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        save_there(nodes, &newer());
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
        assert_eq!(files.close(ino, fh), Ok(()));
    });
}

/// Another program that wrote hears of it itself, each of its closes too. One that only had
/// the file open hears of it once, as of any writes that are discarded, and its closes
/// after that are about its own writes.
#[test]
fn who_had_the_file_open_hears_of_writes_that_gave_way() {
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let (fh, other, idle) = (files.open(ino), files.open(ino), files.open(ino));
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Open, &caller);
        let none = constellation_vfs::OpenOwner::NONE;
        let reader = Blocking::run(|r| nodes.here.open(&cx, ino, OpenFlags::READ, none, r));
        let reader = reader.unwrap().fh;
        files.write(ino, fh, AT as u64, FAILED);
        files.write(ino, other, 0, b"other");
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(close_one(nodes, fh), Err(Code::Io), "setup");
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        save_there(nodes, &newer());
        for _ in 0..2 {
            assert_eq!(close_one(nodes, fh), Err(Code::Io));
        }
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
        for _ in 0..2 {
            assert_eq!(close_one(nodes, other), Err(Code::Io), "the other writer");
        }
        assert_eq!(close_one(nodes, idle), Err(Code::Io), "idle");
        files.write(ino, idle, 0, b"its own");
        assert_eq!(close_one(nodes, idle), Ok(()), "idle, its own write");
        assert_eq!(close_one(nodes, reader), Err(Code::Io), "the reader");
        assert_eq!(close_one(nodes, reader), Ok(()), "the reader, again");
    });
    assert_eq!(nodes.file(), with(newer(), 0, b"its own"));
}

/// Writes that are discarded as a cluster lock has ended are told of once, as ever.
#[test]
fn writes_discarded_for_a_lock_are_told_of_once() {
    let mut nodes = Nodes::new();
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        files.write(ino, fh, AT as u64, FAILED);
        let ws = nodes.here.writes.detach(ino).unwrap();
        let why = super::flush::GRANT_ENDED;
        nodes.here.refuse_session(ino, &ws, why).unwrap();
        crate::locks::take_lapsed();
        nodes.here.end_refused(ino, ws, Code::Io);
        assert_eq!(close_one(nodes, fh), Err(Code::Io));
        assert_eq!(close_one(nodes, fh), Ok(()));
    });
}

/// A lock ends and takes the writes while their close waits for another call on the file:
/// nothing is left to publish then, and the close does not say that they are saved.
#[test]
fn a_close_tells_of_writes_that_a_lock_took_while_it_waited() {
    let mut nodes = Nodes::new();
    let closed = nodes.served(|nodes| {
        let (files, ino, here) = (Files::new(&nodes.here), nodes.ino, &nodes.here);
        let fh = files.open(ino);
        files.write(ino, fh, AT as u64, FAILED);
        let op = here.inode_ops.lock(ino);
        std::thread::scope(|scope| {
            let close = scope.spawn(|| close_one(nodes, fh));
            let waits = || {
                let ops = here.watch.ops();
                ops.iter()
                    .any(|op| op.op == "flush" && op.stage == "inode operation lock")
            };
            let started = std::time::Instant::now();
            while !waits() {
                assert!(started.elapsed() < Duration::from_secs(60), "never waits");
                std::thread::sleep(Duration::from_millis(1));
            }
            assert!(here.discard_lock_writes(ino), "setup: nothing to take");
            here.meta.locks().note_discard(ino);
            drop(op);
            close.join().unwrap()
        })
    });
    assert_eq!(closed, Err(Code::Io));
    assert_eq!(nodes.file(), old());
}

/// The kernel writes a page of a mapping back through any descriptor of the file. Its
/// program wrote nothing: it hears once that the page gave way, not at each close.
#[test]
fn a_descriptor_that_a_page_was_written_back_through_tells_of_it_once() {
    let mut nodes = Nodes::new();
    let (hash, bytes) = built_on(&nodes);
    nodes.served(|nodes| {
        let (files, ino) = (Files::new(&nodes.here), nodes.ino);
        let fh = files.open(ino);
        let caller = Caller::new(0, 0, None);
        let page = OpCtx::new(OpKind::Write, &caller).with_page_writeback(true);
        let (at, data) = (AT as u64, WriteData::Borrowed(FAILED));
        Blocking::run(|r| (nodes.here).write(&page, ino, fh, at, data, OpenFlags::WRITE, r))
            .unwrap();
        nodes.s.cache.remove(&hash).unwrap();
        assert_eq!(close_one(nodes, fh), Err(Code::Io), "setup");
        let cache = &nodes.s.cache;
        cache.insert(&hash, &bytes, ChunkState::Dirty).unwrap();
        save_there(nodes, &newer());
        assert_eq!(close_one(nodes, fh), Err(Code::Io), "it gives way");
        assert_eq!(close_one(nodes, fh), Ok(()), "told again");
    });
    assert_eq!(nodes.file(), newer());
}
