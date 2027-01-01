//! Bytes the local disk lost after the application wrote them and before
//! they were uploaded (a writeback of the staging file that failed: the
//! kernel gives back older bytes or zeros, and no error). Every path that
//! takes staged bytes answers `EIO`, nothing of them is committed, and the
//! file keeps its last committed content. The tests change the staging
//! file on the disk, as such a disk does.

use super::chunk_image_tests::{evict_clean, pattern, read_all, shared, view, Shared};
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_vfs::{
    Blocking, Caller, Durability, Fh, LockOwner, OpCtx, OpKind, OpenOwner, Vfs, WriteData,
};
use std::cell::{Cell, RefCell};
use std::rc::Rc;

const CHUNK: u32 = 1024 * 1024;
const BLOCK: usize = 4096;

/// Zero every staging file's content on the disk: all the bytes in them.
fn lose_staged_bytes(s: &Shared) {
    let mut files = 0;
    for entry in std::fs::read_dir(s.dir.path().join("staging")).unwrap() {
        let path = entry.unwrap().path();
        let len = std::fs::metadata(&path).unwrap().len();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        std::os::unix::fs::FileExt::write_all_at(&file, &vec![0; len as usize], 0).unwrap();
        files += 1;
    }
    assert!(files > 0, "setup: nothing is staged");
}

/// A file of two chunks, committed, uploaded and out of the cache.
fn committed(s: &Shared, fs: &View, name: &str) -> (Ino, Vec<u8>) {
    let f = s.meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap();
    let old = pattern(2 * CHUNK as usize, 3);
    fs.do_write(f.ino, 0, &old).unwrap();
    fs.flush_inode(f.ino, false).unwrap();
    evict_clean(s);
    (f.ino, old)
}

/// Each path that takes bytes from staging, against the same damage: a
/// dirty chunk whose first two blocks the session wrote.
#[test]
fn every_path_that_takes_staged_bytes_refuses_damaged_ones() {
    type Path = fn(&View, Ino, Ino) -> Result<(), Code>;
    let paths: [(&str, Path); 7] = [
        ("read of the open file", |fs, ino, _| {
            fs.do_read(ino, 0, 2 * BLOCK as u64).map(drop)
        }),
        ("read of a few bytes", |fs, ino, _| {
            fs.do_read(ino, 10, 10).map(drop)
        }),
        ("write into part of a block", |fs, ino, _| {
            fs.do_write(ino, 10, b"x").map(drop)
        }),
        ("zeroing part of a block", |fs, ino, _| {
            fs.do_fallocate(ino, 10, 10, FallocateMode::ZERO_RANGE)
        }),
        // A sequential write past the chunk's end seals it.
        ("seal", |fs, ino, _| {
            let rest = vec![5u8; CHUNK as usize];
            fs.do_write(ino, 2 * BLOCK as u64, &rest).map(drop)
        }),
        ("copy_file_range", |fs, ino, other| {
            let caller = super::copy::CopyCaller {
                fh_out: Fh(0),
                pid: None,
                lock_owner: None,
            };
            fs.copy_range(ino, 0, other, 0, 100, caller, None, None)
                .map(drop)
                .map_err(|(_, code)| code)
        }),
        // Cut inside the chunk: what stays is still damaged.
        ("flush after a truncate", |fs, ino, _| {
            fs.truncate(ino, BLOCK as u64 + 10)?;
            fs.flush_inode(ino, false)
        }),
    ];
    for (what, path) in paths {
        let s = shared();
        let fs = view(&s, "staging", CHUNK, 1 << 30);
        let (ino, old) = committed(&s, &fs, "f");
        let (other, _) = committed(&s, &fs, "other");
        let committed_manifest = fs.load_manifest(ino).unwrap().encode();
        Files::new(&fs).open(ino);
        fs.do_write(ino, 0, &pattern(2 * BLOCK, 9)).unwrap();
        lose_staged_bytes(&s);

        assert_eq!(path(&fs, ino, other), Err(Code::Io), "{what}");
        for _ in 0..2 {
            assert_eq!(fs.flush_inode(ino, false), Err(Code::Io), "{what}: flush");
        }
        assert_eq!(
            fs.load_manifest(ino).unwrap().encode(),
            committed_manifest,
            "{what}: something was committed"
        );
        let damaged = fs.staging_budget.damaged_files();
        assert_eq!((damaged.count, damaged.latest), (1, vec![ino]), "{what}");
        let elsewhere = view(&s, "elsewhere", CHUNK, 1 << 30);
        assert!(
            read_all(&elsewhere, ino) == old,
            "{what}: committed content"
        );
        assert!(read_all(&fs, other) == old, "{what}: another file");
    }
}

/// A read puts the committed chunk a dirty one lies over into staging, too.
/// Its loss loses nothing: every path takes the chunk from the store again,
/// with no error, and the session is good.
#[test]
fn a_damaged_copy_of_the_committed_chunk_is_fetched_again() {
    type Path = fn(&View, Ino) -> Result<(), Code>;
    let gap = 100 * BLOCK as u64;
    let paths: [(&str, Path); 3] = [
        ("read", |fs, ino| {
            fs.do_read(ino, 100 * BLOCK as u64, 10).map(drop)
        }),
        ("write into part of a block", |fs, ino| {
            fs.do_write(ino, 100 * BLOCK as u64 + 5, b"x").map(drop)
        }),
        // (Composed, not committed: a commit that failed afterwards must
        // not find a session that looks damaged.)
        ("flush", |fs, ino| {
            let ws = fs.writes.detach(ino).unwrap();
            let base = fs.load_manifest(ino)?;
            let composed = fs.compose_manifest(&ws, &base, ws.file_len).map(drop);
            fs.writes.reattach(ino, ws);
            composed
        }),
    ];
    for (what, path) in paths {
        let s = shared();
        let fs = view(&s, "staging", CHUNK, 1 << 30);
        let (ino, mut want) = committed(&s, &fs, "f");
        fs.do_write(ino, 0, &[1; BLOCK]).unwrap();
        fs.do_read(ino, gap, 10).unwrap();
        assert!(
            fs.writes.lock(ino)[&ino].staged_base.contains_key(&0),
            "setup: the base is staged"
        );
        lose_staged_bytes(&s);
        // The session's own block is good again; the copy is not.
        fs.do_write(ino, 0, &[2; BLOCK]).unwrap();
        want[..BLOCK].fill(2);
        path(&fs, ino).unwrap_or_else(|code| panic!("{what}: {code:?}"));
        assert!(!fs.writes.is_damaged(ino), "{what}: nothing was lost");
        let copy_kept = fs.writes.lock(ino)[&ino].staged_base.contains_key(&0);
        assert_eq!(copy_kept, what == "flush", "{what}: the damaged copy");
        if what.starts_with("write") {
            want[gap as usize + 5] = b'x';
        }
        assert!(read_all(&fs, ino) == want, "{what}: read");
        assert_eq!(fs.flush_inode(ino, false), Ok(()), "{what}");
        assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
    }
}

/// A write whose two ends fall into lost blocks of the copy, after a read
/// met the damage first, and with a disk that refuses to read: it succeeds,
/// and the rest of both blocks is the committed chunk's.
#[test]
fn a_write_over_a_damaged_copy_needs_nothing_of_it() {
    for refused in [false, true] {
        let s = shared();
        let fs = view(&s, "staging", CHUNK, 1 << 30);
        let (ino, mut want) = committed(&s, &fs, "f");
        let gap = 100 * BLOCK;
        fs.do_write(ino, 0, &[1; BLOCK]).unwrap();
        fs.do_read(ino, gap as u64, 10).unwrap();
        if refused {
            crate::staging::FAIL_READS.with(|f| f.set(true));
        } else {
            lose_staged_bytes(&s);
            fs.do_read(ino, gap as u64, 2 * BLOCK as u64).unwrap();
        }
        let wrote = fs.do_write(ino, gap as u64 + 5, &[2; BLOCK]);
        crate::staging::FAIL_READS.with(|f| f.set(false));
        assert_eq!(wrote, Ok(BLOCK as u32), "refused: {refused}");
        assert!(!fs.writes.is_damaged(ino), "refused: {refused}");
        fs.do_write(ino, 0, &[3; BLOCK]).unwrap();
        want[..BLOCK].fill(3);
        want[gap + 5..gap + 5 + BLOCK].fill(2);
        assert!(read_all(&fs, ino) == want, "refused: {refused}: read");
        assert_eq!(fs.flush_inode(ino, false), Ok(()));
        assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
    }
}

/// The same for a sealed chunk the write puts back into staging: the block
/// given up is not taken for the base's afterwards.
#[test]
fn a_restaged_chunk_lost_at_once_is_not_read_as_zeros() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, mut want) = committed(&s, &fs, "f");
    let run = vec![1u8; CHUNK as usize];
    fs.do_write(ino, BLOCK as u64, &run).unwrap();
    want[BLOCK..BLOCK + run.len()].fill(1);
    assert!(
        fs.writes.lock(ino)[&ino].sealed_base.contains_key(&0),
        "setup: sealed over the base"
    );
    crate::staging::FAIL_READS.with(|f| f.set(true));
    let wrote = fs.do_write(ino, 5, b"x");
    crate::staging::FAIL_READS.with(|f| f.set(false));
    assert_eq!(wrote, Ok(1));
    want[5] = b'x';
    assert!(read_all(&fs, ino) == want, "read");
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
}

/// The log tells a loss of written bytes also when the damage of a harmless
/// copy was logged for the file before.
#[test]
fn a_loss_after_a_damaged_copy_is_reported() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, _) = committed(&s, &fs, "f");
    let reported = || fs.writes.lock(ino)[&ino].staging.loss_reported();
    fs.do_write(ino, 0, &[1; BLOCK]).unwrap();
    fs.do_read(ino, 100 * BLOCK as u64, 10).unwrap();
    lose_staged_bytes(&s);
    fs.do_read(ino, 100 * BLOCK as u64, 10).unwrap();
    assert_eq!(fs.staging_budget.damaged_files().count, 1);
    assert!(!reported(), "nothing was lost");
    assert_eq!(fs.do_read(ino, 0, 10).map(drop), Err(Code::Io));
    assert!(reported());
}

/// The last close of a file nobody wrote to does not wait for the inode's
/// lock (a flush of another view's, or a long read, holds it).
#[test]
fn a_close_without_a_write_session_does_not_wait() {
    let s = shared();
    let fs = Arc::new(view(&s, "staging", CHUNK, 1 << 30));
    let (ino, _) = committed(&s, &fs, "f");
    let (done, is_done) = std::sync::mpsc::channel();
    let op = fs.inode_ops.lock(ino);
    let closing = fs.clone();
    let closer = std::thread::spawn(move || {
        closing.drop_damaged_if_closed(ino);
        done.send(()).unwrap();
    });
    let answer = is_done.recv_timeout(Duration::from_secs(10));
    drop(op);
    closer.join().unwrap();
    assert_eq!(answer, Ok(()));
}

/// A flush that is the first to meet the damaged copy commits the store's
/// bytes, not what the disk gave back.
#[test]
fn a_flush_over_a_damaged_copy_commits_the_stores_bytes() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, mut want) = committed(&s, &fs, "f");
    fs.do_write(ino, 0, &[1; BLOCK]).unwrap();
    fs.do_read(ino, 100 * BLOCK as u64, 10).unwrap();
    lose_staged_bytes(&s);
    fs.do_write(ino, 0, &[2; BLOCK]).unwrap();
    want[..BLOCK].fill(2);
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
}

/// The copy and the session's bytes lost in one block: the store has only
/// the copy.
#[test]
fn a_lost_copy_does_not_excuse_the_written_bytes_beside_it() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, _) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    files.write(ino, fh, 10, &[1; 10]);
    fs.do_read(ino, 0, 5).unwrap();
    lose_staged_bytes(&s);
    assert_eq!(fs.do_read(ino, 10, 5).map(drop), Err(Code::Io));
    fs.do_read(ino, 0, 5).unwrap();
    assert!(
        fs.writes.is_damaged(ino),
        "the copy taken again hides the loss"
    );
    assert_eq!(fs.do_read(ino, 0, 15).map(drop), Err(Code::Io));
    fs.do_read(ino, 0, 5).unwrap();
    assert!(
        fs.writes.is_damaged(ino),
        "a read beside them hides the loss"
    );
    assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    assert_eq!(files.fsync(ino, fh), Err(Code::Io));
}

pub(super) struct Files<'a> {
    fs: &'a View,
    caller: Caller,
}

impl<'a> Files<'a> {
    pub(super) fn new(fs: &'a View) -> Self {
        Self {
            fs,
            caller: Caller::new(0, 0, None),
        }
    }
    const FLAGS: OpenFlags = OpenFlags::WRITE.union(OpenFlags::READ);

    fn cx(&self, kind: OpKind) -> OpCtx<'_> {
        OpCtx::new(kind, &self.caller)
    }

    pub(super) fn open(&self, ino: Ino) -> Fh {
        Blocking::run(|r| {
            self.fs
                .open(&self.cx(OpKind::Open), ino, Self::FLAGS, OpenOwner::NONE, r)
        })
        .unwrap()
        .fh
    }

    pub(super) fn write(&self, ino: Ino, fh: Fh, off: u64, data: &[u8]) {
        Blocking::run(|r| {
            self.fs.write(
                &self.cx(OpKind::Write),
                ino,
                fh,
                off,
                WriteData::Borrowed(data),
                Self::FLAGS,
                r,
            )
        })
        .unwrap();
    }

    pub(super) fn fsync(&self, ino: Ino, fh: Fh) -> Result<(), Code> {
        Blocking::run(|r| {
            self.fs
                .fsync(&self.cx(OpKind::Fsync), ino, fh, Durability::Local, r)
        })
        .map_err(|e| e.code())
    }

    /// By path: no descriptor.
    pub(super) fn truncate(&self, ino: Ino, size: u64) -> Result<(), Code> {
        let set = constellation_vfs::SetAttr {
            size: Some(size),
            ..Default::default()
        };
        Blocking::run(|r| {
            self.fs
                .setattr(&self.cx(OpKind::Setattr), ino, None, &set, r)
        })
        .map(drop)
        .map_err(|e| e.code())
    }

    pub(super) fn sync_view(&self) -> Result<(), Code> {
        Blocking::run(|r| self.fs.sync_view(&self.cx(OpKind::SyncView), r)).map_err(|e| e.code())
    }

    /// `close(2)`: its answer is the `flush`'s; the `release` follows.
    pub(super) fn close(&self, ino: Ino, fh: Fh) -> Result<(), Code> {
        let answer = Blocking::run(|r| {
            self.fs
                .flush(&self.cx(OpKind::Flush), ino, fh, LockOwner(0), r)
        })
        .map_err(|e| e.code());
        let _ = Blocking::run(|r| {
            self.fs
                .release(&self.cx(OpKind::Release), ino, fh, Self::FLAGS, None, r)
        });
        answer
    }
}

/// Every descriptor learns it, also when a `syncfs` met the damage first;
/// it does not go away by asking again. After the last close the file is
/// its last committed content, writable as any other. Another file with
/// writes of its own is published meanwhile.
#[test]
fn every_descriptor_learns_of_lost_bytes_and_the_file_keeps_its_content() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, old) = committed(&s, &fs, "f");
    let (other, _) = committed(&s, &fs, "other");
    let (one, two) = (files.open(ino), files.open(ino));
    files.write(ino, one, 0, &[1; 3 * BLOCK]);
    lose_staged_bytes(&s);
    let o = files.open(other);
    files.write(other, o, 0, &[2; BLOCK]);

    assert_eq!(files.sync_view(), Err(Code::Io));
    assert_eq!(files.fsync(other, o), Ok(()));
    assert_eq!(files.close(other, o), Ok(()));
    assert_eq!(read_all(&fs, other)[..BLOCK], [2; BLOCK]);

    assert!(
        !fs.handover_blockers().is_empty(),
        "a handover would lose the EIO"
    );
    assert_eq!(files.fsync(ino, one), Err(Code::Io));
    assert_eq!(files.fsync(ino, one), Err(Code::Io));
    assert_eq!(files.fsync(ino, two), Err(Code::Io));
    assert_eq!(files.close(ino, one), Err(Code::Io));
    assert_eq!(files.close(ino, two), Err(Code::Io));

    assert!(!fs.writes.has_session(ino), "the lost writes stay");
    assert!(fs.handover_blockers().is_empty());
    assert!(read_all(&fs, ino) == old, "the last committed content");
    let again = files.open(ino);
    files.write(ino, again, 0, &[4; BLOCK]);
    assert_eq!(files.fsync(ino, again), Ok(()));
    assert_eq!(files.close(ino, again), Ok(()));
    assert_eq!(read_all(&fs, ino)[..BLOCK], [4; BLOCK]);
}

/// The lost blocks written again whole, the file is published, with the
/// writes the disk kept.
#[test]
fn writing_the_lost_blocks_again_publishes_the_file() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, mut want) = committed(&s, &fs, "f");
    Files::new(&fs).open(ino);
    fs.do_write(ino, 0, &[1; 2 * BLOCK]).unwrap();
    lose_staged_bytes(&s);
    fs.do_write(ino, 8 * BLOCK as u64, &[6; BLOCK]).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Err(Code::Io));
    fs.do_write(ino, 0, &[2; 2 * BLOCK]).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    want[..2 * BLOCK].fill(2);
    want[8 * BLOCK..9 * BLOCK].fill(6);
    let elsewhere = view(&s, "elsewhere", CHUNK, 1 << 30);
    assert!(read_all(&elsewhere, ino) == want);
}

/// A disk that cannot read the staged bytes back is the same loss: the
/// session stays through a flush that fails for it, so a `syncfs` cannot
/// take the writer's `EIO`. A disk that reads them again publishes them.
#[test]
fn staged_bytes_the_disk_cannot_read_are_not_dropped_by_the_first_flush() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, old) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    crate::staging::FAIL_READS.with(|f| f.set(true));
    assert_eq!(files.sync_view(), Err(Code::Io));
    assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    assert_eq!(fs.staging_budget.damaged_files().count, 1);
    crate::staging::FAIL_READS.with(|f| f.set(false));
    assert_eq!(files.fsync(ino, fh), Ok(()));
    assert!(!fs.writes.is_damaged(ino));
    assert_eq!(files.close(ino, fh), Ok(()));
    let got = read_all(&fs, ino);
    assert!(got[..BLOCK] == [1; BLOCK] && got[BLOCK..] == old[BLOCK..]);
}

/// A program that does not write the lost bytes again gets rid of them by
/// cutting them off: the rest is published.
#[test]
fn cutting_the_lost_bytes_off_publishes_the_rest() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, old) = committed(&s, &fs, "f");
    Files::new(&fs).open(ino);
    let cut = 8 * BLOCK as u64;
    fs.do_write(ino, cut, &[1; BLOCK]).unwrap();
    lose_staged_bytes(&s);
    assert_eq!(fs.flush_inode(ino, false), Err(Code::Io));
    fs.truncate(ino, cut).unwrap();
    // The cut block is written again in part: over zeros.
    fs.do_write(ino, cut + 50, &[3; 100]).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    let mut want = old[..8 * BLOCK].to_vec();
    want.resize(8 * BLOCK + 50, 0);
    want.resize(8 * BLOCK + 150, 3);
    assert!(read_all(&fs, ino) == want);
}

/// A file shorter than a block has no whole block to write: writing all it
/// holds is enough.
#[test]
fn writing_all_of_a_short_file_again_publishes_it() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, _) = committed(&s, &fs, "f");
    fs.truncate(ino, 100).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    Files::new(&fs).open(ino);
    fs.do_write(ino, 0, &[1; 100]).unwrap();
    lose_staged_bytes(&s);
    assert_eq!(fs.flush_inode(ino, false), Err(Code::Io));
    assert_eq!(fs.do_write(ino, 0, &[2; 99]).map(|_| ()), Err(Code::Io));
    fs.do_write(ino, 0, &[2; 100]).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    assert!(read_all(&fs, ino) == [2; 100]);
}

/// A file that never had committed content is empty after the last close.
#[test]
fn a_new_file_that_lost_its_bytes_is_empty_after_the_last_close() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let ino = s.meta.create(ROOT_INO, "new", 0o644, 0, 0).unwrap().ino;
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    assert!(!fs.writes.is_damaged(ino));
    assert!(read_all(&fs, ino).is_empty());
}

/// A file opened again while its last close is still letting go of the
/// damaged session: what the new descriptor wrote is its own. The bytes
/// joined the session, so its `fsync` answers `EIO` (never a success for
/// bytes that are gone), until it writes the lost block again.
#[test]
fn the_last_close_does_not_take_a_new_openers_writes() {
    let s = shared();
    let fs = Arc::new(view(&s, "staging", CHUNK, 1 << 30));
    let files = Files::new(&fs);
    let (ino, mut want) = committed(&s, &fs, "f");
    let first = files.open(ino);
    files.write(ino, first, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    let second = Rc::new(Cell::new(None));
    let (hook_fs, hook_second) = (fs.clone(), second.clone());
    super::ops::AFTER_LAST_CLOSE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let files = Files::new(&hook_fs);
            let fh = files.open(ino);
            files.write(ino, fh, 8 * BLOCK as u64, &[2; BLOCK]);
            hook_second.set(Some(fh));
        }));
    });
    assert_eq!(files.close(ino, first), Err(Code::Io));
    let second = second.get().expect("the hook ran");
    assert_eq!(files.fsync(ino, second), Err(Code::Io));
    files.write(ino, second, 0, &[3; BLOCK]);
    assert_eq!(files.fsync(ino, second), Ok(()));
    want[..BLOCK].fill(3);
    want[8 * BLOCK..9 * BLOCK].fill(2);
    assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
    assert_eq!(files.close(ino, second), Ok(()));
}

/// The last close waits for a flush that has the session detached, and
/// only then judges it.
#[test]
fn the_last_close_waits_for_a_flush_in_flight() {
    let s = shared();
    let fs = Arc::new(view(&s, "staging", CHUNK, 1 << 30));
    let files = Files::new(&fs);
    let (ino, _) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    let flusher = Rc::new(RefCell::new(None));
    let (hook_fs, hook_flusher) = (fs.clone(), flusher.clone());
    super::ops::AFTER_LAST_CLOSE.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let (detached, is_detached) = std::sync::mpsc::channel();
            *hook_flusher.borrow_mut() = Some(std::thread::spawn(move || {
                let _op = hook_fs.inode_ops.lock(ino);
                let ws = hook_fs.writes.detach(ino).expect("the damaged session");
                detached.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
                hook_fs.writes.reattach(ino, ws);
            }));
            is_detached.recv().unwrap();
        }));
    });
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    flusher.borrow_mut().take().unwrap().join().unwrap();
    assert!(!fs.writes.has_session(ino), "the damaged session stayed");
}

/// The close failed for another reason, and only a `syncfs` after it finds
/// the damage: no close will come any more, so the session goes then.
#[test]
fn damage_found_with_no_descriptor_open_ends_the_session() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, old) = committed(&s, &fs, "f");
    // Left by a close whose commit was refused.
    fs.do_write(ino, 0, &[1; BLOCK]).unwrap();
    lose_staged_bytes(&s);
    assert_eq!(files.sync_view(), Err(Code::Io));
    assert_eq!(files.sync_view(), Ok(()));
    assert!(fs.handover_blockers().is_empty());
    assert!(read_all(&fs, ino) == old);
}

/// An unlinked file has nothing to publish, so its `fsync` reads nothing
/// back and answers 0 while nobody has met the damage. The read that meets
/// it answers `EIO`, and `fsync` and close do from then on.
#[test]
fn an_unlinked_open_file_reports_its_lost_bytes() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, _) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    s.meta.unlink(ROOT_INO, "f").unwrap();
    assert_eq!(files.fsync(ino, fh), Ok(()), "setup: unlinked, not damaged");
    lose_staged_bytes(&s);
    assert_eq!(files.fsync(ino, fh), Ok(()), "nobody met the damage");
    assert_eq!(fs.do_read(ino, 0, 10).map(drop), Err(Code::Io));
    for _ in 0..2 {
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    }
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    assert!(!fs.writes.has_session(ino));
}

/// The lock grant ended before the damaged writes were published: they are
/// discarded, as any are (another node may hold the lock by now), but
/// `EIO` stays, for every descriptor, until the last close.
#[test]
fn writes_discarded_with_their_lock_grant_still_answer_eio() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, old) = committed(&s, &fs, "f");
    let (one, two) = (files.open(ino), files.open(ino));
    files.write(ino, one, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    assert_eq!(files.fsync(ino, one), Err(Code::Io));
    assert!(fs.discard_lock_writes(ino));
    assert!(
        read_all(&fs, ino) == old,
        "no lost or discarded byte is read"
    );
    for fh in [one, one, two] {
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    }
    assert!(!fs.handover_blockers().is_empty());
    // What is written since is published all the same.
    files.write(ino, one, 0, &[2; BLOCK]);
    assert_eq!(files.fsync(ino, one), Err(Code::Io));
    assert_eq!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino)[0], 2);
    assert_eq!(files.close(ino, one), Err(Code::Io));
    assert_eq!(files.close(ino, two), Err(Code::Io));
    assert!(fs.handover_blockers().is_empty());
    let again = files.open(ino);
    assert_eq!(files.fsync(ino, again), Ok(()));
    assert_eq!(files.close(ino, again), Ok(()));
}

/// The bytes were good when the flush composed its image, and are lost when
/// it composes again over what another node committed meanwhile.
#[test]
fn damage_met_by_a_rebase_commits_nothing() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let other = view(&s, "elsewhere", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, mut want) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    let ws = fs.writes.detach(ino).unwrap();
    let base = fs.load_manifest(ino).unwrap();
    let (manifest, dirty) = fs.compose_manifest(&ws, &base, ws.file_len).unwrap();
    other.do_write(ino, 8 * BLOCK as u64, &[2; BLOCK]).unwrap();
    other.flush_inode(ino, false).unwrap();
    want[8 * BLOCK..9 * BLOCK].fill(2);
    lose_staged_bytes(&s);
    let Err(failed) = fs.finish_flush(ino, ws, base, manifest, dirty, false, false) else {
        panic!("committed");
    };
    assert_eq!(failed.errno, Code::Io);
    fs.writes
        .reattach(ino, *failed.ws.expect("the session is kept"));
    assert!(
        read_all(&other, ino) == want,
        "the other node's commit stands"
    );
    assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    assert_eq!(files.close(ino, fh), Err(Code::Io));
}

/// Staging half full, a write also seals older chunks. One of them damaged:
/// the write answers `EIO`, its own bytes are staged, nothing is sealed of
/// the damaged chunk, and writing that one again ends it.
#[test]
fn a_seal_under_pressure_refuses_a_damaged_chunk() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 4 * u64::from(CHUNK));
    let files = Files::new(&fs);
    let (ino, mut want) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    let second = u64::from(CHUNK);
    files.write(ino, fh, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    assert_eq!(fs.do_write(ino, second, &[2; BLOCK]), Err(Code::Io));
    assert!(!fs.writes.lock(ino)[&ino].sealed.contains_key(&0));
    assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    files.write(ino, fh, 0, &[3; BLOCK]);
    assert_eq!(files.fsync(ino, fh), Ok(()));
    want[..BLOCK].fill(3);
    want[CHUNK as usize..CHUNK as usize + BLOCK].fill(2);
    assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == want);
}

/// `fsync`s against the writes that heal the file: each answers `EIO` or
/// publishes a content some write left, and the last publishes the end.
#[test]
fn flushes_race_with_the_writes_that_heal() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, old) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    let elsewhere = view(&s, "elsewhere", CHUNK, 1 << 30);
    for round in 1..30u8 {
        files.write(ino, fh, 0, &[round; 4 * BLOCK]);
        lose_staged_bytes(&s);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for block in 0..4 {
                    fs.do_write(ino, block * BLOCK as u64, &[round | 0x80; BLOCK])
                        .unwrap();
                }
            });
            scope.spawn(|| {
                for _ in 0..4 {
                    let _ = fs.flush_inode(ino, false);
                }
            });
        });
        assert_eq!(files.fsync(ino, fh), Ok(()), "round {round}: healed");
        let got = read_all(&elsewhere, ino);
        assert!(
            got[..4 * BLOCK] == [round | 0x80; 4 * BLOCK],
            "round {round}"
        );
        assert!(got[4 * BLOCK..] == old[4 * BLOCK..], "round {round}");
    }
    assert_eq!(files.close(ino, fh), Ok(()));
}

/// The size is committed at once, apart from the bytes: a file grown first
/// and then written has, after the last close, the new size and zeros
/// where the lost bytes were (as after any flush that failed).
#[test]
fn a_size_set_before_the_loss_stays() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let files = Files::new(&fs);
    let (ino, mut want) = committed(&s, &fs, "f");
    let fh = files.open(ino);
    want.resize(want.len() + BLOCK, 0);
    let (end, size) = (want.len() - BLOCK, want.len() as u64);
    fs.truncate(ino, size).unwrap();
    s.meta
        .setattr(ino, None, None, None, Some(size), None, None)
        .unwrap();
    files.write(ino, fh, end as u64, &[1; BLOCK]);
    lose_staged_bytes(&s);
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    assert_eq!(s.meta.getattr(ino).unwrap().unwrap().size, size);
    assert!(read_all(&fs, ino) == want);
}

/// Two mounts of one node stage in the same directory: a session of one on a
/// file the other is writing leaves the other's staged bytes alone.
#[test]
fn two_views_writing_one_file_keep_their_staged_bytes() {
    let s = shared();
    let a = view(&s, "staging", CHUNK, 1 << 30);
    let b = view(&s, "staging", CHUNK, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let data = pattern(4 * BLOCK, 3);
    a.do_write(ino, 0, &data[..2 * BLOCK]).unwrap();
    b.do_write(ino, 2 * BLOCK as u64, &data[2 * BLOCK..])
        .unwrap();
    // Both files are there, each session's own.
    let dir = s.dir.path().join("staging");
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 2);
    assert!(read_all(&a, ino) == data[..2 * BLOCK]);
    a.do_write(ino, 0, &data[..BLOCK]).unwrap();
    assert!(read_all(&b, ino)[2 * BLOCK..] == data[2 * BLOCK..]);
    let (files_a, files_b) = (Files::new(&a), Files::new(&b));
    let (fh_a, fh_b) = (files_a.open(ino), files_b.open(ino));
    assert_eq!(files_a.fsync(ino, fh_a), Ok(()));
    assert_eq!(files_b.fsync(ino, fh_b), Ok(()));
    assert!(read_all(&view(&s, "elsewhere", CHUNK, 1 << 30), ino) == data);
}

/// Staging files an earlier process left and nobody could clear: a write
/// takes the next free name, and leaves them as they are.
#[test]
fn a_staging_file_left_behind_is_neither_cut_nor_in_the_way() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let dir = s.dir.path().join("staging");
    std::fs::create_dir_all(&dir).unwrap();
    // More names than the tests that run beside this one can use up.
    let first = crate::staging::next_gen();
    let left: Vec<_> = (first..first + 5000)
        .map(|gen| dir.join(format!("{ino}.{gen}")))
        .collect();
    for path in &left {
        std::fs::write(path, b"left").unwrap();
    }
    let data = pattern(BLOCK, 4);
    fs.do_write(ino, 0, &data).unwrap();
    assert!(crate::staging::next_gen() > first + 5000, "setup: not met");
    assert!(read_all(&fs, ino) == data);
    for path in &left {
        assert_eq!(std::fs::read(path).unwrap(), b"left");
    }
    fs.flush_inode(ino, false).unwrap();
    assert!(read_all(&fs, ino) == data);
}
