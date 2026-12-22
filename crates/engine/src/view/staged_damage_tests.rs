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

/// The base a read staged in a dirty chunk's gaps is staged like any other
/// bytes: damaged, neither a read nor the flush takes it.
#[test]
fn a_damaged_staged_base_is_refused() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK, 1 << 30);
    let (ino, old) = committed(&s, &fs, "f");
    fs.do_write(ino, 0, &pattern(BLOCK, 9)).unwrap();
    let gap = 100 * BLOCK as u64;
    fs.do_read(ino, gap, 10).unwrap();
    assert!(
        fs.writes.lock(ino)[&ino].staged_base.contains_key(&0),
        "setup: the base is staged"
    );
    evict_clean(&s);
    lose_staged_bytes(&s);
    assert_eq!(fs.do_read(ino, gap, 10).map(drop), Err(Code::Io));
    // Written again whole: only the base's bytes are damaged now.
    fs.do_write(ino, 0, &pattern(BLOCK, 9)).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Err(Code::Io));
    let elsewhere = view(&s, "elsewhere", CHUNK, 1 << 30);
    assert!(read_all(&elsewhere, ino) == old);
}

struct Files<'a> {
    fs: &'a View,
    caller: Caller,
}

impl Files<'_> {
    const FLAGS: OpenFlags = OpenFlags::WRITE.union(OpenFlags::READ);

    fn cx(&self, kind: OpKind) -> OpCtx<'_> {
        OpCtx::new(kind, &self.caller)
    }

    fn open(&self, ino: Ino) -> Fh {
        Blocking::run(|r| {
            self.fs
                .open(&self.cx(OpKind::Open), ino, Self::FLAGS, OpenOwner::NONE, r)
        })
        .unwrap()
        .fh
    }

    fn write(&self, ino: Ino, fh: Fh, off: u64, data: &[u8]) {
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

    fn fsync(&self, ino: Ino, fh: Fh) -> Result<(), Code> {
        Blocking::run(|r| {
            self.fs
                .fsync(&self.cx(OpKind::Fsync), ino, fh, Durability::Local, r)
        })
        .map_err(|e| e.code())
    }

    fn sync_view(&self) -> Result<(), Code> {
        Blocking::run(|r| self.fs.sync_view(&self.cx(OpKind::SyncView), r)).map_err(|e| e.code())
    }

    /// `close(2)`: its answer is the `flush`'s; the `release` follows.
    fn close(&self, ino: Ino, fh: Fh) -> Result<(), Code> {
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
    let files = Files {
        fs: &fs,
        caller: Caller::new(0, 0, None),
    };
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
    let files = Files {
        fs: &fs,
        caller: Caller::new(0, 0, None),
    };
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
    fs.do_write(ino, 8 * BLOCK as u64, &[1; BLOCK]).unwrap();
    lose_staged_bytes(&s);
    assert_eq!(fs.flush_inode(ino, false), Err(Code::Io));
    fs.truncate(ino, 8 * BLOCK as u64).unwrap();
    assert_eq!(fs.flush_inode(ino, false), Ok(()));
    assert!(read_all(&fs, ino) == old[..8 * BLOCK]);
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
    let files = Files {
        fs: &fs,
        caller: Caller::new(0, 0, None),
    };
    let ino = s.meta.create(ROOT_INO, "new", 0o644, 0, 0).unwrap().ino;
    let fh = files.open(ino);
    files.write(ino, fh, 0, &[1; BLOCK]);
    lose_staged_bytes(&s);
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    assert!(!fs.writes.is_damaged(ino));
    assert!(read_all(&fs, ino).is_empty());
}
