//! What a file is after another node has cut it while a session here had it
//! open: as if one of the two had come first. The bytes that were cut do not
//! come back, neither as themselves nor as zeros, unless this session wrote
//! past the cut.

use super::durable_ack_tests::holder_fs;
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{execute_mutate, MutateOp};
use constellation_vfs::FallocateMode;

const CHUNK: u64 = constellation_fs_core::DEFAULT_CHUNK_SIZE as u64;
const OWN: &[u8] = b"written here";

/// Two chunks and a half.
fn content() -> Vec<u8> {
    (0..CHUNK * 5 / 2).map(|i| (i % 251) as u8 + 1).collect()
}

/// `old` with [`OWN`] at `at`; what lies between them is zeros.
fn with_own(mut old: Vec<u8>, at: u64) -> Vec<u8> {
    let at = at as usize;
    let end = at + OWN.len();
    old.resize(old.len().max(end), 0);
    old[at..end].copy_from_slice(OWN);
    old
}

/// [`content`], a session that `changes` it, another node's cut to `size`; then
/// the close.
fn closed_after(size: u64, changes: &dyn Fn(&View, Ino)) -> Vec<u8> {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_node_prefix(1).unwrap();
    let (fs, _dir, _core) = holder_fs(meta.clone(), false);
    let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    fs.do_write(ino, 0, &content()).unwrap();
    fs.flush_inode(ino, false).unwrap();
    changes(&fs, ino);
    let cut = MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(size),
        atime_ns: None,
        mtime_ns: None,
    };
    execute_mutate(&meta, &cut, None).unwrap();
    fs.flush_inode(ino, false).unwrap();
    assert!(!fs.writes.has_session(ino), "not published");
    let read = fs.do_read(ino, 0, 64 << 20).unwrap();
    let read = read.contiguous().unwrap().to_vec();
    let recorded = meta.getattr(ino).unwrap().unwrap().size;
    assert_eq!(recorded, read.len() as u64);
    read
}

fn assert_cut_first(at: u64, size: u64) {
    let mut cut = content();
    cut.truncate(size as usize);
    let expected = with_own(cut, at);
    let is = closed_after(size, &|fs, ino| {
        fs.do_write(ino, at, OWN).unwrap();
    });
    let zeros = is.iter().rev().take_while(|byte| **byte == 0).count();
    assert!(
        is == expected,
        "own write at {at}, cut to {size}: {} bytes, {zeros} zeros at the end, and not {}",
        is.len(),
        expected.len()
    );
}

/// The session has written below the cut only: the file ends at the cut.
#[test]
fn a_cut_elsewhere_stays_a_cut() {
    for size in [CHUNK / 2, CHUNK, CHUNK * 9 / 4] {
        assert_cut_first(3, size);
    }
}

/// To nothing: what the session wrote is all there is.
#[test]
fn a_file_emptied_elsewhere_has_only_what_was_written_here() {
    assert_cut_first(0, 0);
    assert_cut_first(3, 0);
}

/// Its own write lies past the cut: the file reaches to the end of that.
#[test]
fn a_write_past_a_cut_elsewhere_extends_the_file() {
    for size in [0, CHUNK / 2] {
        assert_cut_first(CHUNK + 5, size);
    }
}

/// What `fallocate` makes of the size counts as this session's own without
/// `KEEP_SIZE` only.
#[test]
fn an_allocation_reaches_past_a_cut_elsewhere_unless_it_keeps_the_size() {
    let end = CHUNK * 3 / 2;
    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    for (mode, len) in [
        (FallocateMode::empty(), end),
        (FallocateMode::ZERO_RANGE, end),
        (punch, 9),
    ] {
        let is = closed_after(9, &|fs, ino| {
            fs.do_fallocate(ino, 5, end - 5, mode).unwrap()
        });
        assert_eq!(is.len() as u64, len, "{mode:?}");
        assert!(is[9..].iter().all(|byte| *byte == 0), "{mode:?}");
    }
}

/// Cut elsewhere twice, the first time while the session was being opened: it
/// has the manifest from before that cut and the size from after it. The session
/// cut nothing itself, so the second cut holds too.
#[test]
fn a_session_opened_across_a_cut_has_not_cut_the_file_itself() {
    let meta = Arc::new(Meta::open_in_memory().unwrap());
    meta.set_node_prefix(1).unwrap();
    let (fs, _dir, _core) = holder_fs(meta.clone(), false);
    let ino = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    fs.do_write(ino, 0, &content()).unwrap();
    fs.flush_inode(ino, false).unwrap();
    let before = fs.load_manifest(ino).unwrap();
    let cut = |size| meta.setattr(ino, None, None, None, Some(size), None, None);
    cut(CHUNK * 2).unwrap();
    fs.write_state(&mut fs.writes.lock(ino), ino, &before)
        .unwrap();
    fs.do_write(ino, 0, OWN).unwrap();
    cut(CHUNK).unwrap();
    fs.flush_inode(ino, false).unwrap();
    let read = fs.do_read(ino, 0, 64 << 20).unwrap();
    let mut expected = content();
    expected.truncate(CHUNK as usize);
    let read = read.contiguous().unwrap();
    assert_eq!(read.len(), expected.len());
    assert!(read[..] == with_own(expected, 0));
}
