//! Another node's commit that arrives while this node looks a file up: what is
//! read, copied or sought is the file before it or after it, never the older
//! content with the newer size.

use super::chunk_image_tests::{pattern, read_all, shared, view, Shared};
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_vfs::{FallocateMode, SeekWhence};

const CHUNK: usize = 16;

/// A file of four chunks, read `here` and changed `there`, on one replica: a
/// commit there is applied here at once.
struct Nodes {
    s: Shared,
    here: View,
    there: Arc<View>,
    ino: Ino,
}

fn old() -> Vec<u8> {
    pattern(4 * CHUNK, 5)
}

fn new() -> Vec<u8> {
    pattern(7 * CHUNK, 90)
}

fn commit(fs: &View, ino: Ino, data: &[u8]) {
    fs.do_write(ino, 0, data).unwrap();
    fs.flush_inode(ino, false).unwrap();
}

fn nodes() -> Nodes {
    let s = shared();
    let here = view(&s, "staging-here", CHUNK as u32, 1 << 30);
    let there = Arc::new(view(&s, "staging-there", CHUNK as u32, 1 << 30));
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    commit(&there, ino, &old());
    Nodes {
        s,
        here,
        there,
        ino,
    }
}

/// `then`, at this thread's next read of `what` in the store.
fn before_read(what: &'static str, then: impl FnOnce() + 'static) {
    constellation_meta::run_before_read_on_this_thread_for_tests(what, Box::new(then));
}

/// The reads of the store that a commit can arrive before.
const READS: [&str; 2] = ["getattr", "manifest"];

/// `op` here, with the commit of [`new`] arriving before its first read of
/// each kind.
fn overtaken<T>(op: impl Fn(&View, Ino) -> T) -> Vec<T> {
    READS
        .map(|what| {
            let n = nodes();
            let (there, ino) = (n.there.clone(), n.ino);
            before_read(what, move || commit(&there, ino, &new()));
            let got = op(&n.here, n.ino);
            before_read(what, || {});
            got
        })
        .into()
}

#[test]
fn a_read_that_a_commit_overtakes_is_of_one_version() {
    for (got, what) in overtaken(read_all).into_iter().zip(READS) {
        assert!(got == old() || got == new(), "before {what}: {got:?}");
    }
}

#[test]
fn a_seek_that_a_commit_overtakes_is_of_one_version() {
    let past = 4 * CHUNK as u64 + 6;
    let hole = |fs: &View, ino| fs.seek_sparse(ino, past, SeekWhence::Hole);
    for (got, what) in overtaken(hole).into_iter().zip(READS) {
        let of_old = got == Err(Code::NoDeviceOrAddress);
        assert!(of_old || got == Ok(7 * CHUNK as i64), "{what}: {got:?}");
    }
}

/// The source is emptied and written anew between two steps of a copy, the
/// second commit arriving while the next step looks the source up. That step
/// copies what a read answers: bytes of the new file, or none.
#[test]
fn a_copy_that_a_commit_overtakes_writes_no_zeros() {
    for what in READS {
        let n = nodes();
        let to = n.s.meta.create(ROOT_INO, "to", 0o644, 0, 0).unwrap().ino;
        let (there, ino) = (n.there.clone(), n.ino);
        let mut armed = false;
        super::copy::AFTER_STEP.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move |_| {
                if std::mem::replace(&mut armed, true) {
                    return;
                }
                there.truncate(ino, 0).unwrap();
                there.flush_inode(ino, false).unwrap();
                let there = there.clone();
                before_read(what, move || commit(&there, ino, &new()));
            }));
        });
        let caller = super::copy::CopyCaller {
            fh_out: constellation_vfs::Fh(0),
            pid: None,
            lock_owner: None,
        };
        let copied = n
            .here
            .copy_range(ino, 0, to, 0, 4 * CHUNK as u64, caller, None, None);
        super::copy::AFTER_STEP.with(|hook| *hook.borrow_mut() = None);
        before_read(what, || {});
        let copied = copied.unwrap() as usize;
        assert!(copied >= CHUNK, "nothing copied before the commits");
        let mut expected = old()[..CHUNK].to_vec();
        expected.extend_from_slice(&new()[CHUNK..copied]);
        assert_eq!(read_all(&n.here, to), expected, "before {what}");
    }
}

/// A closed file of a scratch directory has its content list there and no
/// attributes that other nodes see: its length is the list's.
#[test]
fn a_closed_scratch_file_reads_and_seeks_by_its_list() {
    let n = nodes();
    let dir = n.s.meta.mkdir(ROOT_INO, "s", 0o755, 0, 0).unwrap().ino;
    let set = constellation_meta::SetXattrMode::Set;
    n.s.meta
        .set_xattr(dir, constellation_meta::SCRATCH_XATTR, b"1", set)
        .unwrap();
    let ino = n.s.meta.allocate_ino(dir).unwrap();
    n.s.meta.scratch_create(dir, "f", ino, 0o644, 0, 0).unwrap();
    commit(&n.here, ino, &old());
    assert_eq!(read_all(&n.here, ino), old());
    let hole = n.here.seek_sparse(ino, 0, SeekWhence::Hole);
    assert_eq!(hole, Ok(4 * CHUNK as i64));
}

/// Another node appends while an allocation here is under way: nothing of the
/// append is cut off, wherever it arrives.
#[test]
fn an_allocation_that_an_append_overtakes_cuts_nothing() {
    let end = 5 * CHUNK as u64;
    for first in READS {
        for second in READS {
            let n = nodes();
            let (there, ino) = (n.there.clone(), n.ino);
            let appended = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let append = {
                let appended = appended.clone();
                move || {
                    if !appended.swap(true, std::sync::atomic::Ordering::SeqCst) {
                        let at = 4 * CHUNK;
                        there.do_write(ino, at as u64, &new()[at..]).unwrap();
                        there.flush_inode(ino, false).unwrap();
                    }
                }
            };
            let arrives = append.clone();
            before_read(first, move || before_read(second, arrives));
            n.here
                .do_fallocate(ino, 0, end, FallocateMode::empty())
                .unwrap();
            for what in READS {
                before_read(what, || {});
            }
            append();
            n.here.flush_inode(ino, false).unwrap();
            let mut expected = old();
            expected.extend_from_slice(&new()[4 * CHUNK..]);
            let got = read_all(&n.here, ino);
            assert_eq!(got, expected, "after {first}, before {second}");
        }
    }
}

/// Another node cuts the file while a hole is punched or a range is zeroed
/// here: what it cut off does not come back, with `KEEP_SIZE` the length
/// neither. Of a `truncate` the size alone may be there yet; it arrives
/// between the look at the file and the start of the write session.
#[test]
fn a_hole_that_a_truncate_overtakes_brings_nothing_back() {
    let left = CHUNK as u64;
    for mode in [FallocateMode::PUNCH_HOLE, FallocateMode::ZERO_RANGE] {
        for size_alone in [true, false] {
            let n = nodes();
            let (there, meta, ino) = (n.there.clone(), n.s.meta.clone(), n.ino);
            let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let cuts = cut.clone();
            before_read("manifest", move || {
                before_read("getattr", move || {
                    if size_alone {
                        meta.setattr(ino, None, None, None, Some(left), None, None)
                            .unwrap();
                    } else {
                        there.truncate(ino, left).unwrap();
                        there.flush_inode(ino, false).unwrap();
                    }
                    cuts.store(true, std::sync::atomic::Ordering::SeqCst);
                })
            });
            n.here
                .do_fallocate(ino, 0, 4, mode | FallocateMode::KEEP_SIZE)
                .unwrap();
            for what in READS {
                before_read(what, || {});
            }
            assert!(cut.load(std::sync::atomic::Ordering::SeqCst));
            n.here.flush_inode(ino, false).unwrap();
            let mut expected = old()[..CHUNK].to_vec();
            expected[..4].fill(0);
            let got = read_all(&n.here, ino);
            assert_eq!(got, expected, "{mode:?}, size alone: {size_alone}");
        }
    }
}

/// The same in a file that a truncate has made longer than its content: cut
/// there, but not below the content, it keeps its manifest, so nothing at the
/// commit here tells of the cut.
#[test]
fn a_hole_that_a_cut_above_the_content_overtakes_leaves_the_cut() {
    let (long, cut_to) = (6 * CHUNK, 5 * CHUNK);
    for mode in [FallocateMode::PUNCH_HOLE, FallocateMode::ZERO_RANGE] {
        let n = nodes();
        let (meta, ino) = (n.s.meta.clone(), n.ino);
        let set_size = move |size: usize| {
            meta.setattr(ino, None, None, None, Some(size as u64), None, None)
                .unwrap();
        };
        set_size(long);
        let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let cuts = cut.clone();
        before_read("manifest", move || {
            before_read("getattr", move || {
                set_size(cut_to);
                cuts.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        });
        n.here
            .do_fallocate(ino, 0, 4, mode | FallocateMode::KEEP_SIZE)
            .unwrap();
        for what in READS {
            before_read(what, || {});
        }
        assert!(cut.load(std::sync::atomic::Ordering::SeqCst));
        n.here.flush_inode(ino, false).unwrap();
        let mut expected = old();
        expected[..4].fill(0);
        expected.resize(cut_to, 0);
        assert_eq!(read_all(&n.here, ino), expected, "{mode:?}");
    }
}
