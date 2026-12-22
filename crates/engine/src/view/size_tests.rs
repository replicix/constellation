//! A file whose size is not its manifest's length: a `truncate` that another
//! node or another mount made is in the inode's row at once, and in the
//! manifest only once a flush publishes one. Every call must go by the size.
//!
//! Each case runs the same calls on a view and on a file of the host
//! (`TMPDIR`'s file system) and compares size, bytes and, where no space was
//! allocated, `SEEK_DATA` / `SEEK_HOLE`.

use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_vfs::{
    Blocking, CopyFlags, Fh, LockOwner, Name, OpCtx, OpKind, OpenOwner, RenameFlags, SetAttr, Vfs,
    VfsResult, WriteData,
};
use std::os::fd::AsRawFd;
use std::os::unix::fs::FileExt;

const CS: u64 = 64 << 10;

#[derive(Clone, Copy, Debug)]
enum By {
    /// `ftruncate` on the open file.
    Fd,
    /// `truncate` through this mount with the file closed.
    Path,
    /// Another node's or mount's: the inode's row alone changes here.
    Row,
}

#[derive(Clone, Copy, Debug)]
enum Call {
    Truncate(By, u64),
    Fallocate(FallocateMode, u64, u64),
    Append(u64),
    Write(u64, u64),
    /// `copy_file_range` of the whole file and of its end to a new file.
    Copy,
    /// Close (what is pending is committed).
    Close,
}

/// One view for all the cases of a test: each has its own file.
struct Mount {
    view: View,
    meta: Arc<Meta>,
    caller: Caller,
    files: std::cell::Cell<u32>,
    _dir: tempfile::TempDir,
}

impl Mount {
    fn new() -> Mount {
        let meta = Arc::new(Meta::open_in_memory().unwrap());
        let (view, dir, _cache) =
            super::quota_tests::test_fs_with(meta.clone(), CS as u32, |root| {
                DiskCache::open(root, 1 << 30).unwrap()
            });
        Mount {
            view,
            meta,
            caller: Caller::new(1000, 1000, None),
            files: std::cell::Cell::new(0),
            _dir: dir,
        }
    }

    /// The first `lseek` of `ino` that answers otherwise than `want`.
    fn seeks_differ(&self, ino: Ino, want: &Seeks) -> Option<String> {
        let size = Blocking::run(|r| {
            let cx = OpCtx::new(OpKind::Getattr, &self.caller);
            self.view.getattr(&cx, ino, None, r)
        })
        .unwrap()
        .size;
        want.iter().find_map(|&(off, data, want)| {
            let whence = if data {
                SeekWhence::Data
            } else {
                SeekWhence::Hole
            };
            let cx = OpCtx::new(OpKind::Seek, &self.caller);
            let got = Blocking::run(|r| self.view.seek(&cx, ino, Fh(0), off, whence, r));
            let got = match got {
                Ok(at) if data => Some(at),
                Ok(at) => Some(at.next_multiple_of(CS).min(size)),
                Err(e) if e.code() == Code::NoDeviceOrAddress => None,
                Err(e) => return Some(format!("{whence:?} from {off}: {e:?}")),
            };
            (got != want).then(|| format!("{whence:?} from {off}: {got:?}, not {want:?}"))
        })
    }
}

/// `(offset, SEEK_DATA?, the answer; None for ENXIO)`.
type Seeks = Vec<(u64, bool, Option<u64>)>;

struct Pair<'m> {
    mount: &'m Mount,
    ino: Ino,
    fh: Option<Fh>,
    local: std::fs::File,
}

impl Pair<'_> {
    /// Both files are there, and nothing was ever written to them.
    fn empty(mount: &Mount) -> Pair<'_> {
        let mut pair = Pair {
            mount,
            ino: 0,
            fh: None,
            local: tempfile::tempfile().unwrap(),
        };
        let (ino, fh) = pair.create();
        (pair.ino, pair.fh) = (ino, Some(fh));
        pair.close();
        pair
    }

    /// Both files hold `len` nonzero bytes, closed.
    fn new(mount: &Mount, len: u64) -> Pair<'_> {
        let mut pair = Pair::empty(mount);
        pair.write(0, len);
        pair.close();
        pair
    }

    fn cx(&self, kind: OpKind) -> OpCtx<'_> {
        OpCtx::new(kind, &self.mount.caller)
    }

    fn create(&self) -> (Ino, Fh) {
        let files = &self.mount.files;
        files.set(files.get() + 1);
        let name = format!("f{}", files.get());
        let flags = OpenFlags::READ | OpenFlags::WRITE;
        let cx = self.cx(OpKind::Create);
        let (e, o) = Blocking::run(|r| {
            let name = Name::new(&name);
            self.mount
                .view
                .create(&cx, ROOT_INO, name, 0o100644, flags, OpenOwner::NONE, r)
        })
        .unwrap();
        (e.attr.ino, o.fh)
    }

    fn fh(&mut self) -> Fh {
        if let Some(fh) = self.fh {
            return fh;
        }
        let flags = OpenFlags::READ | OpenFlags::WRITE;
        let cx = self.cx(OpKind::Open);
        let opened = Blocking::run(|r| {
            self.mount
                .view
                .open(&cx, self.ino, flags, OpenOwner::NONE, r)
        })
        .unwrap();
        self.fh = Some(opened.fh);
        opened.fh
    }

    fn close_of(&self, ino: Ino, fh: Fh) {
        let cx = self.cx(OpKind::Flush);
        Blocking::run(|r| self.mount.view.flush(&cx, ino, fh, LockOwner(7), r)).unwrap();
        let cx = self.cx(OpKind::Release);
        Blocking::run(|r| {
            self.mount
                .view
                .release(&cx, ino, fh, OpenFlags::WRITE, Some(LockOwner(7)), r)
        })
        .unwrap();
    }

    fn close(&mut self) {
        if let Some(fh) = self.fh.take() {
            self.close_of(self.ino, fh);
        }
    }

    fn size(&self, ino: Ino) -> u64 {
        let cx = self.cx(OpKind::Getattr);
        Blocking::run(|r| self.mount.view.getattr(&cx, ino, None, r))
            .unwrap()
            .size
    }

    fn local_len(&self) -> u64 {
        self.local.metadata().unwrap().len()
    }

    fn write(&mut self, off: u64, len: u64) {
        let data: Vec<u8> = (off..off + len).map(|i| (i % 251) as u8 + 1).collect();
        let fh = self.fh();
        let cx = self.cx(OpKind::Write);
        let n = Blocking::run(|r| {
            let data = WriteData::Borrowed(&data);
            self.mount
                .view
                .write(&cx, self.ino, fh, off, data, OpenFlags::WRITE, r)
        })
        .unwrap();
        assert_eq!(u64::from(n), len);
        self.local.write_all_at(&data, off).unwrap();
    }

    fn bytes_of(&self, ino: Ino, fh: Fh) -> Vec<u8> {
        let mut all = Vec::new();
        loop {
            let cx = self.cx(OpKind::Read);
            let at = all.len() as u64;
            let part =
                Blocking::run(|r| self.mount.view.read(&cx, ino, fh, at, 1 << 20, r)).unwrap();
            let part = part.contiguous().unwrap();
            if part.is_empty() {
                return all;
            }
            all.extend_from_slice(&part);
        }
    }

    fn local_bytes(&self) -> Vec<u8> {
        let mut all = vec![0; self.local_len() as usize];
        self.local.read_exact_at(&mut all, 0).unwrap();
        all
    }

    /// The host's answer, in chunks: its holes are finer than a chunk.
    fn local_seek(&self, off: u64, data: bool) -> Option<u64> {
        let whence = if data {
            libc::SEEK_DATA
        } else {
            libc::SEEK_HOLE
        };
        // SAFETY: a descriptor this test owns; the call takes no pointer.
        let at = unsafe { libc::lseek(self.local.as_raw_fd(), off as i64, whence) };
        if at < 0 {
            let error = std::io::Error::last_os_error();
            assert_eq!(error.raw_os_error(), Some(libc::ENXIO), "{error}");
            return None;
        }
        let at = at as u64;
        Some(if data {
            (at / CS * CS).max(off)
        } else {
            at.next_multiple_of(CS).min(self.local_len())
        })
    }

    /// The host's answers, from every chunk's start to past the end.
    fn local_seeks(&self) -> Seeks {
        (0..=self.local_len().div_ceil(CS) + 1)
            .flat_map(|i| [(i * CS, true), (i * CS, false)])
            .map(|(off, data)| (off, data, self.local_seek(off, data)))
            .collect()
    }

    fn local_fallocate(&self, mode: FallocateMode, off: u64, len: u64) {
        let mut flags = 0;
        for (bit, flag) in [
            (FallocateMode::KEEP_SIZE, libc::FALLOC_FL_KEEP_SIZE),
            (FallocateMode::PUNCH_HOLE, libc::FALLOC_FL_PUNCH_HOLE),
            (FallocateMode::ZERO_RANGE, libc::FALLOC_FL_ZERO_RANGE),
        ] {
            if mode.contains(bit) {
                flags |= flag;
            }
        }
        // SAFETY: as in `local_seek`.
        let done =
            unsafe { libc::fallocate(self.local.as_raw_fd(), flags, off as i64, len as i64) };
        if done == 0 {
            return;
        }
        let error = std::io::Error::last_os_error();
        assert_eq!(error.raw_os_error(), Some(libc::EOPNOTSUPP), "{error}");
        // tmpfs has no `ZERO_RANGE`: the same bytes and size.
        assert!(mode.contains(FallocateMode::ZERO_RANGE), "{mode:?}");
        let end = if mode.contains(FallocateMode::KEEP_SIZE) {
            (off + len).min(self.local_len())
        } else {
            off + len
        };
        if off < end {
            self.local
                .write_all_at(&vec![0; (end - off) as usize], off)
                .unwrap();
        }
    }

    fn run(&mut self, call: Call) {
        match call {
            Call::Truncate(by, size) => {
                self.local.set_len(size).unwrap();
                let fh = match by {
                    By::Fd => Some(self.fh()),
                    By::Path | By::Row => {
                        self.close();
                        None
                    }
                };
                if matches!(by, By::Row) {
                    self.mount
                        .meta
                        .setattr(self.ino, None, None, None, Some(size), None, None)
                        .unwrap();
                    return;
                }
                let set = SetAttr {
                    size: Some(size),
                    ..SetAttr::default()
                };
                let cx = self.cx(OpKind::Setattr);
                Blocking::run(|r| self.mount.view.setattr(&cx, self.ino, fh, &set, r)).unwrap();
            }
            Call::Fallocate(mode, off, len) => {
                let fh = self.fh();
                let cx = self.cx(OpKind::Fallocate);
                Blocking::run(|r| {
                    self.mount
                        .view
                        .fallocate(&cx, self.ino, fh, off, len, mode, r)
                })
                .unwrap();
                self.local_fallocate(mode, off, len);
            }
            // (The kernel appends at the size `getattr` gave it.)
            Call::Append(len) => self.write(self.size(self.ino), len),
            Call::Write(off, len) => self.write(off, len),
            Call::Copy => {
                let fh = self.fh();
                let len = self.local_len();
                for from in [0, len.saturating_sub(CS / 2)] {
                    let (dst, out) = self.create();
                    let mut done = 0;
                    loop {
                        let cx = self.cx(OpKind::CopyFileRange);
                        let at = from + done;
                        let n = Blocking::run(|r| {
                            let none = CopyFlags::empty();
                            self.mount.view.copy_file_range(
                                &cx, self.ino, fh, at, dst, out, done, len, none, r,
                            )
                        })
                        .unwrap();
                        if n == 0 {
                            break;
                        }
                        done += n;
                    }
                    assert!(
                        self.bytes_of(dst, out) == self.local_bytes()[from as usize..],
                        "a copy from {from}"
                    );
                    self.close_of(dst, out);
                }
            }
            Call::Close => self.close(),
        }
    }

    /// What differs from the host's file; the holes only if `seeks` (after an
    /// allocation they are the file system's choice).
    fn differs(&mut self, seeks: bool) -> Option<String> {
        let (size, want) = (self.size(self.ino), self.local_len());
        if size != want {
            return Some(format!("size {size}, not {want}"));
        }
        // (A handle of its own would not change what is open for writing.)
        let was_open = self.fh.is_some();
        let fh = self.fh();
        let (got, want) = (self.bytes_of(self.ino, fh), self.local_bytes());
        let mut found = None;
        if got != want {
            let at = got.iter().zip(&want).position(|(a, b)| a != b);
            found = Some(format!(
                "{} bytes, not {}; first difference at {at:?}",
                got.len(),
                want.len()
            ));
        } else if seeks {
            found = self.mount.seeks_differ(self.ino, &self.local_seeks());
        }
        if !was_open {
            self.close();
        }
        found
    }
}

/// The lengths a file starts with: two whole chunks; a last chunk that is
/// stored short; and more chunks than a manifest lists in itself, so that the
/// list is an object of its own, which a truncate cannot cut.
const LENS: [u64; 3] = [2 * CS, CS + 100, 10 * CS];

/// The sizes a file of `chunks` chunks is truncated to, one after the other.
fn truncations(chunks: u64) -> [Vec<u64>; 6] {
    let long = (chunks + 3) * CS;
    [
        vec![long],
        vec![long + 5],
        vec![CS],
        vec![CS / 2 + 7],
        vec![CS, long],
        vec![CS / 2 + 7, long],
    ]
}

/// Every truncation, then every call, against the host's file; `only` picks
/// the calls. Reports all the cases that differ, not the first.
fn compare(seeks: bool, only: impl Fn(&Call) -> bool) {
    use Call::*;
    let plain = FallocateMode::empty();
    let keep = FallocateMode::KEEP_SIZE;
    let punch = FallocateMode::PUNCH_HOLE | keep;
    let zero = FallocateMode::ZERO_RANGE;
    let mount = Mount::new();
    let mut failed = Vec::new();
    let mut ran = 0;
    for len in LENS {
        let chunks = len.div_ceil(CS);
        let long = (chunks + 3) * CS;
        let sizes = truncations(chunks);
        let calls = [
            Close,
            Fallocate(plain, 0, CS),
            Fallocate(plain, CS, chunks * CS),
            Fallocate(plain, 0, long + CS),
            Fallocate(keep, 0, long + CS),
            Fallocate(punch, CS / 2, CS),
            Fallocate(punch, (chunks - 1) * CS, 3 * CS),
            Fallocate(punch, (chunks + 1) * CS, CS),
            Fallocate(zero, CS / 2, chunks * CS),
            Fallocate(zero, chunks * CS, CS),
            Fallocate(zero, 0, long + CS),
            Fallocate(zero | keep, CS / 2, long + CS),
            Append(100),
            Write(10, 100),
            Write((chunks + 1) * CS + 9, 100),
            Copy,
        ];
        for by in [By::Fd, By::Path, By::Row] {
            for sizes in &sizes {
                for call in calls.iter().filter(|call| only(call)) {
                    ran += 1;
                    let mut pair = Pair::new(&mount, len);
                    let mut steps: Vec<Call> = sizes.iter().map(|s| Truncate(by, *s)).collect();
                    steps.extend([*call, Close]);
                    for (i, step) in steps.iter().enumerate() {
                        pair.run(*step);
                        if let Some(what) = pair.differs(seeks) {
                            failed.push(format!("{len} bytes, {:?}: {what}", &steps[..=i]));
                            break;
                        }
                    }
                }
            }
        }
    }
    assert!(ran >= 36, "{ran} cases");
    assert!(
        failed.is_empty(),
        "{} of {ran} cases differ from the host's file:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

#[test]
fn a_truncated_file_seeks_like_a_local_one() {
    compare(true, |call| matches!(call, Call::Close));
}

#[test]
fn fallocate_of_a_truncated_file_goes_by_its_size() {
    compare(false, |call| matches!(call, Call::Fallocate(..)));
}

#[test]
fn writes_to_a_truncated_file_go_by_its_size() {
    compare(false, |call| {
        matches!(call, Call::Append(_) | Call::Write(..))
    });
}

#[test]
fn copies_of_a_truncated_file_go_by_its_size() {
    compare(false, |call| matches!(call, Call::Copy));
}

/// A file of the host as it was when the snapshot was taken.
struct Kept {
    /// How it came to be, for a failure.
    what: String,
    /// Its inode in the snapshot.
    frozen: Ino,
    size: u64,
    bytes: Vec<u8>,
    seeks: Seeks,
}

/// `mount` with a snapshot of all of it, whose directory is the inode given.
fn snapshot(mut mount: Mount) -> (Mount, Ino, tempfile::TempDir) {
    let (manager, nodes) =
        crate::snapshot::test_manager(mount.meta.clone(), mount.view.store.clone(), CS as u32);
    let rows = mount.meta.take_journal(usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    mount.meta.ack_journal_rows_at(&seqs, 1).unwrap();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(manager.create("/", "snap"))
        .unwrap();
    mount.view.snapshots = Arc::new(manager);
    let mut dir = ROOT_INO;
    for name in [".constellation", "snapshot", "snap"] {
        dir = mount.view.lookup_synthetic(dir, name).unwrap().unwrap().0;
    }
    (mount, dir, nodes)
}

/// Files of every length, truncated every way, and one with a hole between
/// two writes, in a snapshot of the whole file system.
fn snapshot_of_truncated_files() -> (Mount, Vec<Kept>, tempfile::TempDir) {
    let mount = Mount::new();
    let mut files: Vec<(String, Kept)> = Vec::new();
    let mut keep = |mount: &Mount, mut pair: Pair<'_>, what: String| {
        pair.close();
        let kept = Kept {
            what,
            frozen: 0,
            size: pair.local_len(),
            bytes: pair.local_bytes(),
            seeks: pair.local_seeks(),
        };
        files.push((format!("f{}", mount.files.get()), kept));
    };
    for len in LENS {
        let chunks = len.div_ceil(CS);
        for by in [By::Fd, By::Path, By::Row] {
            for sizes in truncations(chunks) {
                let mut pair = Pair::new(&mount, len);
                for size in &sizes {
                    pair.run(Call::Truncate(by, *size));
                }
                keep(&mount, pair, format!("{len} bytes, {by:?} to {sizes:?}"));
            }
        }
        let mut pair = Pair::new(&mount, len);
        pair.write((chunks + 2) * CS + 9, 100);
        keep(&mount, pair, format!("{len} bytes, a write past the end"));
    }
    keep(&mount, Pair::empty(&mount), "never written".to_owned());
    for by in [By::Fd, By::Path, By::Row] {
        let mut pair = Pair::empty(&mount);
        pair.run(Call::Truncate(by, 40 * CS));
        keep(&mount, pair, format!("never written, {by:?} to 40 chunks"));
    }
    let (mount, dir, nodes) = snapshot(mount);
    let kept = files
        .into_iter()
        .map(|(name, mut kept)| {
            let (ino, attr) = mount.view.lookup_synthetic(dir, &name).unwrap().unwrap();
            assert_eq!(attr.size, kept.size, "{}", kept.what);
            kept.frozen = ino;
            kept
        })
        .collect();
    (mount, kept, nodes)
}

fn no_file_differs(files: &[Kept], differs: impl Fn(&Kept) -> Option<String>) {
    let failed: Vec<String> = files
        .iter()
        .filter_map(|file| differs(file).map(|how| format!("{}: {how}", file.what)))
        .collect();
    assert!(
        failed.is_empty(),
        "{} of {} files:\n{}",
        failed.len(),
        files.len(),
        failed.join("\n")
    );
}

/// A snapshot has the size and the bytes the file had, holes included.
#[test]
fn a_snapshot_of_a_truncated_file_reads_like_the_file() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    no_file_differs(&files, |file| {
        let mut got = Vec::new();
        let error = loop {
            let at = got.len() as u64;
            match mount.view.read_frozen(file.frozen, None, at, 3 * CS / 2) {
                Ok(part) if part.is_empty() => break None,
                Ok(part) => got.extend_from_slice(&part.contiguous().unwrap()),
                Err(code) => break Some(code),
            }
        };
        let (n, of) = (got.len(), file.bytes.len());
        (got != file.bytes).then(|| format!("{n} of {of} bytes, then {error:?}"))
    });
}

impl Mount {
    /// `f1`, `f2`, ... are the live files of a [`Kept`] list, in its order.
    fn live(&self, i: usize) -> Ino {
        let name = format!("f{}", i + 1);
        self.meta.lookup(ROOT_INO, &name).unwrap().unwrap().ino
    }

    /// What `copy_file_range` makes of the whole of `ino`.
    fn copy_of(&self, ino: Ino, len: u64) -> Vec<u8> {
        let pair = Pair {
            mount: self,
            ino,
            fh: None,
            local: tempfile::tempfile().unwrap(),
        };
        let cx = pair.cx(OpKind::Open);
        let read = OpenFlags::READ;
        let from = Blocking::run(|r| self.view.open(&cx, ino, read, OpenOwner::NONE, r));
        let from = from.unwrap().fh;
        let (dst, to) = pair.create();
        let mut done = 0;
        loop {
            let cx = pair.cx(OpKind::CopyFileRange);
            let n = Blocking::run(|r| {
                let none = CopyFlags::empty();
                self.view
                    .copy_file_range(&cx, ino, from, done, dst, to, done, len + CS, none, r)
            })
            .unwrap();
            if n == 0 {
                break;
            }
            done += n;
        }
        let bytes = pair.bytes_of(dst, to);
        pair.close_of(dst, to);
        bytes
    }
}

/// Whatever became of the file since: longer, shorter, written over, gone.
/// The snapshot answers from its own manifest, never from the live file.
#[test]
fn a_file_changed_after_its_snapshot_is_the_old_one_there() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    for (i, file) in files.iter().enumerate() {
        let live = mount.live(i);
        let row = |size| {
            let set = mount
                .meta
                .setattr(live, None, None, None, Some(size), None, None);
            set.unwrap();
        };
        match i % 4 {
            0 => row(file.size + 5 * CS),
            1 => row(1),
            2 => {
                let mut pair = Pair {
                    mount: &mount,
                    ino: live,
                    fh: None,
                    local: tempfile::tempfile().unwrap(),
                };
                pair.run(Call::Truncate(By::Fd, 0));
                pair.write(3 * CS, 2 * CS);
                pair.close();
            }
            _ => {
                let cx = OpCtx::new(OpKind::Unlink, &mount.caller);
                let name = format!("f{}", i + 1);
                Blocking::run(|r| mount.view.unlink(&cx, ROOT_INO, Name::new(&name), r)).unwrap();
            }
        }
    }
    no_file_differs(&files, |file| {
        let cx = OpCtx::new(OpKind::Getattr, &mount.caller);
        let attr = Blocking::run(|r| mount.view.getattr(&cx, file.frozen, None, r)).unwrap();
        if (attr.size, attr.blocks) != (file.size, file.size.div_ceil(512)) {
            return Some(format!("{attr:?}"));
        }
        let read = |at, len| mount.view.read_frozen(file.frozen, None, at, len).unwrap();
        let all = read(0, 100 * CS);
        if !read(file.size, CS).is_empty() || all.contiguous().unwrap() != file.bytes {
            return Some("a read".to_owned());
        }
        (mount.copy_of(file.frozen, file.size) != file.bytes).then(|| "a copy".to_owned())
    });
}

/// Zeros are for what the manifest names no chunk for. A chunk it names and
/// the store does not have is an error, next to a hole as anywhere.
#[test]
fn a_lost_chunk_of_a_snapshot_is_an_error_and_a_hole_is_zeros() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    let gap = files
        .iter()
        .find(|f| f.what.contains("past the end"))
        .unwrap();
    let (_, chunks, _) = mount.view.frozen_file(gap.frozen).unwrap();
    let last = gap.size / CS;
    assert_eq!(chunks.keys().copied().collect::<Vec<_>>(), [0, 1, last]);
    let read = |at: u64, len: u64| {
        mount
            .view
            .read_frozen(gap.frozen, None, at, len)
            .map(|d| d.contiguous().unwrap().into_owned())
    };
    assert_eq!(read(0, gap.size).unwrap(), gap.bytes);
    // Its first and last chunks are gone from the cache, and the store never
    // had them.
    for index in [0, last] {
        let hash = chunks[&index];
        mount.view.cache.set_state(&hash, ChunkState::Clean);
        mount.view.cache.remove(&hash).unwrap();
    }
    assert_eq!(read(0, CS), Err(Code::Io), "a lost chunk");
    assert_eq!(read(CS / 2, 10), Err(Code::Io), "a part of it");
    assert_eq!(read(last * CS, 1), Err(Code::Io), "zeros in a lost chunk");
    assert_eq!(read(2 * CS, 2 * CS + 1), Err(Code::Io), "a hole, then it");
    assert_eq!(read(2 * CS, CS).unwrap(), vec![0; CS as usize], "a hole");
    assert_eq!(
        read(CS, CS).unwrap(),
        gap.bytes[CS as usize..2 * CS as usize]
    );
}

/// A chunk with fewer bytes than its snapshot's manifest says is damage, not
/// a hole: its missing end is not read as zeros.
#[test]
fn a_chunk_of_a_snapshot_that_is_too_short_is_an_error() {
    let mount = Mount::new();
    let file = mount
        .meta
        .create(ROOT_INO, "f1", 0o644, 1000, 1000)
        .unwrap();
    let short = [7; 100];
    let hash = ChunkHash::of(&short);
    mount
        .view
        .cache
        .insert(&hash, &short, ChunkState::Pinned)
        .unwrap();
    let manifest = Manifest {
        file_len: 200,
        chunks: ChunkInfo::Inline(SparseChunks::from_iter([(0, hash)])),
        ..Manifest::empty(CS as u32)
    };
    mount
        .meta
        .set_manifest(file.ino, &manifest.encode(), 200)
        .unwrap();
    let (mount, dir, _nodes) = snapshot(mount);
    let (ino, attr) = mount.view.lookup_synthetic(dir, "f1").unwrap().unwrap();
    assert_eq!(attr.size, 200);
    let read = |at, len| {
        let data = mount.view.read_frozen(ino, None, at, len);
        data.map(|d| d.contiguous().unwrap().into_owned())
    };
    assert_eq!(read(0, 100).unwrap(), short, "what it has");
    assert_eq!(read(0, 200), Err(Code::Io));
    assert_eq!(read(150, 10), Err(Code::Io), "wholly past what it has");
}

/// A chunk that lies past the end of its file is no data.
#[test]
fn a_seek_for_data_stops_at_the_end_of_the_file() {
    let hash = ChunkHash::of(b"x");
    let chunks = SparseChunks::from_iter([(0, hash), (3, hash)]);
    let data = |file_len, offset| {
        super::io::sparse_position(&chunks, CS, file_len, offset, SeekWhence::Data)
    };
    assert_eq!(data(3 * CS + 1, CS), Ok(3 * CS as i64));
    assert_eq!(data(3 * CS, CS), Err(Code::NoDeviceOrAddress));
    assert_eq!(data(2 * CS, CS), Err(Code::NoDeviceOrAddress));
}

/// A copy that asks where the data is must find all of it.
#[test]
fn a_file_of_a_snapshot_seeks_like_a_local_one() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    no_file_differs(&files, |file| mount.seeks_differ(file.frozen, &file.seeks));
}

/// The same after the live file changed: longer or shorter.
#[test]
fn a_snapshot_seeks_by_its_own_manifest_when_the_file_changed() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    for (i, file) in files.iter().enumerate() {
        let size = if i % 2 == 0 { file.size + 5 * CS } else { 1 };
        mount
            .meta
            .setattr(mount.live(i), None, None, None, Some(size), None, None)
            .unwrap();
    }
    no_file_differs(&files, |file| mount.seeks_differ(file.frozen, &file.seeks));
}

/// "Not found" is not "empty": a file of a snapshot that this view does not
/// know has no holes, and no end either.
#[test]
fn an_unknown_snapshot_file_is_stale_and_not_empty() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    let gone = files[0].frozen + 1_000_000;
    for whence in [SeekWhence::Data, SeekWhence::Hole] {
        let cx = OpCtx::new(OpKind::Seek, &mount.caller);
        let got = Blocking::run(|r| mount.view.seek(&cx, gone, Fh(0), 0, whence, r));
        assert_eq!(got.unwrap_err().code(), Code::Stale);
    }
    let got = mount.view.read_frozen(gone, None, 0, 1);
    assert_eq!(got.map(|d| d.len()).unwrap_err(), Code::Stale);
}

/// 1 GiB that nobody ever wrote, in a snapshot: zeros at both ends, no data.
#[test]
fn a_never_written_gibibyte_of_a_snapshot_is_a_hole() {
    const GIB: u64 = 1 << 30;
    let mount = Mount::new();
    let mut pair = Pair::empty(&mount);
    pair.run(Call::Truncate(By::Path, GIB));
    let (mount, dir, _nodes) = {
        drop(pair);
        snapshot(mount)
    };
    let (ino, attr) = mount.view.lookup_synthetic(dir, "f1").unwrap().unwrap();
    assert_eq!(attr.size, GIB);
    for (at, want) in [(0, CS), (GIB - 10, 10), (GIB, 0)] {
        let got = mount.view.read_frozen(ino, None, at, CS).unwrap();
        assert_eq!(got.contiguous().unwrap(), vec![0; want as usize], "{at}");
    }
    let ends = [
        (0, false, Some(0)),
        (0, true, None),
        (GIB - 1, true, None),
        (GIB, false, None),
    ];
    assert_eq!(mount.seeks_differ(ino, &ends.to_vec()), None);
}

/// A file unlinked while open keeps its size with its handle: the row that
/// `committed_size` asks for is the orphan's.
#[test]
fn an_unlinked_open_file_keeps_its_size() {
    for by in [By::Fd, By::Row] {
        for mode in [
            FallocateMode::empty(),
            FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE,
        ] {
            let mount = Mount::new();
            let mut pair = Pair::new(&mount, 2 * CS);
            pair.run(Call::Truncate(by, 6 * CS));
            pair.fh();
            let cx = OpCtx::new(OpKind::Unlink, &mount.caller);
            Blocking::run(|r| mount.view.unlink(&cx, ROOT_INO, Name::new("f1"), r)).unwrap();
            assert_eq!(pair.differs(true), None, "{by:?}, unlinked");
            pair.run(Call::Fallocate(mode, 0, CS));
            assert_eq!(pair.differs(false), None, "{by:?}, then {mode:?}");
            let hole = [(5 * CS, false, Some(5 * CS)), (6 * CS, false, None)];
            assert_eq!(mount.seeks_differ(pair.ino, &hole.to_vec()), None, "{by:?}");
            pair.close();
        }
    }
}

/// A call that would change something.
type Mutation<'a> = Box<dyn Fn() -> VfsResult<()> + 'a>;

/// Every call that would change a file or a directory of a snapshot fails as
/// on a read-only mount, and changes no row, no journal entry and no write
/// session. (For `mkdir`, `mknod`, `symlink`, `create`, `unlink` and `rmdir`
/// `mutate_op_rebasable` refuses an inode of a snapshot too, a second layer.)
#[test]
fn no_call_changes_a_snapshot_or_the_live_tree_through_one() {
    let (mount, files, _nodes) = snapshot_of_truncated_files();
    let (view, meta, caller) = (&mount.view, &mount.meta, &mount.caller);
    let mut dir = ROOT_INO;
    for name in [".constellation", "snapshot", "snap"] {
        dir = view.lookup_synthetic(dir, name).unwrap().unwrap().0;
    }
    let live = mount.live(0);
    let file = files[0].frozen;
    let cx = |kind| OpCtx::new(kind, caller);
    let (f1, new) = (Name::new("f1"), Name::new("new"));
    let set = |set: SetAttr| {
        Blocking::run(|r| view.setattr(&cx(OpKind::Setattr), file, None, &set, r)).map(|_| ())
    };
    let rename = |from, name, to, new_name, flags| {
        let cx = cx(OpKind::Rename);
        Blocking::run(|r| view.rename(&cx, from, name, to, new_name, flags, r)).map(|_| ())
    };
    let none = RenameFlags::empty();
    let rw = OpenFlags::READ | OpenFlags::WRITE;
    let calls: Vec<(&str, Code, Mutation<'_>)> = vec![
        (
            "chmod",
            Code::ReadOnly,
            Box::new(|| {
                set(SetAttr {
                    mode: Some(0o600),
                    ..SetAttr::default()
                })
            }),
        ),
        (
            "chown",
            Code::ReadOnly,
            Box::new(|| {
                set(SetAttr {
                    uid: Some(7),
                    ..SetAttr::default()
                })
            }),
        ),
        (
            "truncate",
            Code::ReadOnly,
            Box::new(|| {
                set(SetAttr {
                    size: Some(3),
                    ..SetAttr::default()
                })
            }),
        ),
        (
            "mkdir",
            Code::ReadOnly,
            Box::new(|| {
                Blocking::run(|r| view.mkdir(&cx(OpKind::Mkdir), dir, new, 0o755, r)).map(|_| ())
            }),
        ),
        (
            "mknod",
            Code::ReadOnly,
            Box::new(|| {
                let cx = cx(OpKind::Mknod);
                Blocking::run(|r| view.mknod(&cx, dir, new, 0o010644, Default::default(), r))
                    .map(|_| ())
            }),
        ),
        (
            "symlink",
            Code::ReadOnly,
            Box::new(|| {
                Blocking::run(|r| view.symlink(&cx(OpKind::Symlink), dir, new, b"t", r)).map(|_| ())
            }),
        ),
        (
            "create",
            Code::ReadOnly,
            Box::new(|| {
                let cx = cx(OpKind::Create);
                let owner = OpenOwner::NONE;
                Blocking::run(|r| view.create(&cx, dir, new, 0o100644, rw, owner, r)).map(|_| ())
            }),
        ),
        (
            "unlink",
            Code::ReadOnly,
            Box::new(|| Blocking::run(|r| view.unlink(&cx(OpKind::Unlink), dir, f1, r))),
        ),
        (
            "rmdir",
            Code::ReadOnly,
            Box::new(|| Blocking::run(|r| view.rmdir(&cx(OpKind::Rmdir), dir, f1, r))),
        ),
        (
            "link out",
            Code::CrossDevice,
            Box::new(|| {
                Blocking::run(|r| view.link(&cx(OpKind::Link), file, ROOT_INO, new, r)).map(|_| ())
            }),
        ),
        (
            "link in",
            Code::CrossDevice,
            Box::new(|| {
                Blocking::run(|r| view.link(&cx(OpKind::Link), live, dir, new, r)).map(|_| ())
            }),
        ),
        (
            "link within",
            Code::ReadOnly,
            Box::new(|| {
                Blocking::run(|r| view.link(&cx(OpKind::Link), file, dir, new, r)).map(|_| ())
            }),
        ),
        (
            "rename out",
            Code::CrossDevice,
            Box::new(|| rename(dir, f1, ROOT_INO, new, none)),
        ),
        (
            "rename in",
            Code::CrossDevice,
            Box::new(|| rename(ROOT_INO, f1, dir, new, none)),
        ),
        (
            "rename within",
            Code::ReadOnly,
            Box::new(|| rename(dir, f1, dir, new, none)),
        ),
        (
            "exchange",
            Code::CrossDevice,
            Box::new(|| rename(dir, f1, ROOT_INO, f1, RenameFlags::EXCHANGE)),
        ),
    ];
    let state = || (meta.dump_replicated().unwrap(), meta.journal_len().unwrap());
    let mut failed = Vec::new();
    for (what, want, call) in &calls {
        let before = state();
        let got = call().map_err(|e| e.code());
        if got != Err(*want) {
            failed.push(format!("{what}: {got:?}, not {want:?}"));
        }
        if state() != before {
            failed.push(format!("{what}: CHANGED THE LIVE TABLES"));
        }
        if view.writes.has_session(file) {
            failed.push(format!("{what}: left a write session"));
            view.writes.lock(file).remove(&file);
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
