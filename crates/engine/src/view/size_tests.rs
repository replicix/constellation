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
    Blocking, CopyFlags, Fh, LockOwner, Name, OpCtx, OpKind, OpenOwner, SetAttr, Vfs, VfsResult,
    WriteData,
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
}

struct Pair<'m> {
    mount: &'m Mount,
    ino: Ino,
    fh: Option<Fh>,
    local: std::fs::File,
}

impl Pair<'_> {
    /// Both files hold `chunks` chunks of nonzero bytes, closed.
    fn new(mount: &Mount, chunks: u64) -> Pair<'_> {
        let mut pair = Pair {
            mount,
            ino: 0,
            fh: None,
            local: tempfile::tempfile().unwrap(),
        };
        let (ino, fh) = pair.create();
        (pair.ino, pair.fh) = (ino, Some(fh));
        pair.write(0, chunks * CS);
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

    fn seek(&self, fh: Fh, off: u64, whence: SeekWhence) -> VfsResult<u64> {
        let cx = self.cx(OpKind::Seek);
        Blocking::run(|r| self.mount.view.seek(&cx, self.ino, fh, off, whence, r))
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
            found = (0..=size.div_ceil(CS) + 1)
                .flat_map(|i| [(i * CS, true), (i * CS, false)])
                .find_map(|(off, data)| {
                    let whence = if data {
                        SeekWhence::Data
                    } else {
                        SeekWhence::Hole
                    };
                    let got = match self.seek(fh, off, whence) {
                        Ok(at) if data => Some(at),
                        Ok(at) => Some(at.next_multiple_of(CS).min(size)),
                        Err(e) if e.code() == Code::NoDeviceOrAddress => None,
                        Err(e) => return Some(format!("{whence:?} from {off}: {e:?}")),
                    };
                    let want = self.local_seek(off, data);
                    (got != want).then(|| format!("{whence:?} from {off}: {got:?}, not {want:?}"))
                });
        }
        if !was_open {
            self.close();
        }
        found
    }
}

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
    // (Ten chunks: the manifest's list is an object of its own, which a
    // truncate cannot cut.)
    for chunks in [2, 10] {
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
                    let mut pair = Pair::new(&mount, chunks);
                    let mut steps: Vec<Call> = sizes.iter().map(|s| Truncate(by, *s)).collect();
                    steps.extend([*call, Close]);
                    for (i, step) in steps.iter().enumerate() {
                        pair.run(*step);
                        if let Some(what) = pair.differs(seeks) {
                            failed.push(format!("{chunks} chunks, {:?}: {what}", &steps[..=i]));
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
