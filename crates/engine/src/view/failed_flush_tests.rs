//! A flush that fails before its commit loses nothing, and says nothing false:
//! as long as the writes are not published, every `fsync` and close answers an
//! error, whoever met it first, and once the cause is gone the next flush
//! publishes them. Each cause against each path that can meet it first.

use super::chunk_image_tests::{pattern, read_all, shared, view, Shared};
use super::staged_damage_tests::Files;
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_vfs::{Blocking, Caller, Fh, OpCtx, OpKind, Vfs, WriteData};

const CHUNK: usize = 4096;

/// Why the flush fails, and how that ends.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Cause {
    /// No room for the new chunk: the cache is full of others to be uploaded.
    CacheFull,
    /// The chunk under the partial write is nowhere to be had.
    BaseChunkAway,
}

struct Failing {
    s: Shared,
    fs: View,
    ino: Ino,
    cause: Cause,
    /// What is missing, or what is in the way.
    chunk: (ChunkHash, Vec<u8>),
    /// The manifest published before.
    before: Vec<u8>,
}

fn old() -> Vec<u8> {
    pattern(2 * CHUNK, 3)
}

fn new() -> Vec<u8> {
    let mut new = old();
    new[100..103].copy_from_slice(b"new");
    new
}

impl Failing {
    fn new(cause: Cause) -> Self {
        let mut s = shared();
        // The old chunks, and two more.
        let cache = DiskCache::open(s.dir.path().join("small"), 4 * CHUNK as u64).unwrap();
        s.cache = Arc::new(cache);
        let fs = view(&s, "staging", CHUNK as u32, 1 << 30);
        let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        fs.do_write(ino, 0, &old()).unwrap();
        fs.flush_inode(ino, false).unwrap();
        let chunk = match cause {
            Cause::CacheFull => {
                let other = pattern(2 * CHUNK, 9);
                (s.store.hash(&other), other)
            }
            Cause::BaseChunkAway => {
                let hash = fs.chunk_list(&fs.load_manifest(ino).unwrap()).unwrap()[&0];
                (hash, s.cache.get(&hash).unwrap().unwrap())
            }
        };
        let before = s.meta.manifest(ino).unwrap().unwrap();
        Self {
            s,
            fs,
            ino,
            cause,
            chunk,
            before,
        }
    }

    fn put(&self) {
        let (hash, bytes) = &self.chunk;
        self.s.cache.insert(hash, bytes, ChunkState::Dirty).unwrap();
    }

    fn begin(&self) {
        match self.cause {
            Cause::CacheFull => self.put(),
            Cause::BaseChunkAway => self.s.cache.remove(&self.chunk.0).unwrap(),
        }
    }

    fn end(&self) {
        match self.cause {
            Cause::CacheFull => self.s.cache.remove(&self.chunk.0).unwrap(),
            Cause::BaseChunkAway => self.put(),
        }
    }

    fn expected(&self) -> Code {
        match self.cause {
            Cause::CacheFull => Code::NoSpace,
            Cause::BaseChunkAway => Code::Io,
        }
    }

    /// Not by its bytes: they may be what is away.
    fn nothing_is_published(&self) -> bool {
        self.s.meta.manifest(self.ino).unwrap().unwrap() == self.before
    }

    fn published(&self) -> Vec<u8> {
        read_all(&view(&self.s, "elsewhere", CHUNK as u32, 1 << 30), self.ino)
    }

    /// What the kernel writes back of a shared mapping, after `write(2)` and
    /// also after the close: no descriptor's own write.
    fn page_writeback(&self) {
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Write, &caller).with_page_writeback(true);
        Blocking::run(|r| {
            self.fs.write(
                &cx,
                self.ino,
                Fh(4242),
                100,
                WriteData::Borrowed(b"new"),
                OpenFlags::WRITE,
                r,
            )
        })
        .unwrap();
    }
}

/// Who meets the error first. `second` never wrote.
type First = fn(&Failing, &Files, writer: Fh, second: Fh) -> Result<(), Code>;

const FIRST: [(&str, First); 6] = [
    ("syncfs", |_, files, _, _| files.sync_view()),
    ("the writer's fsync", |f, files, writer, _| {
        files.fsync(f.ino, writer)
    }),
    ("another descriptor's fsync", |f, files, _, second| {
        files.fsync(f.ino, second)
    }),
    ("the release of a lock grant", |f, _, _, _| {
        f.fs.flush_inode(f.ino, true)
    }),
    ("a truncate by path", |f, files, _, _| {
        files.truncate(f.ino, 0)
    }),
    ("an eager flush", |f, _, _, _| {
        f.fs.flush_inode(f.ino, false)
    }),
];

fn each(run: impl Fn(&Failing, &Files, &str, First)) {
    for cause in [Cause::CacheFull, Cause::BaseChunkAway] {
        for (who, first) in FIRST {
            let f = Failing::new(cause);
            let files = Files::new(&f.fs);
            run(&f, &files, &format!("{cause:?}, first: {who}"), first);
        }
    }
}

/// Nobody hears a success before the writes are published, and nobody's error
/// takes them away.
#[test]
fn no_fsync_or_close_succeeds_before_the_writes_are_published() {
    each(|f, files, what, first| {
        let (writer, second) = (files.open(f.ino), files.open(f.ino));
        files.write(f.ino, writer, 100, b"new");
        f.begin();
        // (A truncate with a descriptor open that can write joins the session.)
        if !what.ends_with("path") {
            assert_eq!(first(f, files, writer, second), Err(f.expected()), "{what}");
        }
        for fh in [writer, second, writer, second] {
            assert_eq!(files.fsync(f.ino, fh), Err(f.expected()), "{what}");
        }
        assert_eq!(files.close(f.ino, second), Err(f.expected()), "{what}");
        assert!(f.nothing_is_published(), "{what}");
        f.end();
        assert_eq!(files.fsync(f.ino, writer), Ok(()), "{what}");
        assert!(f.published() == new(), "{what}: a success, and no writes");
        assert_eq!(files.close(f.ino, writer), Ok(()), "{what}");
    });
}

/// Every descriptor is closed, each with the error. The next `syncfs` tells it
/// too, and publishes the writes once it can.
#[test]
fn the_last_close_does_not_take_the_writes_along() {
    each(|f, files, what, first| {
        let (writer, second) = (files.open(f.ino), files.open(f.ino));
        files.write(f.ino, writer, 100, b"new");
        f.begin();
        assert_eq!(files.close(f.ino, writer), Err(f.expected()), "{what}");
        assert_eq!(files.close(f.ino, second), Err(f.expected()), "{what}");
        if !what.contains("fsync") {
            assert_eq!(first(f, files, writer, second), Err(f.expected()), "{what}");
        }
        assert_eq!(files.sync_view(), Err(f.expected()), "{what}");
        f.end();
        assert_eq!(files.sync_view(), Ok(()), "{what}");
        assert!(f.published() == new(), "{what}: a success, and no writes");
    });
}

/// Pages of a shared mapping that the kernel writes back when `fsync` asks for
/// them, and after the descriptor that mapped them is closed.
#[test]
fn a_mapping_written_back_is_treated_as_a_write() {
    for cause in [Cause::CacheFull, Cause::BaseChunkAway] {
        for closed in [false, true] {
            let f = Failing::new(cause);
            let files = Files::new(&f.fs);
            let what = format!("{cause:?}, closed: {closed}");
            let fh = files.open(f.ino);
            if closed {
                assert_eq!(files.close(f.ino, fh), Ok(()));
            }
            f.page_writeback();
            f.begin();
            assert_eq!(files.sync_view(), Err(f.expected()), "{what}");
            let fh = if closed { files.open(f.ino) } else { fh };
            for _ in 0..2 {
                assert_eq!(files.fsync(f.ino, fh), Err(f.expected()), "{what}");
            }
            assert!(f.nothing_is_published(), "{what}");
            f.end();
            assert_eq!(files.fsync(f.ino, fh), Ok(()), "{what}");
            assert!(f.published() == new(), "{what}: a success, and no writes");
        }
    }
}

/// A chunk that is sealed while the program still writes: the write fails, and
/// what was written so far is published later.
#[test]
fn a_seal_into_a_full_cache_fails_the_write_and_keeps_the_rest() {
    let f = Failing::new(Cause::CacheFull);
    let files = Files::new(&f.fs);
    let fh = files.open(f.ino);
    let old_chunks =
        f.fs.chunk_list(&f.fs.load_manifest(f.ino).unwrap())
            .unwrap();
    f.begin();
    let data = pattern(4 * CHUNK, 5);
    let mut refused = 0;
    for (n, part) in data.chunks(CHUNK / 2).enumerate() {
        let at = (n * CHUNK / 2) as u64;
        if let Err(code) = f.fs.do_write(f.ino, at, part) {
            assert_eq!(code, Code::NoSpace);
            // It may say yes to the writes that were accepted, if it means it.
            if files.fsync(f.ino, fh).is_ok() {
                let published = f.published();
                let accepted = at as usize;
                assert!(
                    published[..accepted] == data[..accepted],
                    "a success, and no writes"
                );
            }
            refused += 1;
            f.end();
            for hash in old_chunks.values() {
                f.s.cache.set_state(hash, ChunkState::Clean);
            }
            f.fs.do_write(f.ino, at, part).unwrap();
        }
    }
    assert_eq!(refused, 1);
    assert_eq!(files.fsync(f.ino, fh), Ok(()));
    assert!(f.published() == data);
}
