//! A write session whose flush cannot read a chunk it needs: the last close
//! answers the error and leaves the session. How its writes get published after
//! all, and how a user gets rid of them.

use super::chunk_image_tests::{pattern, read_all, shared, view, Shared};
use super::commit_doubt_tests::{sequencer, serve};
use super::durable_ack_tests::holder_fs;
use super::staged_damage_tests::Files;
use super::*;
use constellation_fs_core::types::ROOT_INO;
use constellation_meta::RowCommit;
use constellation_vfs::{Blocking, Caller, Fh, Name, OpCtx, OpKind, RenameFlags, SetAttr, Vfs};

const CHUNK: usize = 4096;

/// `f`, two chunks published, and a few bytes written over the first one, whose
/// chunk nobody can read: the last close failed.
struct Left {
    s: Shared,
    fs: View,
    ino: Ino,
    chunk: (ChunkHash, Bytes),
}

fn left() -> Left {
    let s = shared();
    let fs = view(&s, "staging", CHUNK as u32, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    fs.do_write(ino, 0, &old()).unwrap();
    fs.flush_inode(ino, false).unwrap();
    let manifest = fs.load_manifest(ino).unwrap();
    let hash = fs.chunk_list(&manifest).unwrap()[&0];
    let bytes = s.cache.get_shared(&hash).unwrap().expect("cached");
    let files = Files::new(&fs);
    let fh = files.open(ino);
    files.write(ino, fh, 100, b"new");
    s.cache.remove(&hash).unwrap();
    for _ in 0..2 {
        assert_eq!(files.fsync(ino, fh), Err(Code::Io));
    }
    assert_eq!(files.close(ino, fh), Err(Code::Io));
    assert!(fs.writes.has_session(ino), "the close lost the writes");
    let chunk = (hash, bytes);
    Left { s, fs, ino, chunk }
}

/// `test` with a [`left`] on a node that has a sequencer, as every mount has: what is
/// not published can become a conflict copy there.
fn left_with_a_sequencer(test: impl FnOnce(&Left) + Send) {
    let mut left = left();
    let (mut holder, _dir, mut core) = holder_fs(left.s.meta.clone(), false);
    left.fs.sync = holder.sync.take();
    let session = left.s.meta.session();
    session.set_durable(false, u64::MAX, false, RowCommit::LONE, true);
    let left = &left;
    let answer = |op: &_, rid| sequencer(&left.s, op, rid);
    serve(&mut core, answer, || test(left), || Ok(()));
}

fn publish_left(fs: &View) -> Vec<String> {
    fs.publish_left(Duration::from_secs(60), true)
}

fn old() -> Vec<u8> {
    pattern(2 * CHUNK, 3)
}

impl Left {
    fn setattr_size(&self, fh: Option<Fh>, size: u64) -> Result<(), Code> {
        let set = SetAttr {
            size: Some(size),
            ..SetAttr::default()
        };
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Setattr, &caller);
        Blocking::run(|r| self.fs.setattr(&cx, self.ino, fh, &set, r))
            .map(drop)
            .map_err(|e| e.code())
    }

    fn unlink(&self, name: &str) {
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Unlink, &caller);
        Blocking::run(|r| self.fs.unlink(&cx, ROOT_INO, Name::new(name), r)).unwrap();
    }

    fn rename(&self, from: &str, to: &str) {
        let caller = Caller::new(0, 0, None);
        let cx = OpCtx::new(OpKind::Rename, &caller);
        let (from, to, flags) = (Name::new(from), Name::new(to), RenameFlags::empty());
        Blocking::run(|r| {
            let r = constellation_vfs::Unit(r);
            self.fs.rename(&cx, ROOT_INO, from, ROOT_INO, to, flags, r)
        })
        .unwrap();
    }

    fn chunk_is_back(&self) {
        let (hash, bytes) = &self.chunk;
        self.s.cache.insert(hash, bytes, ChunkState::Dirty).unwrap();
    }

    fn assert_published(&self) {
        assert_eq!(Files::new(&self.fs).sync_view(), Ok(()));
        self.assert_nothing_left();
        let mut expected = old();
        expected[100..103].copy_from_slice(b"new");
        assert_eq!(read_all(&self.fs, self.ino), expected);
    }

    fn assert_nothing_left(&self) {
        assert!(!self.fs.writes.has_session(self.ino), "still there");
        assert_eq!(publish_left(&self.fs), Vec::<String>::new());
        assert_eq!(Files::new(&self.fs).sync_view(), Ok(()));
    }
}

/// As long as the chunk stays away nothing says it is done, and the file is
/// named. Once it is back, the next `syncfs` publishes the writes.
#[test]
fn what_a_failed_last_close_left_is_named_and_published_later() {
    let left = left();
    let files = Files::new(&left.fs);
    for _ in 0..2 {
        assert_eq!(publish_left(&left.fs), [format!("/f ({})", Code::Io)]);
        assert_eq!(files.sync_view(), Err(Code::Io));
    }
    let late = left.fs.publish_left(Duration::ZERO, true);
    assert_eq!(late, [format!("/f ({})", Code::TimedOut)]);
    left.chunk_is_back();
    left.assert_published();
}

#[test]
fn deleting_the_file_ends_it() {
    let left = left();
    left.unlink("f");
    left.assert_nothing_left();
}

/// The file still has a name then: its writes stay, and are published once they
/// can be.
#[test]
fn deleting_one_of_its_names_does_not() {
    let changes: [fn(&Left); 3] = [
        |left| left.unlink("f"),
        |left| left.rename("f", "g"),
        // The name was looked up here before another node gave it to another
        // file, and that one was deleted.
        |left| {
            left.fs.reap_after_unlink(left.ino);
        },
    ];
    for change in changes {
        let left = left();
        left.s.meta.link(left.ino, ROOT_INO, "g").unwrap();
        change(&left);
        left.chunk_is_back();
        left.assert_published();
    }
}

/// Deleted by another node, and its orphan is gone. `syncfs` says so, once if
/// nobody has the file open, and publishes the other files all the same.
#[test]
fn a_file_deleted_elsewhere_does_not_keep_syncfs_from_the_others() {
    for open in [false, true] {
        left_with_a_sequencer(|left| {
            let files = Files::new(&left.fs);
            let fh = open.then(|| files.open(left.ino));
            left.chunk_is_back();
            left.s.meta.unlink(ROOT_INO, "f").unwrap();
            left.s.meta.reap_orphan(left.ino).unwrap();
            let others: Vec<Ino> = (0..4)
                .map(|n| {
                    let name = format!("other{n}");
                    let ino = left
                        .s
                        .meta
                        .create(ROOT_INO, &name, 0o644, 0, 0)
                        .unwrap()
                        .ino;
                    left.fs.do_write(ino, 0, b"written").unwrap();
                    ino
                })
                .collect();
            assert_eq!(files.sync_view(), Err(Code::Stale));
            for ino in others {
                assert!(!left.fs.writes.has_session(ino), "not published");
            }
            // (A descriptor still reads what it wrote; its close says it is gone.)
            assert_eq!(left.fs.writes.has_session(left.ino), open);
            if let Some(fh) = fh {
                assert_eq!(files.close(left.ino, fh), Err(Code::Stale));
            }
            left.assert_nothing_left();
            assert_eq!(left.s.meta.pending_replays().unwrap().len(), 1, "copies");
        });
    }
}

#[test]
fn writing_the_whole_chunk_again_ends_it() {
    let left = left();
    let files = Files::new(&left.fs);
    let fh = files.open(left.ino);
    files.write(left.ino, fh, 0, &[7; CHUNK]);
    assert_eq!(files.close(left.ino, fh), Ok(()));
    let mut expected = old();
    expected[..CHUNK].fill(7);
    left.assert_nothing_left();
    assert_eq!(read_all(&left.fs, left.ino), expected);
}

/// Through a descriptor that can write, as a shell's `>` does it. By its path
/// alone the writes would have to be published first: refused, and nothing is
/// cut.
#[test]
fn emptying_the_file_ends_it() {
    let left = left();
    let files = Files::new(&left.fs);
    assert_eq!(left.setattr_size(None, 0), Err(Code::Io));
    let size = left.s.meta.getattr(left.ino).unwrap().unwrap().size;
    assert_eq!(size, 2 * CHUNK as u64, "a refused truncate cut the file");
    assert!(left.fs.writes.has_session(left.ino));

    let fh = files.open(left.ino);
    left.setattr_size(Some(fh), 0).unwrap();
    assert_eq!(files.close(left.ino, fh), Ok(()));
    left.assert_nothing_left();
    assert_eq!(read_all(&left.fs, left.ino), b"");
}

/// A session without a base loads the manifest at the flush.
#[test]
fn a_manifest_that_cannot_be_read_does_not_lose_the_session() {
    let s = shared();
    let fs = view(&s, "staging", CHUNK as u32, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    fs.do_write(ino, 0, b"written").unwrap();
    fs.writes.lock(ino).get_mut(&ino).unwrap().base = None;
    constellation_meta::fail_reads_on_this_thread_for_tests("manifest", 0, 1);
    assert!(fs.flush_inode(ino, false).is_err());
    let armed = constellation_meta::armed_read_faults_for_tests("manifest");
    assert_eq!(armed, 0, "setup: another read failed");
    fs.flush_inode(ino, false).unwrap();
    assert!(!fs.writes.has_session(ino));
    assert_eq!(read_all(&fs, ino), b"written");
}

/// What one file meets says nothing about the others: they are published.
#[test]
fn a_file_that_cannot_be_published_does_not_cost_the_others() {
    let left = left();
    let mut others = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let ino = left.s.meta.create(ROOT_INO, name, 0o644, 0, 0).unwrap().ino;
        left.fs.do_write(ino, 0, name.as_bytes()).unwrap();
        others.push((ino, name));
    }
    assert_eq!(publish_left(&left.fs), [format!("/f ({})", Code::Io)]);
    for (ino, name) in others {
        assert!(!left.fs.writes.has_session(ino), "{name}");
        assert_eq!(read_all(&left.fs, ino), name.as_bytes());
    }
}

/// Deleted by another node: there is no name to publish it under. (Without the
/// chunk the sequencer is not asked, and it is named.)
#[test]
fn a_file_that_is_gone_is_not_named() {
    left_with_a_sequencer(|left| {
        left.s.meta.unlink(ROOT_INO, "f").unwrap();
        left.s.meta.reap_orphan(left.ino).unwrap();
        assert!(left.fs.writes.has_session(left.ino), "setup");
        assert_eq!(publish_left(&left.fs).len(), 1);
        left.chunk_is_back();
        assert_eq!(publish_left(&left.fs), Vec::<String>::new());
        assert_eq!(left.s.meta.pending_replays().unwrap().len(), 1, "copies");
    });
}
