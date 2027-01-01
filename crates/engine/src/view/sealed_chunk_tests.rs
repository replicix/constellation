//! A chunk sealed for eager upload, and another node that changes the file
//! before the close: the close brings in the bytes this session wrote, and
//! every other byte is what is published there now.

use super::chunk_image_tests::{evict_clean, pattern, read_all, shared, view, Shared};
use super::*;
use constellation_fs_core::types::ROOT_INO;

const CHUNK: u32 = 16;
/// What the session writes: chunk 1 from its middle on, and on into chunk 2,
/// which seals chunk 1.
const AT: usize = 24;
const OWN: &[u8] = b"written here";

/// Two nodes with one file open: four chunks, published.
struct Nodes {
    s: Shared,
    here: View,
    there: View,
    ino: Ino,
}

fn nodes(content: &[u8]) -> Nodes {
    let s = shared();
    let here = view(&s, "staging-here", CHUNK, 1 << 30);
    let there = view(&s, "staging-there", CHUNK, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    here.do_write(ino, 0, content).unwrap();
    here.flush_inode(ino, false).unwrap();
    Nodes {
        s,
        here,
        there,
        ino,
    }
}

impl Nodes {
    /// [`nodes`] with `own` written here at [`AT`]: chunk 1 is sealed.
    fn sealed(content: &[u8], own: &[u8]) -> Self {
        let nodes = nodes(content);
        nodes.here.do_write(nodes.ino, AT as u64, own).unwrap();
        let shard = nodes.here.writes.lock(nodes.ino);
        let ws = &shard[&nodes.ino];
        let sealed = ws.sealed.contains_key(&1) || ws.sealed_zeros.contains(&1);
        assert!(sealed, "setup: chunk 1 is sealed");
        drop(shard);
        nodes
    }

    fn cut_there(&self, size: u64) {
        let mut w = super::lock_gate::Waiter::cancel(None);
        self.there
            .setattr_size(FileRef::found(self.ino, Instant::now()), size, &mut w)
            .unwrap();
        self.there.flush_inode(self.ino, false).unwrap();
    }

    fn write_there(&self, at: usize, data: &[u8]) {
        self.there.do_write(self.ino, at as u64, data).unwrap();
        self.there.flush_inode(self.ino, false).unwrap();
    }

    fn close_here(&self) -> Vec<u8> {
        self.here.flush_inode(self.ino, false).unwrap();
        assert!(!self.here.writes.has_session(self.ino), "not published");
        read_all(&self.there, self.ino)
    }

    /// The chunk that is published at `idx`.
    fn published(&self, idx: u64) -> ChunkHash {
        let manifest = self.there.load_manifest(self.ino).unwrap();
        self.there.chunk_list(&manifest).unwrap()[&idx]
    }
}

fn old() -> Vec<u8> {
    pattern(4 * CHUNK as usize, 5)
}

/// `there` as the other node left the file, `own` laid over it.
fn with(mut there: Vec<u8>, own: &[u8]) -> Vec<u8> {
    let end = AT + own.len();
    there.resize(there.len().max(end), 0);
    there[AT..end].copy_from_slice(own);
    there
}

/// Another node's new version, which has the old bytes where this one writes: after a
/// try that failed, only changes of other parts are merged (ADR-173).
fn new_elsewhere(chunks: u32) -> Vec<u8> {
    let new = pattern((chunks * CHUNK) as usize, 77);
    with(new, &old()[AT..AT + OWN.len()])
}

#[test]
fn a_cut_to_nothing_leaves_only_what_was_written_here() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.cut_there(0);
    assert_eq!(nodes.close_here(), with(Vec::new(), OWN));
}

/// The other node makes the file longer, or shorter, before the close, which
/// lays the session over that. What is written here afterwards leaves the file
/// at that length.
#[test]
fn a_write_after_a_rebased_close_keeps_the_new_length() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.write_there(100, b"longer");
    let longer = nodes.close_here();
    assert_eq!(longer.len(), 106);
    nodes.here.do_write(nodes.ino, 2, b"x").unwrap();
    let mut expected = longer;
    expected[2] = b'x';
    assert_eq!(nodes.close_here(), expected);

    let nodes = Nodes::sealed(&old(), OWN);
    nodes.cut_there(20);
    let shorter = nodes.close_here();
    assert_eq!(shorter.len(), AT + OWN.len());
    nodes.here.do_write(nodes.ino, 2, b"x").unwrap();
    let mut expected = shorter;
    expected[2] = b'x';
    assert_eq!(nodes.close_here(), expected);
}

#[test]
fn a_cut_into_the_chunk() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.cut_there(20);
    assert_eq!(nodes.close_here(), with(old()[..20].to_vec(), OWN));
}

/// The file ends inside the sealed chunk now, before the end it had here:
/// also where the base has nothing (the second content), what is published is
/// no longer than the file.
#[test]
fn a_file_that_ends_in_a_sealed_chunk() {
    let mut hole = old();
    hole[CHUNK as usize..2 * CHUNK as usize].fill(0);
    for content in [old(), hole] {
        let nodes = nodes(&content);
        // Sealed by the pressure on staging in production: one write, whose
        // chunk no run of writes went past.
        nodes.here.do_write(nodes.ino, 18, b"own").unwrap();
        {
            let manifest = nodes.here.load_manifest(nodes.ino).unwrap();
            let chunks = nodes.here.chunk_list(&manifest).unwrap();
            let base = ImageBase {
                chunks: &chunks,
                file_len: manifest.file_len,
            };
            let mut shard = nodes.here.writes.lock(nodes.ino);
            let ws = shard.get_mut(&nodes.ino).unwrap();
            nodes.here.seal_chunks(nodes.ino, ws, [1], &base).unwrap();
        }
        nodes.cut_there(17);
        let mut expected = content[..17].to_vec();
        expected.extend_from_slice(b"\0own");
        assert_eq!(nodes.close_here(), expected);
        let chunk = nodes.here.fetch_chunk(&nodes.published(1)).unwrap();
        assert_eq!(chunk.len(), expected.len() - CHUNK as usize);
    }
}

#[test]
fn a_cut_and_longer_again() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.cut_there(0);
    nodes.cut_there(4 * u64::from(CHUNK));
    assert_eq!(nodes.close_here(), with(vec![0; 4 * CHUNK as usize], OWN));
}

/// The manifest is as long as it was, and only its chunks tell.
#[test]
fn a_cut_and_written_again_to_the_same_length() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.cut_there(0);
    let new = pattern(4 * CHUNK as usize, 77);
    nodes.write_there(0, &new);
    assert_eq!(nodes.close_here(), with(new, OWN));
}

/// Cut below the sealed chunk, then longer than before, all between two looks
/// of this node: it never sees the shorter length. What is published is the
/// other node's file all the same, zeros where that has none.
#[test]
fn a_cut_nobody_saw_before_the_file_was_longer_again() {
    let new = pattern(5 * CHUNK as usize, 77);
    for from in [8, 4 * CHUNK as usize + 8] {
        let nodes = Nodes::sealed(&old(), OWN);
        nodes.cut_there(8);
        nodes.write_there(from, &new[from..]);
        let mut there = old()[..8].to_vec();
        there.resize(from, 0);
        there.extend_from_slice(&new[from..]);
        assert_eq!(nodes.close_here(), with(there, OWN), "from {from}");
    }
}

/// A session that writes [`OWN`], opened here while the other node's cut to 8
/// was applied: it has the manifest from before it and the size from after it.
fn opened_across_a_cut() -> Nodes {
    let nodes = nodes(&old());
    let before = nodes.here.load_manifest(nodes.ino).unwrap();
    nodes.cut_there(8);
    nodes
        .here
        .write_state(&mut nodes.here.writes.lock(nodes.ino), nodes.ino, &before)
        .unwrap();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    nodes
}

#[test]
fn what_follows_a_cut_that_came_at_the_open_stays() {
    let new = pattern(5 * CHUNK as usize, 77);
    let nodes = opened_across_a_cut();
    nodes.write_there(0, &new);
    assert_eq!(nodes.close_here(), with(new, OWN));
}

/// A cut made here after that is one of what the other node had left, not of
/// what it writes afterwards.
#[test]
fn what_follows_a_cut_here_after_one_that_came_at_the_open_stays() {
    let new = pattern(5 * CHUNK as usize, 77);
    let nodes = opened_across_a_cut();
    nodes.here.do_write(nodes.ino, 60, b"cut").unwrap();
    nodes.here.truncate(nodes.ino, 40).unwrap();
    nodes.here.do_write(nodes.ino, 60, b"own").unwrap();
    nodes.write_there(0, &new);
    let mut expected = new;
    expected[60..63].copy_from_slice(b"own");
    assert_eq!(nodes.close_here(), with(expected, OWN));
}

/// The session keeps the manifest it was opened on, so it keeps the cut that
/// this one lacks: it reads, and composes first, what it did before.
#[test]
fn a_failed_close_does_not_forget_a_cut_that_came_at_the_open() {
    let new = new_elsewhere(5);
    let nodes = opened_across_a_cut();
    nodes.write_there(0, &new);
    let seen = || {
        let shard = nodes.here.writes.lock(nodes.ino);
        let ws = &shard[&nodes.ino];
        let base = ws.base.as_ref().unwrap();
        let composed = nodes.here.compose_manifest(ws, base, ws.file_len);
        let composed = composed.unwrap().0;
        drop(shard);
        (composed, read_all(&nodes.here, nodes.ino))
    };
    let before = seen();
    let base = nodes.published(1);
    let bytes = nodes.s.cache.get_shared(&base).unwrap().expect("cached");
    nodes.s.cache.remove(&base).unwrap();
    assert!(nodes.here.flush_inode(nodes.ino, false).is_err());
    let cache = &nodes.s.cache;
    cache.insert(&base, &bytes, ChunkState::Dirty).unwrap();
    assert!(seen() == before, "the session changed");
    assert_eq!(nodes.close_here(), with(new, OWN));
}

/// The same file unlinked after the failed close: nothing of it is published
/// any more, and whoever has it open reads what the session had, not a byte of
/// what the other node cut.
#[test]
fn an_unlinked_file_does_not_show_a_cut_that_came_at_the_open() {
    let nodes = opened_across_a_cut();
    nodes.write_there(CHUNK as usize, b"next");
    let base = nodes.published(1);
    let bytes = nodes.s.cache.get_shared(&base).unwrap().expect("cached");
    nodes.s.cache.remove(&base).unwrap();
    assert!(nodes.here.flush_inode(nodes.ino, false).is_err());
    let cache = &nodes.s.cache;
    cache.insert(&base, &bytes, ChunkState::Dirty).unwrap();
    let published = nodes.s.meta.manifest(nodes.ino).unwrap();
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    assert_eq!(nodes.here.flush_inode(nodes.ino, false), Ok(()));
    assert_eq!(nodes.s.meta.manifest(nodes.ino).unwrap(), published);
    let expected = with(old()[..8].to_vec(), OWN);
    assert_eq!(read_all(&nodes.here, nodes.ino), expected);
}

#[test]
fn patches_of_two_nodes_in_a_sealed_chunk_both_stay() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.write_there(17, b"there");
    let mut patched = old();
    patched[17..22].copy_from_slice(b"there");
    assert_eq!(nodes.close_here(), with(patched, OWN));
}

/// The last close has the bytes both wrote, and no others.
#[test]
fn overlapping_patches_in_a_sealed_chunk() {
    let nodes = Nodes::sealed(&old(), OWN);
    nodes.write_there(20, b"THERE...");
    let mut patched = old();
    patched[20..28].copy_from_slice(b"THERE...");
    assert_eq!(nodes.close_here(), with(patched, OWN));
}

/// A sealed chunk of zeros has no copy, and is a hole only as far as the
/// session wrote it.
#[test]
fn a_chunk_of_zeros_does_not_wipe_what_another_node_wrote() {
    let zeros = [0; 12];
    let nodes = Nodes::sealed(&[0; 4 * CHUNK as usize], &zeros);
    let new = pattern(4 * CHUNK as usize, 77);
    nodes.write_there(0, &new);
    assert_eq!(nodes.close_here(), with(new, &zeros));
}

/// The same, and the session writes into the chunk again.
#[test]
fn a_chunk_of_zeros_written_again() {
    let zeros = [0; 12];
    let nodes = Nodes::sealed(&[0; 4 * CHUNK as usize], &zeros);
    nodes.here.do_write(nodes.ino, 26, b"again").unwrap();
    let new = pattern(4 * CHUNK as usize, 77);
    nodes.write_there(0, &new);
    let mut expected = with(new, &zeros);
    expected[26..31].copy_from_slice(b"again");
    assert_eq!(nodes.close_here(), expected);
}

/// Chunks punched here are zeros, whatever another node writes there.
#[test]
fn a_punched_chunk_stays_punched() {
    let nodes = nodes(&old());
    let chunk = u64::from(CHUNK);
    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    nodes
        .here
        .do_fallocate(nodes.ino, chunk, chunk, punch)
        .unwrap();
    nodes.here.do_write(nodes.ino, AT as u64, OWN).unwrap();
    let new = pattern(4 * CHUNK as usize, 77);
    nodes.write_there(0, &new);
    let mut expected = new;
    expected[CHUNK as usize..2 * CHUNK as usize].fill(0);
    assert_eq!(nodes.close_here(), with(expected, OWN));
}

/// Both chunks have to come from the store.
#[test]
fn the_new_base_is_evicted() {
    let nodes = Nodes::sealed(&old(), OWN);
    let new = pattern(4 * CHUNK as usize, 77);
    nodes.write_there(0, &new);
    evict_clean(&nodes.s);
    assert_eq!(nodes.close_here(), with(new, OWN));
}

/// Fails closed: nothing is published, the session stays, and the next close
/// comes out right.
#[test]
fn the_new_base_cannot_be_read() {
    let nodes = Nodes::sealed(&old(), OWN);
    let new = new_elsewhere(4);
    nodes.write_there(0, &new);
    let base = nodes.published(1);
    let bytes = nodes.s.cache.get_shared(&base).unwrap().expect("cached");
    nodes.s.cache.remove(&base).unwrap();
    let failed = nodes.here.flush_inode(nodes.ino, false);
    assert!(failed.is_err(), "published over a base it could not read");
    assert!(nodes.here.writes.has_session(nodes.ino), "the session");
    assert_eq!(nodes.published(1), base, "something was published");
    let cache = &nodes.s.cache;
    cache.insert(&base, &bytes, ChunkState::Dirty).unwrap();
    assert_eq!(nodes.close_here(), with(new, OWN));
}

/// The flush first composes over the manifest the session was opened on. If it
/// cannot read a chunk of that, nothing is lost either: the session stays as it
/// was, and the next close publishes all of it. The chunk is sealed over what
/// the other node made of it meanwhile, or only staged.
#[test]
fn a_chunk_of_the_first_base_cannot_be_read() {
    for sealed in [true, false] {
        let nodes = nodes(&old());
        nodes.here.do_write(nodes.ino, 56, b"first").unwrap();
        let base = nodes.published(1);
        nodes.write_there(CHUNK as usize, b"there");
        let own = if sealed { OWN } else { &OWN[..4] };
        nodes.here.do_write(nodes.ino, AT as u64, own).unwrap();
        let state = || {
            let shard = nodes.here.writes.lock(nodes.ino);
            let ws = shard.get(&nodes.ino).expect("the session");
            assert_eq!(ws.sealed.contains_key(&1), sealed, "setup");
            (ws.floor, ws.own_cut.clone(), ws.own_end, ws.file_len)
        };
        let before = state();
        let bytes = nodes.s.cache.get_shared(&base).unwrap().expect("cached");
        nodes.s.cache.remove(&base).unwrap();
        let failed = nodes.here.flush_inode(nodes.ino, false);
        assert_eq!(failed, Err(Code::Io), "sealed: {sealed}");
        assert_eq!(state(), before);
        let cache = &nodes.s.cache;
        cache.insert(&base, &bytes, ChunkState::Dirty).unwrap();
        let mut expected = with(old(), own);
        expected[CHUNK as usize..][..5].copy_from_slice(b"there");
        expected[56..61].copy_from_slice(b"first");
        assert_eq!(nodes.close_here(), expected, "sealed: {sealed}");
    }
}

/// The file changes again each time the chunk has been made again: every
/// attempt is composed over the manifest its commit checks.
#[test]
fn a_file_that_changes_while_the_chunk_is_made_again() {
    let nodes = Nodes::sealed(&old(), OWN);
    let mut ws = nodes
        .here
        .writes
        .lock(nodes.ino)
        .remove(&nodes.ino)
        .unwrap();
    let base = ws.base.clone().unwrap();
    let (bytes, dirty) = nodes
        .here
        .compose_manifest(&ws, &base, ws.file_len)
        .unwrap();
    let mut rounds = 0u8;
    let done = nodes.here.commit_manifest_with_rebase(
        nodes.ino,
        &mut ws,
        base,
        bytes,
        dirty,
        |base, bytes, len, _| {
            rounds += 1;
            if rounds < 4 {
                nodes.write_there(0, &pattern(4 * CHUNK as usize, rounds));
            }
            let current = nodes.there.load_manifest(nodes.ino).unwrap().encode();
            if base.encode() != current {
                return Err(MutateFail::Conflict { manifest: None });
            }
            let (ino, dirty) = (nodes.ino, Vec::new());
            nodes
                .s
                .meta
                .set_manifest_dirty(ino, Some(&current), bytes, len, None, None, &dirty)
                .unwrap();
            Ok(())
        },
    );
    done.unwrap();
    assert_eq!(rounds, 4);
    let last = pattern(4 * CHUNK as usize, 3);
    assert_eq!(read_all(&nodes.there, nodes.ino), with(last, OWN));
}

/// Nobody else wrote: the close reads no chunk (the base is nowhere to be
/// had), and uploads what it did before: the sealed chunk and the one still
/// staged.
#[test]
fn an_undisturbed_close_reads_and_uploads_nothing_more() {
    let mut content = old();
    content[CHUNK as usize..AT].fill(0);
    for own in [OWN, &[0; 12]] {
        let nodes = Nodes::sealed(&content, own);
        // The last chunk written is staged; its base is needed as ever.
        let staged = ((AT + own.len()) / CHUNK as usize) as u64;
        for idx in (0..4).filter(|idx| *idx != staged) {
            nodes.s.cache.remove(&nodes.published(idx)).unwrap();
        }
        let before = nodes.s.meta.pending_uploads().unwrap().len();
        nodes.here.flush_inode(nodes.ino, false).unwrap();
        let after = nodes.s.meta.pending_uploads().unwrap().len();
        assert_eq!(after - before, 1, "only the staged chunk is new");
    }
}

/// Cut here, inside a sealed chunk of zeros: that is no other base.
#[test]
fn a_cut_here_in_a_chunk_of_zeros_reads_nothing() {
    let mut content = old();
    content[CHUNK as usize..AT].fill(0);
    let nodes = Nodes::sealed(&content, &[0; 12]);
    nodes.here.truncate(nodes.ino, 28).unwrap();
    nodes.s.cache.remove(&nodes.published(1)).unwrap();
    content.truncate(AT);
    content.resize(28, 0);
    assert_eq!(nodes.close_here(), content);
}
