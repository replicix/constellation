//! A session that writes and truncates a file, and another node that publishes
//! a change of it before the session does. The truncate removes what it was
//! made on, and nothing that is newer.

use super::chunk_image_tests::{read_all, shared, view};
use super::commit_doubt_tests::{conflict_copy, old, with, Nodes};
use super::*;
use constellation_authority::ClientReply;
use constellation_fs_core::types::ROOT_INO;
use constellation_vfs::FallocateMode;
use std::collections::BTreeMap;

/// `old` (four chunks of 16 bytes), or none of it.
fn nodes(empty: bool) -> Nodes {
    let mut nodes = Nodes::new();
    if empty {
        nodes.here.truncate(nodes.ino, 0).unwrap();
        assert_eq!(nodes.close_until_known(), Ok(()));
    }
    nodes
}

const NEWER: [u8; 50] = [9; 50];

/// Cut above what is published, the file loses only what the session itself
/// had written: all the other node publishes stays, below what is written here.
#[test]
fn a_cut_of_unpublished_writes_leaves_what_another_node_publishes() {
    for (to, at) in [(30, 0), (30, 40), (0, 0), (0, 20), (30, 30), (16, 16)] {
        let mut nodes = nodes(true);
        nodes.here.do_write(nodes.ino, 0, &[7; 60]).unwrap();
        nodes.here.truncate(nodes.ino, to as u64).unwrap();
        nodes.write_there(at, &NEWER);
        assert_eq!(nodes.close_until_known(), Ok(()));
        let there = with(vec![0; at], at, &NEWER);
        let expected = with(there, 0, &vec![7; to]);
        assert_eq!(nodes.file(), expected, "cut to {to}, written at {at}");
    }
}

/// The same with a published file that ends where the cut is, or before it.
#[test]
fn a_cut_at_or_past_the_published_end_leaves_what_another_node_appends() {
    for to in [64, 70] {
        let mut nodes = nodes(false);
        nodes.here.do_write(nodes.ino, 60, &[7; 40]).unwrap();
        nodes.here.truncate(nodes.ino, to as u64).unwrap();
        nodes.write_there(80, &NEWER);
        assert_eq!(nodes.close_until_known(), Ok(()));
        let own = with(old(), 60, &vec![7; to - 60]);
        assert_eq!(nodes.file(), with(own, 80, &NEWER), "cut to {to}");
    }
}

/// The other node changes what lies below the cut, or cuts the file itself:
/// the rest is what the truncate was made on, and goes.
#[test]
fn a_cut_holds_over_changes_below_it() {
    let elsewhere = |n: &Nodes| n.write_there(2, b"there");
    let same_chunk = |n: &Nodes| n.write_there(17, b"there");
    let cut_there = |n: &Nodes| {
        n.there.truncate(n.ino, 40).unwrap();
        n.there.flush_inode(n.ino, false).unwrap();
    };
    let below = |n: &Nodes| {
        n.there.truncate(n.ino, 10).unwrap();
        n.there.flush_inode(n.ino, false).unwrap();
    };
    let was = || with(old()[..28].to_vec(), 24, b"own");
    for (change, expected) in [
        (&elsewhere as &dyn Fn(&Nodes), with(was(), 2, b"there")),
        (&same_chunk, with(was(), 17, b"there")),
        (&cut_there, was()),
        (&below, {
            let mut left = with(old()[..10].to_vec(), 24, b"own");
            left.resize(28, 0);
            left
        }),
    ] {
        let mut nodes = nodes(false);
        nodes.here.do_write(nodes.ino, 24, b"own").unwrap();
        nodes.here.truncate(nodes.ino, 28).unwrap();
        change(&nodes);
        assert_eq!(nodes.close_until_known(), Ok(()));
        assert_eq!(nodes.file(), expected);
    }
}

/// The other node has written where the truncate had removed something: those
/// bytes stay, and the session's file becomes a conflict copy, with an error.
#[test]
fn a_cut_that_another_node_wrote_past_is_kept_beside_the_file() {
    for (at, data) in [
        (20, &NEWER[..20]),
        (30, &NEWER[..1]),
        (40, &NEWER[..2]),
        (60, &NEWER[..]),
        (64, &NEWER[..]),
        (90, &NEWER[..5]),
    ] {
        let mut nodes = nodes(false);
        nodes.here.do_write(nodes.ino, 24, b"own").unwrap();
        nodes.here.truncate(nodes.ino, 28).unwrap();
        nodes.write_there(at, data);
        assert_eq!(nodes.close_until_known(), Err(Code::Io), "at {at}");
        assert_eq!(nodes.file(), with(old(), at, data), "at {at}");
        let session = with(old()[..28].to_vec(), 24, b"own");
        assert_eq!(conflict_copy(&nodes.here), session, "at {at}");
        assert!(!nodes.here.writes.has_session(nodes.ino));
        assert_eq!(nodes.close_until_known(), Ok(()));
    }
}

/// The chunk that the truncate was made on is gone, so nobody can tell what is
/// new in the one that replaced it.
#[test]
fn a_cut_of_a_chunk_that_cannot_be_read_is_kept_beside_the_file() {
    let mut nodes = nodes(false);
    nodes.here.do_write(nodes.ino, 24, &[7; 8]).unwrap();
    nodes.here.truncate(nodes.ino, 28).unwrap();
    let manifest = nodes.here.load_manifest(nodes.ino).unwrap();
    let chunk = nodes.here.chunk_list(&manifest).unwrap()[&1];
    nodes.write_there(17, b"there");
    nodes.s.cache.remove(&chunk).unwrap();
    assert_eq!(nodes.close_until_known(), Err(Code::Io));
    assert_eq!(nodes.file(), with(old(), 17, b"there"));
    assert_eq!(conflict_copy(&nodes.here).len(), 28);
}

/// Two truncates in one session, and a change of the other node's between them:
/// the second was made on that, if it is the lower one.
#[test]
fn the_lower_of_two_cuts_removes_what_came_between_them() {
    let mut nodes = nodes(false);
    nodes.here.do_write(nodes.ino, 2, b"own").unwrap();
    nodes.here.truncate(nodes.ino, 40).unwrap();
    nodes.write_there(30, &NEWER);
    nodes.here.truncate(nodes.ino, 20).unwrap();
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.file(), with(old()[..20].to_vec(), 2, b"own"));
}

/// The higher one does not count for what the lower one left.
#[test]
fn the_higher_of_two_cuts_does_not_hide_a_change_between_them() {
    let mut nodes = nodes(false);
    nodes.here.truncate(nodes.ino, 20).unwrap();
    nodes.write_there(30, &NEWER);
    nodes.here.do_write(nodes.ino, 60, b"own").unwrap();
    nodes.here.truncate(nodes.ino, 50).unwrap();
    assert_eq!(nodes.close_until_known(), Err(Code::Io));
    assert_eq!(nodes.file(), with(old(), 30, &NEWER));
}

/// A truncate after a commit in doubt that had landed is one of what landed,
/// though the replica here did not have it at the time.
#[test]
fn a_cut_after_a_commit_in_doubt_is_one_of_what_landed() {
    let mut nodes = nodes(true);
    let before = nodes.here.load_manifest(nodes.ino).unwrap();
    nodes.here.do_write(nodes.ino, 0, &[7; 60]).unwrap();
    let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
    assert_eq!(closed, Err(Code::Io));
    {
        let mut writes = nodes.here.writes.lock(nodes.ino);
        nodes
            .here
            .truncate_locked(&mut writes, nodes.ino, 30, &before)
            .unwrap();
    }
    nodes.write_there(5, b"there");
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.file(), with(vec![7; 30], 5, b"there"));
}

/// Punched after a commit that landed in doubt, and then cut in two: the rest
/// of the chunk is the other node's. Punched before it, all of it is.
#[test]
fn a_cut_forgets_the_zeros_it_removes_after_a_commit_in_doubt() {
    let punch = |nodes: &Nodes| {
        let mode = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
        nodes.here.do_fallocate(nodes.ino, 16, 32, mode).unwrap();
    };
    for since in [true, false] {
        let mut nodes = nodes(true);
        let long = if since { 18 } else { 60 };
        nodes.here.do_write(nodes.ino, 0, &vec![7; long]).unwrap();
        if !since {
            punch(&nodes);
        }
        let closed = nodes.close(true, |_| {}, |_, _, _| ClientReply::InDoubt);
        assert_eq!(closed, Err(Code::Io));
        if since {
            nodes.here.do_write(nodes.ino, 20, &[7; 40]).unwrap();
            punch(&nodes);
        }
        nodes.here.truncate(nodes.ino, 20).unwrap();
        // (Into both chunks that were punched, or below the cut.)
        let (at, there) = if since {
            (22, &NEWER[..18])
        } else {
            (17, &NEWER[..1])
        };
        nodes.write_there(at, there);
        assert_eq!(nodes.close_until_known(), Ok(()));
        let own = with(vec![7; 16], 16, &[0; 4]);
        assert_eq!(nodes.file(), with(own, at, there), "since: {since}");
    }
}

/// Seals those of `chunks` that the session has staged and that are full.
fn seal(fs: &View, ino: Ino, chunks: std::ops::Range<u64>) {
    let manifest = fs.load_manifest(ino).unwrap();
    let base = ImageBase {
        chunks: &fs.chunk_list(&manifest).unwrap(),
        file_len: manifest.file_len,
    };
    let mut shard = fs.writes.lock(ino);
    let ws = shard.get_mut(&ino).unwrap();
    let full = chunks.start..chunks.end.min(ws.file_len / 16);
    fs.seal_chunks(ino, ws, full, &base).unwrap();
}

/// Chunks punched here, or written full of zeros and sealed, and then cut off
/// or cut in two: what the other node writes there afterwards stays.
#[test]
fn a_cut_forgets_the_zeros_it_removes() {
    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    type Zero = fn(&View, Ino, FallocateMode);
    let ways: [(&str, Zero); 4] = [
        ("punched", |fs, ino, punch| {
            fs.do_fallocate(ino, 16, 32, punch).unwrap()
        }),
        ("written", |fs, ino, _| {
            fs.do_write(ino, 16, &[0; 32]).unwrap();
            seal(fs, ino, 1..3);
            let shard = fs.writes.lock(ino);
            assert!(shard[&ino].discarded(1), "setup: not a chunk of zeros");
        }),
        ("punched, written into", |fs, ino, punch| {
            fs.do_fallocate(ino, 16, 32, punch).unwrap();
            fs.do_write(ino, 18, &[0; 1]).unwrap();
            fs.do_write(ino, 30, &[7; 4]).unwrap();
        }),
        ("punched, written into, sealed", |fs, ino, punch| {
            fs.do_fallocate(ino, 16, 32, punch).unwrap();
            fs.do_write(ino, 30, &[7; 20]).unwrap();
            seal(fs, ino, 1..3);
            let shard = fs.writes.lock(ino);
            assert!(shard[&ino].sealed.contains_key(&1), "setup: not sealed");
        }),
    ];
    for (way, zero) in ways {
        for to in [16, 20, 32, 36] {
            let mut nodes = nodes(true);
            nodes.here.do_write(nodes.ino, 0, &[7; 60]).unwrap();
            zero(&nodes.here, nodes.ino, punch);
            nodes.here.truncate(nodes.ino, to as u64).unwrap();
            nodes.write_there(0, &NEWER);
            // (And a write here into what was cut.)
            nodes.here.do_write(nodes.ino, 44, &[8; 2]).unwrap();
            assert_eq!(nodes.close_until_known(), Ok(()));
            let mut own = with(vec![7; 16], 16, &[0; 32]);
            if way.contains("into") && to > 30 {
                own[30..32].fill(7);
                own[32..34].fill(7);
                if way.contains("sealed") {
                    own[32..48].fill(7);
                }
            }
            let expected = with(with(NEWER.to_vec(), 0, &own[..to]), 44, &[8; 2]);
            assert_eq!(nodes.file(), expected, "{way}, cut to {to}");
        }
    }
}

/// A write into a punched chunk fails part way (a full disk), and a truncate
/// cuts the chunk: what the write got to is not in the file.
#[test]
fn a_cut_does_not_bring_back_a_write_that_failed() {
    const BLOCK: usize = 4096;
    const CHUNK: usize = 3 * BLOCK;
    let s = shared();
    let fs = view(&s, "staging-here", CHUNK as u32, 1 << 30);
    let ino = s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    fs.do_write(ino, 0, &[7; 2 * CHUNK]).unwrap();
    fs.flush_inode(ino, false).unwrap();
    let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
    fs.do_fallocate(ino, CHUNK as u64, CHUNK as u64, punch)
        .unwrap();
    // (Staged from here on.)
    let last = CHUNK + 2 * BLOCK;
    fs.do_write(ino, last as u64, &[8; 5]).unwrap();
    crate::staging::CUT_WRITE.with(|c| c.set(Some(BLOCK)));
    fs.do_write(ino, CHUNK as u64, &[9; 2 * BLOCK]).unwrap_err();
    let cut = crate::staging::CUT_WRITE.with(|c| c.take());
    assert_eq!(cut, None, "setup: the write was not cut");

    fs.truncate(ino, last as u64 + 3).unwrap();
    let expected = with(vec![7; CHUNK], last, &[8; 3]);
    assert!(read_all(&fs, ino) == expected, "read before the flush");
    fs.flush_inode(ino, false).unwrap();
    let there = view(&s, "staging-there", CHUNK as u32, 1 << 30);
    assert!(read_all(&there, ino) == expected, "published");
}

/// The truncate was made on a longer file than the session was opened on: the
/// other node's part goes, and the file ends where the truncate says.
#[test]
fn a_cut_of_a_newer_content_gives_the_file_its_length() {
    let mut nodes = nodes(true);
    nodes.here.do_write(nodes.ino, 0, &[7; 60]).unwrap();
    nodes.write_there(0, &[9; 90]);
    nodes.here.truncate(nodes.ino, 30).unwrap();
    assert_eq!(nodes.close_until_known(), Ok(()));
    assert_eq!(nodes.file(), [7; 30]);
}

/// The other node has cut the file shorter than the truncate here, before it:
/// that one counts.
#[test]
fn a_cut_past_an_earlier_one_gives_the_file_its_length() {
    let mut nodes = nodes(false);
    nodes.here.do_write(nodes.ino, 0, b"own").unwrap();
    nodes.there.truncate(nodes.ino, 40).unwrap();
    nodes.there.flush_inode(nodes.ino, false).unwrap();
    nodes.here.truncate(nodes.ino, 50).unwrap();
    assert_eq!(nodes.close_until_known(), Ok(()));
    let mut expected = with(old()[..40].to_vec(), 0, b"own");
    expected.resize(50, 0);
    assert_eq!(nodes.file(), expected);
}

/// What a node does to the file.
#[derive(Clone, Debug)]
enum Change {
    Write(usize, Vec<u8>),
    Truncate(usize),
    Punch(usize, usize),
}

impl Change {
    fn random(rng: &mut Rng) -> Self {
        let at = rng.below(80);
        match rng.below(6) {
            0 | 1 => Change::Truncate(at),
            2 => Change::Punch(at, 1 + rng.below(40)),
            _ => {
                // (Few values, so that the same bytes come again.)
                let byte = rng.below(4) as u8;
                Change::Write(at, vec![byte; 1 + rng.below(40)])
            }
        }
    }

    fn make(&self, fs: &View, ino: Ino) {
        match self {
            Change::Write(at, data) => {
                fs.do_write(ino, *at as u64, data).unwrap();
            }
            Change::Truncate(to) => fs.truncate(ino, *to as u64).unwrap(),
            Change::Punch(at, len) => {
                let punch = FallocateMode::PUNCH_HOLE | FallocateMode::KEEP_SIZE;
                fs.do_fallocate(ino, *at as u64, *len as u64, punch)
                    .unwrap();
            }
        }
    }

    /// The bytes it gives a file of `len` bytes, and where.
    fn bytes(&self, len: usize) -> Vec<(usize, u8)> {
        match self {
            Change::Write(at, data) => (*at..).zip(data.iter().copied()).collect(),
            Change::Truncate(_) => Vec::new(),
            Change::Punch(at, n) => (*at..(at + n).min(len)).map(|at| (at, 0)).collect(),
        }
    }

    /// `file` once it is made, by nobody but this node.
    fn on(&self, file: &mut Vec<u8>) {
        for (at, byte) in self.bytes(file.len()) {
            file.resize(file.len().max(at + 1), 0);
            file[at] = byte;
        }
        if let Change::Truncate(to) = self {
            file.resize(*to, 0);
        }
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        // splitmix64
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % n as u64) as usize
    }
}

/// A session of one node by the rule, byte by byte.
struct Model {
    /// The file when the session was opened.
    opened: Vec<u8>,
    /// The file as the session's node sees it, if nobody else changes it.
    seen: Vec<u8>,
    /// The bytes the session gave the file and has not cut off.
    own: BTreeMap<usize, u8>,
    own_end: usize,
    /// The lowest truncate, and the file it was made on.
    cut: Option<(usize, Vec<u8>)>,
    /// What the other node has written since the session's last truncate that
    /// could have removed it, and not cut off itself.
    newer: BTreeMap<usize, u8>,
}

impl Model {
    fn new(file: &[u8]) -> Self {
        Self {
            opened: file.to_vec(),
            seen: file.to_vec(),
            own: BTreeMap::new(),
            own_end: 0,
            cut: None,
            newer: BTreeMap::new(),
        }
    }

    /// `change` is made in the session; the file is `file` for everybody else.
    fn here(&mut self, change: &Change, file: &[u8]) {
        let bytes = change.bytes(self.seen.len());
        if let (Change::Write(..), Some((last, _))) = (change, bytes.last()) {
            self.own_end = self.own_end.max(last + 1);
        }
        self.own.extend(bytes);
        if let Change::Truncate(to) = *change {
            if to < self.seen.len() {
                self.own.split_off(&to);
                self.newer.split_off(&to);
                if self.cut.as_ref().is_none_or(|(lowest, _)| to <= *lowest) {
                    self.cut = Some((to, file.to_vec()));
                }
            }
            self.own_end = if to > self.seen.len() {
                to
            } else {
                self.own_end.min(to)
            };
        }
        change.on(&mut self.seen);
    }

    /// The other node has published `change` of `file`.
    fn there(&mut self, change: &Change, file: &[u8]) {
        self.newer.extend(change.bytes(file.len()));
        if let Change::Truncate(to) = *change {
            self.newer.split_off(&to);
        }
    }

    /// `file` after the session is published over it; `None`: it is not, and
    /// the close fails.
    fn close(&self, file: &[u8]) -> Option<Vec<u8>> {
        if *file == *self.opened || *file == *self.seen {
            return Some(self.seen.clone());
        }
        let (mut left, len) = match &self.cut {
            Some((to, of)) if *to < of.len() => {
                let past = |file: &[u8]| file.get(*to..).unwrap_or_default().to_vec();
                if file.len() > of.len() || !past(of).starts_with(&past(file)) {
                    return None;
                }
                (file[..file.len().min(*to)].to_vec(), self.seen.len())
            }
            Some(_) => (file.to_vec(), self.seen.len().max(file.len())),
            None if file.len() < self.opened.len() => (file.to_vec(), self.own_end.max(file.len())),
            None => (file.to_vec(), self.seen.len().max(file.len())),
        };
        left.resize(len, 0);
        for (at, byte) in &self.own {
            // (Zeros of a punch do not make the file longer.)
            if let Some(there) = left.get_mut(*at) {
                *there = *byte;
            }
        }
        Some(left)
    }

    /// What the other node has done past the cut of a session that is refused.
    fn why_refused(&self, file: &[u8]) -> &'static str {
        let (to, of) = self.cut.as_ref().expect("a cut");
        let (before, now) = (&of[*to..], file.get(*to..).unwrap_or_default());
        if before.iter().zip(now).all(|(before, now)| before != now) {
            "each byte is another one"
        } else if now.starts_with(before) {
            "the same bytes, and more behind them"
        } else {
            "some bytes are the same"
        }
    }

    /// Whether `left`, published with success over `file`, has all that is newer
    /// than the session's truncates. (But for the same bytes written once more:
    /// those nobody can tell from the ones that were cut.)
    fn kept_in(&self, left: &[u8], file: &[u8]) -> bool {
        *file == *self.opened
            || self.newer.iter().all(|(at, byte)| {
                let before = self.cut.as_ref().and_then(|(_, of)| of.get(*at));
                self.own.contains_key(at) || left.get(*at) == Some(byte) || before == Some(byte)
            })
    }
}

/// Short sessions of one node, of writes, truncates and punches, with changes
/// of another node's in between, against [`Model`].
#[test]
fn sessions_with_changes_of_another_node_follow_the_rule() {
    let mut nodes = Nodes::new();
    nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    // (Some 25 ms each in a debug build, so all of them only in release: a
    // gate has to run both.)
    let sessions = if cfg!(debug_assertions) {
        2_000
    } else {
        10_000
    };
    let mut merged = 0;
    let mut refused = BTreeMap::new();
    let mut wrong = Vec::new();
    for seed in 0..sessions {
        let mut rng = Rng(seed);
        nodes.ino = nodes.s.meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
        let (here, there, ino) = (&nodes.here, &nodes.there, nodes.ino);
        let mut file = Vec::new();
        let mut steps = Vec::new();
        let publish = |change: Change, file: &mut Vec<u8>, steps: &mut Vec<String>| {
            change.make(there, ino);
            there.flush_inode(ino, false).unwrap();
            change.on(file);
            steps.push(format!("there {change:?}"));
        };
        if rng.below(3) > 0 {
            let first = Change::Write(0, (1..=1 + rng.below(80) as u8).collect());
            publish(first, &mut file, &mut steps);
        }
        let mut model = Model::new(&file);
        for step in 0..2 + rng.below(6) {
            let change = Change::random(&mut rng);
            if step == 0 || rng.below(5) < 3 {
                change.make(here, ino);
                model.here(&change, &file);
                steps.push(format!("here {change:?}"));
                // (What a session does by itself, as it grows.)
                if rng.below(3) == 0 {
                    let first = rng.below(4) as u64;
                    seal(here, ino, first..first + 2);
                    steps.push(format!("sealed from chunk {first}"));
                }
            } else {
                model.there(&change, &file);
                publish(change, &mut file, &mut steps);
            }
        }
        let expected = model.close(&file);
        let closed = nodes.close_until_known();
        let left = nodes.file();
        let right = match &expected {
            Some(expected) => closed == Ok(()) && left == *expected && model.kept_in(&left, &file),
            // What the program wrote is beside the file.
            None => {
                let beside = nodes.here.meta.pending_replays().unwrap();
                let copy = (beside.len() == 1).then(|| conflict_copy(&nodes.here));
                beside
                    .iter()
                    .for_each(|copy| nodes.here.meta.forget_replay(copy.queue_seq).unwrap());
                closed == Err(Code::Io) && left == file && copy.as_ref() == Some(&model.seen)
            }
        };
        let queued = nodes.here.meta.pending_replays().unwrap();
        assert!(queued.is_empty(), "seed {seed}: {queued:?}");
        assert!(!nodes.here.writes.has_session(ino), "seed {seed}");
        if !right {
            wrong.push(format!(
                "seed {seed}: {steps:#?}\n{closed:?}\nleft     {left:?}\nexpected {expected:?}"
            ));
        }
        match expected {
            Some(_) if file != model.opened => merged += 1,
            None => *refused.entry(model.why_refused(&file)).or_insert(0) += 1,
            Some(_) => {}
        }
        nodes.s.meta.unlink(ROOT_INO, "f").unwrap();
    }
    println!("{merged} laid over a change, refused: {refused:?}");
    let shortest = wrong.iter().min_by_key(|w| w.len());
    assert!(
        shortest.is_none(),
        "{} wrong, {}",
        wrong.len(),
        shortest.map_or("", |w| w)
    );
    assert!(
        merged > sessions / 5 && refused.len() == 3,
        "{merged}, {refused:?}"
    );
}
