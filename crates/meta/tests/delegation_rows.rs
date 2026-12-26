//! A delegation's end ships after the rows of its stream (ADR-109). Whatever is held back for a chunk, the
//! log's table is one that the root had, and a rollback gives the log's back.

use constellation_fs_core::types::ROOT_INO;
use constellation_fs_core::{ChunkInfo, Ino, Manifest};
use constellation_meta::delegation::Ownership;
use constellation_meta::session::Position;
use constellation_meta::store::ship_gate::TestGate;
use constellation_meta::{
    InboxAck, LogRecord, Meta, MetaStore, MutateOp, PublishBasis, Rid, SubtreeKind, TouchSet,
    WaitingEnd, LOCAL_REPLAY_FLAG,
};
use constellation_mtree::keys;
use replicix_chunkfmt::{ChunkHash, ChunkLayout};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> Option<T> {
        (!from.is_empty()).then(|| from[self.below(from.len())])
    }
}

/// The namespace without the root inode (its times differ between replicas).
fn rows_of(meta: &Meta) -> Rows {
    let mut rows: Rows = meta.ns_dump().unwrap().into_iter().collect();
    rows.remove(&keys::inode(ROOT_INO));
    rows
}

/// What the publisher would write of `meta`.
fn published(meta: &Meta) -> Rows {
    let basis = meta
        .read_consistent(|snap| meta.publish_basis_at(snap))
        .unwrap();
    let mut rows = rows_of(meta);
    match basis {
        PublishBasis::Substituted(view) => {
            for (key, value) in view.iter() {
                match value {
                    Some(value) => rows.insert(key.to_vec(), value.to_vec()),
                    None => rows.remove(key),
                };
            }
        }
        PublishBasis::AsIs => {}
        PublishBasis::Defer => panic!("the publisher cannot place a row"),
    }
    rows.remove(&keys::inode(ROOT_INO));
    rows
}

fn written(ino: Ino, hash: ChunkHash) -> LogRecord {
    let manifest = Manifest {
        layout: ChunkLayout::new(4096),
        file_len: 7,
        chunks: ChunkInfo::Inline(BTreeMap::from([(0u64, hash)])),
    };
    LogRecord::WriteManifest {
        ino,
        base_manifest: None,
        manifest: manifest.encode(),
        size: 7,
        time_ns: 5,
        mtime_ns: 5,
    }
}

struct Root {
    meta: Meta,
    /// Each top directory with one below it; a file in every one.
    trees: Vec<[Ino; 2]>,
    /// Where every directory is, except those that streams make.
    dirs: BTreeMap<Ino, (Ino, String)>,
    files: BTreeMap<Ino, Ino>,
    /// The last index of each live stream.
    streams: BTreeMap<u64, u64>,
    /// The rows of all streams that have not shipped.
    unshipped: BTreeSet<(u64, u64)>,
    grants: u64,
    names: u64,
    pending: Vec<(ChunkHash, Ino)>,
    /// What unshipped rows name and S3 has, and what it has lost of it.
    uploaded: Vec<(ChunkHash, Ino)>,
    gone: Arc<Mutex<HashSet<ChunkHash>>>,
    /// Where it did something that may not have shipped, with the journal seq.
    touched: BTreeSet<(u64, Ino)>,
    /// Directories that a stream has given back since the last ship.
    given_back: Vec<Ino>,
    /// A replica of the log.
    replica: Meta,
}

impl Root {
    fn new() -> Self {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        let gone: Arc<Mutex<HashSet<ChunkHash>>> = Arc::default();
        let lost = gone.clone();
        meta.set_ship_gate(Arc::new(TestGate(move |hash: &ChunkHash| {
            !lost.lock().unwrap().contains(hash)
        })));
        let mut files = BTreeMap::new();
        let mut dirs = BTreeMap::new();
        let mut dir_with_file = |parent, name: &str| {
            let dir = meta.mkdir(parent, name, 0o755, 0, 0).unwrap().ino;
            dirs.insert(dir, (parent, name.to_string()));
            files.insert(dir, meta.create(dir, "file", 0o644, 0, 0).unwrap().ino);
            dir
        };
        let trees = (0..4)
            .map(|n| {
                let top = dir_with_file(ROOT_INO, &format!("top{n}"));
                [top, dir_with_file(top, "below")]
            })
            .collect();
        let mut root = Root {
            meta,
            trees,
            dirs,
            files,
            streams: BTreeMap::new(),
            unshipped: BTreeSet::new(),
            grants: 0,
            names: 0,
            pending: Vec::new(),
            uploaded: Vec::new(),
            gone,
            touched: BTreeSet::new(),
            given_back: Vec::new(),
            replica: Meta::open_in_memory().unwrap(),
        };
        root.ship();
        root
    }

    fn node_of(&self, gen: u64) -> u64 {
        self.meta.delegation_table().node_of_gen(gen).unwrap()
    }

    fn journal(&self, rec: LogRecord) {
        self.meta.apply_records_journaled(&[rec]).unwrap();
    }

    /// A row that no op gave a rid: the delegate completed one of its own.
    fn append(&mut self, gen: u64, rec: LogRecord) {
        let node = self.node_of(gen);
        let idx = self.streams.get_mut(&gen).unwrap();
        *idx += 1;
        self.unshipped.insert((gen, *idx));
        let rid = Rid {
            node,
            incarnation: LOCAL_REPLAY_FLAG | 1,
            seq: (gen << 32) | *idx,
        };
        let row = [rec, LogRecord::Completed { rid }];
        assert!(self
            .meta
            .apply_delegate_tx(&row, None, gen, *idx, Position::ZERO)
            .unwrap());
    }

    /// The root's own work, in directories that nobody holds: it makes one, moves
    /// one, removes one, moves one over another, or exchanges two. Not the ones with a live stream
    /// below them.
    fn root_op(&mut self, rng: &mut Rng) {
        let table = self.meta.delegation_table();
        let free = |dir: &Ino| {
            let keys = TouchSet {
                shared: BTreeSet::from([*dir]),
                ..TouchSet::default()
            };
            self.meta.resolve_ownership(&keys) == Ownership::Root
        };
        let within = |dir: &Ino| table.iter().any(|held| self.meta.is_under(held.dir, *dir));
        let to: Vec<Ino> = self.dirs.keys().copied().filter(free).collect();
        let to = rng.pick(&to).unwrap_or(ROOT_INO);
        let movable = self.dirs.iter().filter(|(dir, (parent, _))| {
            free(dir) && (*parent == ROOT_INO || free(parent)) && !within(dir)
        });
        let movable: Vec<Ino> = movable.map(|(dir, _)| *dir).collect();
        self.names += 1;
        let name = format!("n{}", self.names);
        let (Some(mut dir), Some(other)) = (rng.pick(&movable), rng.pick(&movable)) else {
            return;
        };
        if let Some(given) = rng.pick(&self.given_back) {
            if rng.below(2) == 0 && movable.contains(&given) {
                dir = given;
            }
        }
        let seq = self.meta.journal_next_seq().unwrap();
        let (parent, old) = self.dirs[&dir].clone();
        let mut worked = vec![to, parent];
        match rng.below(6) {
            0 | 1 => {
                let made = self.meta.mkdir(to, &name, 0o755, 0, 0).unwrap().ino;
                self.dirs.insert(made, (to, name));
            }
            2 if !self.meta.is_under(to, dir) => {
                self.meta.rename(parent, &old, to, &name).unwrap();
                self.dirs.insert(dir, (to, name));
            }
            // (Refused if there is something in it.)
            3 if self.meta.rmdir(parent, &old).is_ok() => {
                self.dirs.remove(&dir);
            }
            4 if dir != other => {
                let (over, replaced) = self.dirs[&other].clone();
                if self.meta.rename(parent, &old, over, &replaced).is_ok() {
                    self.dirs.remove(&other);
                    self.dirs.insert(dir, (over, replaced));
                    worked.push(over);
                }
            }
            5 if !self.meta.is_under(dir, other) && !self.meta.is_under(other, dir) => {
                let (there, name) = self.dirs[&other].clone();
                self.meta.exchange(parent, &old, there, &name).unwrap();
                self.dirs.insert(other, (parent, old));
                self.dirs.insert(dir, (there, name));
                worked.push(there);
            }
            _ => return,
        }
        self.touched
            .extend(worked.into_iter().map(|dir| (seq, dir)));
    }

    /// As the root's core does.
    fn grant(&mut self, rng: &mut Rng) {
        let dirs: Vec<Ino> = self.dirs.keys().copied().collect();
        let Some(mut dir) = rng.pick(&dirs) else {
            return;
        };
        // (Often where the root has just worked, or above that.)
        let touched: Vec<Ino> = self.touched.iter().map(|(_, dir)| *dir).collect();
        if let Some(worked) = rng.pick(&touched).filter(|_| rng.below(2) == 0) {
            let above = self.meta.parent_of(worked).unwrap();
            let above = above.filter(|_| rng.below(2) == 0).unwrap_or(worked);
            if self.dirs.contains_key(&above) {
                dir = above;
            }
        }
        let node = 2 + rng.below(3) as u64;
        let table = self.meta.delegation_table();
        let near = |other: Ino| self.meta.is_under(other, dir) || self.meta.is_under(dir, other);
        if table.iter().any(|held| near(held.dir)) {
            return;
        }
        // (Only a row that the plan keeps back now counts.)
        let held = self.meta.journal_held_back().unwrap();
        let touched =
            (self.touched.iter()).any(|(seq, t)| held.contains(seq) && self.meta.is_under(*t, dir));
        if touched || self.meta.delegation_end_held_back().unwrap() {
            return;
        }
        let live = table.streams().find(|s| s.node == node).map(|s| s.gen);
        let gen = live.unwrap_or_else(|| {
            self.grants += 1;
            (1 << 32) | self.grants
        });
        self.streams.entry(gen).or_insert(0);
        self.journal(LogRecord::delegate_one(node, gen, dir, SubtreeKind::Placed));
    }

    /// A write to the file in `dir`, whose chunk is not in S3: the root knows, or
    /// only finds out when the row is to ship.
    fn write(&mut self, gen: u64, dir: Ino, known: bool) {
        let Some(&ino) = self.files.get(&dir) else {
            return;
        };
        self.names += 1;
        let hash = ChunkHash::of(&self.names.to_le_bytes());
        if known {
            self.meta.add_pending_upload(&hash, ino).unwrap();
        } else {
            self.gone.lock().unwrap().insert(hash);
        }
        self.pending.push((hash, ino));
        self.append(gen, written(ino, hash));
    }

    fn step(&mut self, rng: &mut Rng) {
        let gens: Vec<u64> = self.streams.keys().copied().collect();
        let held: Vec<(u64, Ino)> = self
            .meta
            .delegation_table()
            .iter()
            .map(|d| (d.gen, d.dir))
            .collect();
        match rng.below(16) {
            0..=2 => self.grant(rng),
            3 | 4 => {
                let Some((gen, dir)) = rng.pick(&held) else {
                    return;
                };
                self.write(gen, dir, rng.below(2) == 0);
            }
            5 | 6 => {
                let Some((gen, parent)) = rng.pick(&held) else {
                    return;
                };
                self.names += 1;
                let mkdir = LogRecord::Mkdir {
                    parent,
                    name: format!("n{}", self.names),
                    ino: (9 << 40) | self.names,
                    mode: 0o755,
                    uid: 0,
                    gid: 0,
                    time_ns: 5,
                };
                self.append(gen, mkdir);
            }
            7 => {
                let Some((gen, dir)) = rng.pick(&held) else {
                    return;
                };
                let (node, through) = (self.node_of(gen), self.streams[&gen]);
                let rec = match rng.below(3) {
                    0 => LogRecord::ReleaseCut {
                        node,
                        gen,
                        dirs: vec![dir],
                        at: through,
                    },
                    1 => LogRecord::SubtreeReleased {
                        node,
                        gen,
                        dir,
                        at: through,
                    },
                    _ => LogRecord::StreamReleased { node, gen, through },
                };
                self.append(gen, rec);
            }
            8 => {
                let Some(gen) = rng.pick(&gens) else { return };
                let theirs = held.iter().filter(|(of, _)| *of == gen);
                let theirs: Vec<Ino> = theirs.map(|(_, dir)| *dir).collect();
                if let Some(dir) = rng.pick(&theirs).filter(|_| rng.below(2) == 0) {
                    self.write(gen, dir, false);
                }
                self.given_back.extend(theirs);
                let (node, through) = (self.node_of(gen), self.streams[&gen]);
                self.streams.remove(&gen);
                self.journal(LogRecord::DelegateNodeEnded { node, gen, through });
                // The root goes on there before anything ships.
                for _ in 0..rng.below(4) {
                    self.root_op(rng);
                    self.grant(rng);
                }
            }
            9 => {
                if !self.pending.is_empty() {
                    let (hash, ino) = self.pending.swap_remove(rng.below(self.pending.len()));
                    self.meta.ack_upload(&hash, ino).unwrap();
                    self.gone.lock().unwrap().remove(&hash);
                    self.uploaded.push((hash, ino));
                }
            }
            // S3 loses a chunk, and only the next ship finds out.
            10 => {
                if !self.uploaded.is_empty() {
                    let chunk = self.uploaded.swap_remove(rng.below(self.uploaded.len()));
                    self.gone.lock().unwrap().insert(chunk.0);
                    self.pending.push(chunk);
                }
            }
            11..=13 => self.root_op(rng),
            _ => self.ship(),
        }
        check(&self.meta);
    }

    fn ship(&mut self) {
        let (seqs, records): (Vec<u64>, Vec<LogRecord>) = self
            .meta
            .take_journal_grouped(usize::MAX)
            .unwrap()
            .into_iter()
            .flat_map(|(_, rows)| rows)
            .unzip();
        for (seq, rec) in seqs.iter().zip(&records) {
            for row in self.meta.journal_origins(&[*seq]).unwrap() {
                let granted = self.replica.delegation_table().has_gen(row.0);
                assert!(row.0 == 0 || granted, "{row:?} ships ahead of its grant");
                // (A holder of a live stream may go on with it.)
                let records = vec![rec.clone()];
                let keys = TouchSet::from_op_in(&MutateOp::Records { records }, &|dir, name| {
                    self.replica.child_ino(dir, name).unwrap()
                });
                let owner = self.replica.resolve_ownership(&keys);
                assert!(
                    row.0 != 0 || owner == Ownership::Root,
                    "{rec:?} of the root ships ahead of the end of {owner:?}"
                );
                self.unshipped.remove(&row);
            }
            if let LogRecord::DelegateNodeEnded { gen, .. } = rec {
                let mut left = self.unshipped.range((*gen, 0)..=(*gen, u64::MAX));
                assert_eq!(left.next(), None, "the end ships ahead of its rows");
            }
            self.replica
                .apply_records(std::slice::from_ref(rec))
                .unwrap();
            if rec.delegation_stream().is_some() {
                check(&self.replica);
            }
        }
        self.meta.ack_journal_rows_at(&seqs, 1).unwrap();
        self.given_back.clear();
        let held = self.meta.journal_held_back().unwrap();
        self.touched.retain(|(seq, _)| held.contains(seq));
        assert_eq!(published(&self.meta), rows_of(&self.replica));
    }
}

/// No two live streams overlap, and a node has one.
fn check(meta: &Meta) {
    let table = meta.delegation_table_folded();
    let mut dirs = BTreeSet::new();
    let mut nodes = BTreeSet::new();
    for stream in table.streams() {
        assert!(nodes.insert(stream.node), "two streams: {table:?}");
        for (dir, _) in stream.subtrees {
            assert!(dirs.insert(dir), "held twice: {table:?}");
        }
    }
    for dir in &dirs {
        let other = dirs.iter().find(|d| *d != dir && meta.is_under(*dir, **d));
        assert_eq!(other, None, "{dir} is inside another: {table:?}");
    }
}

#[test]
fn the_log_and_a_rollback_never_split_a_delegation() {
    let (mut held, mut waiting) = (0, 0);
    for seed in 1..=150u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut root = Root::new();
        for _ in 0..60 {
            root.step(&mut rng);
            held += usize::from(root.meta.delegation_end_held_back().unwrap());
            waiting += usize::from(root.meta.held_summary().deferred > 0);
        }
        root.meta.strand_deposed(2).unwrap();
        check(&root.meta);
        assert_eq!(rows_of(&root.meta), rows_of(&root.replica), "seed {seed}");
    }
    // The interesting cases came up.
    assert!(held > 100 && waiting > 1000, "{held} {waiting}");
}

/// A root with node 2's stream of `top/below`: a file written there, whose
/// chunk only the ship finds missing in S3 (`lost`: the upload pass has found it
/// nowhere), and the stream's end. The directory has `sub/deep` in it. Node 3's
/// next stream, of `top3/below`, lives.
fn ended(lost: bool) -> (Root, u64, Ino, Ino) {
    let mut root = Root::new();
    let [top, dir] = root.trees[0];
    let sub = root.meta.mkdir(dir, "sub", 0o755, 0, 0).unwrap().ino;
    root.meta.mkdir(sub, "deep", 0o755, 0, 0).unwrap();
    let gen = (1 << 32) | 1;
    root.streams.insert(gen, 0);
    root.journal(LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed));
    let (beside, other) = (gen + 1, root.trees[3][1]);
    root.streams.insert(beside, 0);
    root.journal(LogRecord::delegate_one(
        3,
        beside,
        other,
        SubtreeKind::Placed,
    ));
    root.ship();
    let (hash, ino) = (ChunkHash::of(b"x"), root.files[&dir]);
    root.append(gen, written(ino, hash));
    root.gone.lock().unwrap().insert(hash);
    root.pending.push((hash, ino));
    if lost {
        root.meta.add_pending_upload(&hash, ino).unwrap();
        root.meta
            .note_unrecoverable_chunks(&[(hash, ino)], true)
            .unwrap();
    }
    root.streams.remove(&gen);
    root.journal(LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 1,
    });
    (root, gen, top, dir)
}

/// The end of a stream waits, and the root has made a name below its directory.
/// If the root loses its lease now, the next one may let the holder go on, whose
/// next row makes the same name: only one of the two may be in the log.
#[test]
fn what_the_root_does_in_an_ended_directory_waits_for_the_end() {
    for moved in [false, true] {
        let (mut root, gen, top, dir) = ended(false);
        let mut parent = dir;
        if moved {
            // (To the holder of the stream it is below the directory still.)
            let sub = root.meta.child_ino(dir, "sub").unwrap().unwrap();
            parent = root.meta.child_ino(sub, "deep").unwrap().unwrap();
            root.meta
                .rename(dir, "sub", root.trees[1][0], "sub")
                .unwrap();
        }
        let ours = root.meta.mkdir(parent, "same", 0o755, 0, 0).unwrap().ino;
        let beside = root.meta.mkdir(top, "beside", 0o755, 0, 0).unwrap().ino;
        root.ship();
        let table = root.replica.delegation_table();
        assert!(table.has_gen(gen), "the end shipped without the row");
        assert!(root.replica.getattr(beside).unwrap().is_some());
        assert_eq!(root.replica.getattr(ours).unwrap(), None, "moved: {moved}");

        let (hash, ino) = root.pending.pop().unwrap();
        root.meta.ack_upload(&hash, ino).unwrap();
        root.gone.lock().unwrap().clear();
        root.ship();
        assert!(root.replica.getattr(ours).unwrap().is_some());
        assert!(!root.replica.delegation_table().has_gen(gen));
    }
}

/// The same through the failover. The holder had made the name too, in a row that
/// had not come yet, and goes on under the next root, for which the stream lives. Both
/// were confirmed: the root's by the log, the holder's by its group. If the log has
/// the root's directory, it must not be gone.
#[test]
fn a_failover_while_an_end_waits_loses_no_logged_change() {
    let (root, gen, _, dir) = ended(false);
    let ours = root.meta.mkdir(dir, "same", 0o755, 0, 0).unwrap().ino;
    // (Not by `ship`, which has a check of its own.)
    let rows = root.meta.take_journal_grouped(usize::MAX).unwrap();
    for (_, rec) in rows.into_iter().flat_map(|(_, rows)| rows) {
        root.replica.apply_records(&[rec]).unwrap();
    }
    let next = &root.replica;
    assert!(next.delegation_table().has_gen(gen), "premise");
    let logged = next.getattr(ours).unwrap().is_some();

    next.set_holder_epoch(2);
    let theirs = LogRecord::Mkdir {
        parent: dir,
        name: "same".into(),
        ino: (2 << 40) | 5,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 5,
    };
    let stream = [written(root.files[&dir], ChunkHash::of(b"x")), theirs];
    for (rec, idx) in stream.into_iter().zip(1..) {
        assert!(next
            .apply_delegate_tx(&[rec], None, gen, idx, Position::ZERO)
            .unwrap());
    }
    let named = next.child_ino(dir, "same").unwrap();
    assert!(
        !logged || named == Some(ours),
        "the root's logged directory {ours} is gone: the name is {named:?}"
    );
}

/// What the root's record does not name counts too: the directory that a `rmdir` or
/// a rename removes, and the file whose other name goes. The row that the end waits
/// for is in another directory of the stream.
#[test]
fn what_the_root_removes_from_an_ended_directory_waits_for_the_end() {
    type Op = fn(&Meta, Ino, Ino);
    let ops: [(&str, Op); 4] = [
        ("rmdir", |meta, top, _| meta.rmdir(top, "empty").unwrap()),
        ("rmdir of the parent too", |meta, top, _| {
            meta.rmdir(top, "empty").unwrap();
            meta.rmdir(ROOT_INO, "over").unwrap();
        }),
        ("rename over it", |meta, top, _| {
            meta.mkdir(ROOT_INO, "new", 0o755, 0, 0).unwrap();
            meta.rename(ROOT_INO, "new", top, "empty").unwrap();
        }),
        ("unlink of the other name", |meta, _, other| {
            meta.unlink(other, "linked").unwrap();
        }),
    ];
    let mut early = Vec::new();
    for (what, op) in ops {
        let mut root = Root::new();
        let dir = root.trees[0][1];
        let other = root.trees[1][0];
        let mkdir = |parent, name| root.meta.mkdir(parent, name, 0o755, 0, 0).unwrap().ino;
        let over = mkdir(ROOT_INO, "over");
        let empty = mkdir(over, "empty");
        let files = mkdir(ROOT_INO, "files");
        let file = root.meta.create(files, "first", 0o644, 0, 0).unwrap().ino;
        root.meta.link(file, other, "linked").unwrap();
        let gen = (1 << 32) | 1;
        root.streams.insert(gen, 0);
        for dir in [dir, empty, files] {
            root.journal(LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed));
        }
        root.ship();
        let (hash, written_file) = (ChunkHash::of(b"x"), root.files[&dir]);
        root.meta.add_pending_upload(&hash, written_file).unwrap();
        root.append(gen, written(written_file, hash));
        root.streams.remove(&gen);
        let (node, through) = (2, 1);
        root.journal(LogRecord::DelegateNodeEnded { node, gen, through });

        op(&root.meta, over, other);
        // (Not by `ship`, which has a check of its own.)
        let rows = root.meta.take_journal_grouped(usize::MAX).unwrap();
        let ships: Vec<LogRecord> = rows
            .into_iter()
            .flat_map(|(_, rows)| rows)
            .map(|(_, rec)| rec)
            .collect();
        let ended = |rec: &LogRecord| matches!(rec, LogRecord::DelegateNodeEnded { .. });
        assert!(!ships.iter().any(ended), "premise: the end waits");
        let removes = |rec: &LogRecord| {
            matches!(
                rec,
                LogRecord::Rmdir { .. } | LogRecord::Rename { .. } | LogRecord::Unlink { .. }
            )
        };
        if ships.iter().any(removes) {
            early.push(what);
            continue;
        }
        root.meta.ack_upload(&hash, written_file).unwrap();
        root.ship();
        assert!(!root.replica.delegation_table().has_gen(gen));
        assert_eq!(rows_of(&root.meta), rows_of(&root.replica), "{what}");
    }
    assert!(early.is_empty(), "in the log before the end: {early:?}");
}

/// The holder of the stream may have run an op that the root has no outcome of:
/// the root's refusal of it for good waits for the end as well. Elsewhere such a
/// refusal waits for nothing, also for no change of the file that it names.
#[test]
fn an_abandoned_op_in_an_ended_directory_is_refused_after_the_end() {
    for within in [true, false] {
        let (mut root, gen, top, dir) = ended(false);
        if !within {
            // Waits for the same chunk.
            let lost = root.pending[0].0;
            root.journal(written(root.files[&top], lost));
        }
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq: 9,
        };
        let op = MutateOp::SetManifest {
            ino: root.files[if within { &dir } else { &top }],
            base_manifest: None,
            manifest: Vec::new(),
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        };
        let code = constellation_meta::ABANDONED_CODE;
        root.meta.journal_refusal(rid, code, Some(&op)).unwrap();
        root.ship();
        assert!(root.replica.delegation_table().has_gen(gen));
        let refused = root.replica.refused_code(rid).unwrap();
        assert_eq!(refused, (!within).then_some(code));
    }
}

/// The same if the op does not decode, so that nobody can say which directory it was in.
#[test]
fn an_abandoned_op_that_does_not_decode_is_refused_after_the_end() {
    let (mut root, gen, ..) = ended(false);
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 9,
    };
    let code = constellation_meta::ABANDONED_CODE;
    root.meta.journal_refusal(rid, code, None).unwrap();
    root.ship();
    assert!(root.replica.delegation_table().has_gen(gen));
    assert_eq!(root.replica.refused_code(rid).unwrap(), None);

    root.gone.lock().unwrap().clear();
    let (hash, file) = root.pending.pop().unwrap();
    root.meta.ack_upload(&hash, file).unwrap();
    root.ship();
    assert!(!root.replica.delegation_table().has_gen(gen));
    assert_eq!(root.replica.refused_code(rid).unwrap(), Some(code));
}

/// The same for a file that the root does not have: its own unlink removed it, or
/// the holder made it in rows that never came here. Nothing says which directory
/// it was in.
#[test]
fn a_refusal_about_a_file_the_root_does_not_have_waits_for_the_end() {
    let abandoned = constellation_meta::ABANDONED_CODE;
    let refusals = [abandoned, constellation_types::Code::NotFound];
    for (removed, code) in [true, false].into_iter().zip(refusals) {
        let (mut root, gen, _, dir) = ended(false);
        let ino = if removed {
            root.meta.unlink(dir, "file").unwrap();
            root.files[&dir]
        } else {
            (2 << 40) | 77
        };
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq: 9,
        };
        let op = MutateOp::SetManifest {
            ino,
            base_manifest: None,
            manifest: Vec::new(),
            size: 0,
            mtime_ns: None,
            ctime_ns: None,
        };
        root.meta.journal_refusal(rid, code, Some(&op)).unwrap();
        root.ship();
        assert!(root.replica.delegation_table().has_gen(gen));
        let refused = root.replica.refused_code(rid).unwrap();
        assert_eq!(refused, None, "removed: {removed}");

        root.gone.lock().unwrap().clear();
        let (hash, file) = root.pending.pop().unwrap();
        root.meta.ack_upload(&hash, file).unwrap();
        root.ship();
        assert_eq!(root.replica.refused_code(rid).unwrap(), Some(code));
    }
}

/// A root refused an op in an ended directory for good and died, and the next one
/// ships what it finds of its tail. If that dies too, the log may not have the
/// refusal without the end: the holder may have run the op, and goes on.
#[test]
fn a_refusal_waits_for_the_end_after_a_takeover_too() {
    let (root, gen, _, dir) = ended(false);
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 9,
    };
    let op = MutateOp::SetManifest {
        ino: root.files[&dir],
        base_manifest: None,
        manifest: Vec::new(),
        size: 0,
        mtime_ns: None,
        ctime_ns: None,
    };
    let abandoned = constellation_meta::ABANDONED_CODE;
    root.meta
        .journal_refusal(rid, abandoned, Some(&op))
        .unwrap();
    let tail: Vec<_> = root.meta.journal_txs_from(1, usize::MAX).unwrap();

    let next = &root.replica;
    next.backup_append(1, &tail).unwrap();
    next.set_holder_epoch(2);
    let args = constellation_meta::TailArgs {
        epoch: 1,
        through: tail.last().unwrap().last,
        config_version: 1,
        class: None,
    };
    next.reship_at_takeover(None, Some(args)).unwrap();
    let gone = root.gone.clone();
    next.set_ship_gate(Arc::new(TestGate(move |hash: &ChunkHash| {
        !gone.lock().unwrap().contains(hash)
    })));
    let rows = next.take_journal_grouped(usize::MAX).unwrap();
    let ships: Vec<_> = rows.iter().flat_map(|(_, rows)| rows).collect();
    assert!(next.delegation_end_held_back().unwrap(), "premise: {gen}");
    let refusal = |rec: &LogRecord| matches!(rec, LogRecord::Refused { .. });
    assert!(!ships.iter().any(|(_, rec)| refusal(rec)), "{ships:?}");
}

/// The node with the missing chunk never comes back. The root goes on, in the
/// ended directory too, and what it holds back says for which file.
#[test]
fn work_goes_on_while_an_end_waits_for_a_node_that_is_gone() {
    let (mut root, gen, top, dir) = ended(true);
    let within = root.meta.mkdir(dir, "within", 0o755, 0, 0).unwrap().ino;
    let beside = root.meta.mkdir(top, "beside", 0o755, 0, 0).unwrap().ino;
    root.ship();
    assert!(root.meta.getattr(within).unwrap().is_some());
    assert!(root.replica.getattr(beside).unwrap().is_some());
    let waits = &root.meta.held_summary().ends[&gen];
    assert_eq!((waits.node, &waits.dirs), (2, &BTreeSet::from([dir])));
    assert_eq!(waits.files, BTreeSet::from([root.files[&dir]]));

    // The next root has nothing of this one's journal, and the row from the
    // stream's backups.
    let next = &root.replica;
    next.set_holder_epoch(2);
    let row = [written(root.files[&dir], ChunkHash::of(b"x"))];
    let end = LogRecord::DelegateNodeEnded {
        node: 2,
        gen,
        through: 1,
    };
    assert!(next
        .apply_delegate_tx(&row, None, gen, 1, Position::ZERO)
        .unwrap());
    next.apply_records_journaled(&[end]).unwrap();
    let journal = next.journal_txs_from(1, usize::MAX).unwrap();
    let origins: Vec<_> = journal.iter().map(|tx| tx.origin).collect();
    assert_eq!(origins, [(gen, 1), (0, 0)]);
}

/// While the end waits, the stream beside gives its directory back, and the root works
/// there: that waits too, as all ends write the one table. `status` names the end that
/// is the cause, with its node, and its file for both. If the root dies now, the log
/// has both streams as they were, for their holders to go on with. When the chunk
/// comes, or the operator drops the row, everything ships.
#[test]
fn a_release_elsewhere_waits_with_the_end() {
    for lost in [false, true] {
        release_elsewhere(lost);
    }
}

fn release_elsewhere(lost: bool) {
    let (mut root, gen, _, dir) = ended(lost);
    let (beside, other) = (gen + 1, root.trees[3][1]);
    let file = root.files[&other];
    root.append(beside, written(file, ChunkHash::of(b"in S3")));
    root.append(
        beside,
        LogRecord::StreamReleased {
            node: 3,
            gen: beside,
            through: 1,
        },
    );
    root.streams.remove(&beside);
    root.journal(LogRecord::DelegateNodeEnded {
        node: 3,
        gen: beside,
        through: 2,
    });
    let ours = root.meta.mkdir(other, "ours", 0o755, 0, 0).unwrap().ino;
    root.ship();
    let size = |meta: &Meta| meta.getattr(file).unwrap().unwrap().size;
    assert_eq!(size(&root.replica), 7, "a change before the release waits");
    let table = root.replica.delegation_table();
    assert!(table.has_gen(gen) && table.has_gen(beside));
    assert_eq!(root.replica.getattr(ours).unwrap(), None);
    let ends = root.meta.held_summary().ends;
    let of = |gen| (ends[&gen].node, &ends[&gen].dirs, &ends[&gen].files);
    let cause = BTreeSet::from([root.files[&dir]]);
    assert_eq!(of(gen), (2, &BTreeSet::from([dir]), &cause));
    assert_eq!(of(beside), (3, &BTreeSet::from([other]), &cause));

    let (hash, ino) = root.pending.pop().unwrap();
    if lost {
        root.meta.drop_held(ino, 0).unwrap();
        root.unshipped.clear();
    } else {
        root.meta.ack_upload(&hash, ino).unwrap();
    }
    root.gone.lock().unwrap().clear();
    root.ship();
    assert!(root.replica.getattr(ours).unwrap().is_some());
    assert!(root.replica.delegation_table().is_empty());
    assert!(root.meta.journal_held_back().unwrap().is_empty());
}

/// Of a stream's two directories, one is given back behind a row that waits. What the
/// root does there waits for it; the other one is still the stream's.
#[test]
fn only_the_released_directory_is_noted() {
    let mut root = Root::new();
    let [dir, kept] = [root.trees[0][1], root.trees[1][1]];
    let gen = (1 << 32) | 1;
    root.streams.insert(gen, 0);
    for dir in [dir, kept] {
        root.journal(LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed));
    }
    root.ship();
    let (hash, file) = (ChunkHash::of(b"x"), root.files[&dir]);
    root.append(gen, written(file, hash));
    root.meta.add_pending_upload(&hash, file).unwrap();
    let (node, at) = (2, 1);
    root.append(gen, LogRecord::SubtreeReleased { node, gen, dir, at });
    let waits = |dir| {
        let first = root.meta.journal_next_seq().unwrap();
        root.meta.mkdir(dir, "ours", 0o755, 0, 0).unwrap();
        root.meta.journal_held_back().unwrap().contains(&first)
    };
    assert!(waits(dir));
    assert!(!waits(kept) && !waits(root.trees[2][0]));
}

/// The stream lives on, but its cut, or its release of one directory, waits for a
/// chunk: a grant would wait too, so there is none, and `status` says why.
#[test]
fn a_cut_or_a_release_that_waits_stops_grants_and_is_named() {
    for cut in [true, false] {
        let mut root = Root::new();
        let [dir, kept] = [root.trees[0][1], root.trees[1][1]];
        let gen = (1 << 32) | 1;
        root.streams.insert(gen, 0);
        for dir in [dir, kept] {
            root.journal(LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed));
        }
        root.ship();
        let (hash, file) = (ChunkHash::of(b"x"), root.files[&dir]);
        root.append(gen, written(file, hash));
        root.meta.add_pending_upload(&hash, file).unwrap();
        assert!(!root.meta.delegation_end_held_back().unwrap());

        let (node, at) = (2, 1);
        let dirs = vec![dir];
        let row = if cut {
            LogRecord::ReleaseCut {
                node,
                gen,
                dirs,
                at,
            }
        } else {
            LogRecord::SubtreeReleased { node, gen, dir, at }
        };
        root.append(gen, row);
        assert!(root.meta.delegation_end_held_back().unwrap());
        root.ship();
        let ends = root.meta.held_summary().ends;
        let end = &ends[&gen];
        assert_eq!((ends.len(), end.node), (1, node));
        assert_eq!(end.dirs, BTreeSet::from([dir]));
        assert_eq!(end.files, BTreeSet::from([file]));

        root.meta.ack_upload(&hash, file).unwrap();
        assert!(!root.meta.delegation_end_held_back().unwrap());
        root.ship();
        assert!(root.meta.held_summary().ends.is_empty());
    }
}

/// Two ended directories wait for a chunk each, and one requester has an op refused
/// about a file of each, in one row of inbox positions. The second end comes after
/// the first refusal. Nothing waits in a circle: the second end waits for the first
/// too (both write the table), and with both chunks everything has shipped.
#[test]
fn two_ends_and_the_refusals_behind_them_do_not_wait_in_a_circle() {
    for first_chunk in [0, 1] {
        let (mut root, one, _, dir) = ended(false);
        let refuse = |root: &Root, ino, n: u64| {
            let (node, incarnation, seq) = (2, 1, n);
            let rid = Rid {
                node,
                incarnation,
                seq,
            };
            let ack = InboxAck {
                epoch: 1,
                node,
                n,
                i: 0,
            };
            let op = MutateOp::SetManifest {
                ino,
                base_manifest: None,
                manifest: Vec::new(),
                size: 0,
                mtime_ns: None,
                ctime_ns: None,
            };
            let code = constellation_meta::ABANDONED_CODE;
            root.meta
                .journal_inbox_refusal(rid, code, ack, Some(&op))
                .unwrap();
            rid
        };
        let (two, other) = (one + 1, root.trees[3][1]);
        root.meta.unlink(dir, "file").unwrap();
        let of_one = refuse(&root, root.files[&dir], 1);

        let (hash, file) = (ChunkHash::of(b"y"), root.files[&other]);
        root.append(two, written(file, hash));
        root.gone.lock().unwrap().insert(hash);
        root.pending.push((hash, file));
        root.streams.remove(&two);
        root.journal(LogRecord::DelegateNodeEnded {
            node: 3,
            gen: two,
            through: 1,
        });
        root.meta.unlink(other, "file").unwrap();
        let of_two = refuse(&root, file, 2);
        root.ship();
        let ends = root.meta.held_summary().ends;
        let of = |dirs: &[Ino]| dirs.iter().map(|dir| root.files[dir]).collect();
        for (gen, node, held, files) in [
            (one, 2, dir, of(&[dir])),
            (two, 3, other, of(&[dir, other])),
        ] {
            let end = WaitingEnd {
                node,
                dirs: BTreeSet::from([held]),
                files,
                since_ms: ends[&gen].since_ms,
            };
            assert_eq!(ends[&gen], end);
        }

        let uploaded = |root: &mut Root, n: usize| {
            let (hash, file) = root.pending.remove(n);
            root.gone.lock().unwrap().remove(&hash);
            root.meta.ack_upload(&hash, file).unwrap();
            root.ship();
        };
        let in_log = |root: &Root| {
            let ended = |gen| !root.replica.delegation_table().has_gen(gen);
            let refused = |rid| root.replica.refused_code(rid).unwrap().is_some();
            [ended(one), refused(of_one), ended(two), refused(of_two)]
        };
        assert_eq!(in_log(&root), [false; 4]);
        uploaded(&mut root, first_chunk);
        let first = first_chunk == 0;
        assert_eq!(in_log(&root), [first, first, false, false]);
        uploaded(&mut root, 0);
        assert_eq!(in_log(&root), [true; 4]);
        assert!(root.meta.journal_held_back().unwrap().is_empty());
    }
}

/// What was moved out before one end is not below the directory at the next: once
/// the first end is in the log, it waits for no later one.
#[test]
fn what_left_the_directory_before_its_last_stream_waits_for_nothing() {
    let (mut root, gen, _, dir) = ended(false);
    let sub = root.meta.child_ino(dir, "sub").unwrap().unwrap();
    let other = root.trees[1][0];
    root.meta.rename(dir, "sub", other, "sub").unwrap();
    let (hash, file) = root.pending.pop().unwrap();
    root.gone.lock().unwrap().clear();
    root.meta.ack_upload(&hash, file).unwrap();
    root.ship();

    let again = gen + 2;
    root.streams.insert(again, 0);
    root.journal(LogRecord::delegate_one(2, again, dir, SubtreeKind::Placed));
    root.ship();
    let hash = ChunkHash::of(b"y");
    root.append(again, written(file, hash));
    root.gone.lock().unwrap().insert(hash);
    root.streams.remove(&again);
    let (node, through) = (2, 1);
    root.journal(LogRecord::DelegateNodeEnded {
        node,
        gen: again,
        through,
    });
    let within = root.meta.mkdir(dir, "within", 0o755, 0, 0).unwrap().ino;
    let left = root.meta.mkdir(sub, "left", 0o755, 0, 0).unwrap().ino;
    root.ship();
    assert!(root.replica.delegation_table().has_gen(again));
    assert_eq!(root.replica.getattr(within).unwrap(), None);
    assert!(root.replica.getattr(left).unwrap().is_some());
}

/// A directory ends twice before anything has shipped (the root granted it to itself
/// in between), and something was moved out after each end. It waits for the second,
/// also once the first is in the log.
#[test]
fn what_was_moved_out_twice_waits_for_the_later_end() {
    let mut root = Root::new();
    let [_, dir] = root.trees[0];
    let other = root.trees[1][0];
    let sub = root.meta.mkdir(dir, "sub", 0o755, 0, 0).unwrap().ino;
    let deep = root.meta.mkdir(sub, "deep", 0o755, 0, 0).unwrap().ino;
    let (first, second) = ((1 << 32) | 1, (1 << 32) | 2);
    root.streams.insert(first, 0);
    root.journal(LogRecord::delegate_one(2, first, dir, SubtreeKind::Placed));
    root.ship();
    root.streams.clear();
    root.journal(LogRecord::DelegateNodeEnded {
        node: 2,
        gen: first,
        through: 0,
    });
    root.meta.rename(dir, "sub", other, "sub").unwrap();
    root.meta.rename(other, "sub", dir, "sub").unwrap();

    root.streams.insert(second, 0);
    root.journal(LogRecord::delegate_one(1, second, dir, SubtreeKind::Sticky));
    let (hash, file) = (ChunkHash::of(b"x"), root.files[&dir]);
    root.meta.add_pending_upload(&hash, file).unwrap();
    root.append(second, written(file, hash));
    root.streams.clear();
    root.journal(LogRecord::DelegateNodeEnded {
        node: 1,
        gen: second,
        through: 1,
    });
    root.meta.rename(dir, "sub", other, "sub").unwrap();
    root.ship();
    let table = root.replica.delegation_table();
    assert!(!table.has_gen(first) && table.has_gen(second), "premise");

    let made = root.meta.mkdir(deep, "made", 0o755, 0, 0).unwrap().ino;
    root.ship();
    assert_eq!(root.replica.getattr(made).unwrap(), None);
    root.meta.ack_upload(&hash, file).unwrap();
    root.ship();
    assert!(root.replica.getattr(made).unwrap().is_some());
}

/// A grant made before anything said that the end would wait: it waits too. The
/// root may have removed the ended directory since, or moved it away: in the log it is
/// where it was, with its stream.
#[test]
fn a_grant_above_where_an_ended_directory_was_waits_for_the_end() {
    type Op = fn(&Meta, Ino, Ino);
    let ops: [(&str, Op); 3] = [
        ("still there", |_, _, _| ()),
        ("removed", |meta, mid, _| meta.rmdir(mid, "empty").unwrap()),
        ("moved", |meta, mid, other| {
            meta.rename(mid, "empty", other, "empty").unwrap();
        }),
    ];
    let mut early = Vec::new();
    for (what, op) in ops {
        let mut root = Root::new();
        let (dir, other) = (root.trees[0][1], root.trees[1][0]);
        let mkdir = |parent, name| root.meta.mkdir(parent, name, 0o755, 0, 0).unwrap().ino;
        let top = mkdir(ROOT_INO, "top");
        let mid = mkdir(top, "mid");
        let empty = mkdir(mid, "empty");
        let gen = (1 << 32) | 1;
        root.streams.insert(gen, 0);
        for dir in [dir, empty] {
            root.journal(LogRecord::delegate_one(2, gen, dir, SubtreeKind::Placed));
        }
        root.ship();
        let (hash, file) = (ChunkHash::of(b"x"), root.files[&dir]);
        root.append(gen, written(file, hash));
        root.gone.lock().unwrap().insert(hash);
        root.streams.remove(&gen);
        let (node, through) = (2, 1);
        root.journal(LogRecord::DelegateNodeEnded { node, gen, through });
        op(&root.meta, mid, other);
        let new = gen + 1;
        root.streams.insert(new, 0);
        root.journal(LogRecord::delegate_one(3, new, top, SubtreeKind::Placed));

        let rows = root.meta.take_journal_grouped(usize::MAX).unwrap();
        let mut ships = rows.iter().flat_map(|(_, rows)| rows);
        if ships.any(|(_, rec)| matches!(rec, LogRecord::DelegateNode { .. })) {
            early.push(what);
            continue;
        }
        root.gone.lock().unwrap().clear();
        root.meta.ack_upload(&hash, file).unwrap();
        root.ship();
        assert!(root.replica.delegation_table().has_gen(new));
    }
    assert!(
        early.is_empty(),
        "granted in the log before the end: {early:?}"
    );
}

/// The chunk is nowhere: the operator's drop lets the end go, and what the root
/// did after it, a grant included.
#[test]
fn a_drop_of_the_row_lets_the_end_and_what_waits_for_it_go() {
    let (mut root, gen, _, dir) = ended(true);
    let ours = root.meta.mkdir(dir, "ours", 0o755, 0, 0).unwrap().ino;
    let (new, elsewhere) = (gen + 2, root.trees[1][0]);
    root.streams.insert(new, 0);
    root.journal(LogRecord::delegate_one(
        4,
        new,
        elsewhere,
        SubtreeKind::Sticky,
    ));
    root.ship();
    assert_eq!(root.replica.getattr(ours).unwrap(), None);
    assert!(!root.replica.delegation_table().has_gen(new));
    root.meta.drop_held(root.files[&dir], 0).unwrap();
    root.unshipped.clear();
    root.ship();
    let table = root.replica.delegation_table();
    assert!(!table.has_gen(gen) && table.has_gen(new));
    assert!(root.replica.getattr(ours).unwrap().is_some());
}

/// An op under a grant that waits is as much behind the missing chunk as one of the
/// stream that has ended: who asks for it hears so.
#[test]
fn an_op_under_a_grant_that_waits_is_behind_the_chunk() {
    let (mut root, gen, _, _) = ended(false);
    let (new, dir) = (gen + 2, root.trees[1][0]);
    root.journal(LogRecord::delegate_one(4, new, dir, SubtreeKind::Placed));
    let (node, incarnation, seq) = (4, 1, 1);
    let rid = Rid {
        node,
        incarnation,
        seq,
    };
    let op = [LogRecord::Completed { rid }];
    root.meta
        .apply_delegate_tx(&op, Some(rid), new, 1, Position::ZERO)
        .unwrap();
    let (hash, file) = root.pending.pop().unwrap();
    root.meta.enroll_remote_chunks(file, &[hash], 2).unwrap();
    root.ship();
    assert!(root.meta.held_summary().rids.contains(&rid));
}

/// The root loses its lease while a grant waits: neither the end nor the grant has
/// happened, as in the log.
#[test]
fn a_grant_that_waits_is_taken_back_with_the_lease() {
    let (mut root, gen, _, dir) = ended(false);
    let new = gen + 2;
    root.streams.insert(new, 0);
    root.journal(LogRecord::delegate_one(4, new, dir, SubtreeKind::Placed));
    root.ship();
    root.meta.strand_deposed(2).unwrap();
    for meta in [&root.meta, &root.replica] {
        let table = meta.delegation_table();
        assert!(table.has_gen(gen) && !table.has_gen(new));
        check(meta);
    }
}

/// After a restart too; and once the end has shipped, nothing waits for it.
#[test]
fn an_ended_directory_is_known_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let open = || {
        let meta = Meta::open(dir.path()).unwrap();
        meta.set_holder_epoch(1);
        meta
    };
    let meta = open();
    let held = meta.mkdir(ROOT_INO, "held", 0o755, 0, 0).unwrap().ino;
    let file = meta.create(held, "file", 0o644, 0, 0).unwrap().ino;
    let moved = meta.mkdir(held, "moved", 0o755, 0, 0).unwrap().ino;
    let (gen, hash) = ((1 << 32) | 1, ChunkHash::of(b"x"));
    let grant = LogRecord::delegate_one(2, gen, held, SubtreeKind::Placed);
    meta.apply_records_journaled(&[grant]).unwrap();
    meta.add_pending_upload(&hash, file).unwrap();
    let row = written(file, hash);
    assert!(meta
        .apply_delegate_tx(&[row], None, gen, 1, Position::ZERO)
        .unwrap());
    let (node, through) = (2, 1);
    let end = LogRecord::DelegateNodeEnded { node, gen, through };
    meta.apply_records_journaled(&[end]).unwrap();
    meta.rename(held, "moved", ROOT_INO, "moved").unwrap();
    drop(meta);

    let meta = open();
    let made = |meta: &Meta, dir, name: &str| {
        let first = meta.journal_next_seq().unwrap();
        meta.mkdir(dir, name, 0o755, 0, 0).unwrap();
        meta.journal_held_back().unwrap().contains(&first)
    };
    assert!(made(&meta, held, "waits"));
    assert!(made(&meta, moved, "waits too"));
    meta.ack_upload(&hash, file).unwrap();
    let rows = meta.take_journal_grouped(usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().flat_map(|(_, b)| b).map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, 1).unwrap();
    meta.add_pending_upload(&hash, file).unwrap();
    assert!(!made(&meta, held, "ships"));
    assert!(!made(&meta, moved, "ships too"));
}
