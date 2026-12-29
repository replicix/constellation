//! A claimant is in the same state as a node that applied its markers: a
//! generated comparison ([`Meta::apply_own_markers_tx`]).

use super::*;
use crate::delegation::GEN_EPOCH_SHIFT;
use crate::record::SubtreeKind;
use crate::store::journal::PendingClass;
use crate::store::local::RowCommit;
use crate::{execute_mutate, BackupTx, MemberTx, MetaStore};
use constellation_fs_core::types::ROOT_INO;
use constellation_types::clock::Now;

/// xorshift: a seed replays.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 16) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize]
    }
}

/// A segment of the log: its epoch, journal position, rows and records.
#[derive(Clone, Debug)]
struct Seg {
    epoch: u64,
    through: u64,
    rows: Vec<u64>,
    records: Vec<LogRecord>,
}

/// Who judges the claimant by its markers.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Next {
    /// The gate of its last claim, which judges the markers before that one.
    LaterGate,
    /// ... and the last one, which it does its own way. Compared where that is
    /// to end alike: it differs in what follows.
    /// - An own `Archive` row was never answered: it goes, no copy is kept.
    /// - The tail takes the place of a committed entry. A streamed one that it
    ///   does not name is queued: this node may hold the only copy.
    /// - The rows of a generation the log lists no grant of are queued: this
    ///   node would ship them.
    /// - It notes the generations it ended, and no layer for the marker's
    ///   segment.
    Gate,
    /// The first segment of the next epoch, another node's.
    Foreign,
    /// The gate of a claim after a release, which strands nothing itself.
    NoStrand,
    /// A rebuild from the log.
    Rebuild,
}

#[derive(Debug)]
struct Case {
    seed: u64,
    /// The epoch this node held, whose rows the log lacks.
    mine: u64,
    /// What the log holds before the markers.
    log: Vec<Seg>,
    markers: Vec<Seg>,
    next: Next,
}

/// The epochs before the claims.
const OLD: [u64; 2] = [1, 2];

fn rid(seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: 2,
        seq,
    }
}

fn gen_of(epoch: u64) -> u64 {
    (epoch << GEN_EPOCH_SHIFT) | 1
}

fn create_op(n: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: format!("f{n}"),
        ino: (1 << 40) | n,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn created(n: u64) -> Vec<LogRecord> {
    let create = LogRecord::Create {
        parent: ROOT_INO,
        name: format!("f{n}"),
        ino: (1 << 40) | n,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 10,
    };
    vec![create, LogRecord::Completed { rid: rid(n) }]
}

fn granted(epoch: u64) -> LogRecord {
    LogRecord::delegate_one(4, gen_of(epoch), ROOT_INO, SubtreeKind::Placed)
}

/// The log before the claims and the claims' markers.
fn case(seed: u64) -> Case {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mine = rng.pick(&OLD);
    let granting = rng.pick(&[1, 2, 0, 0]);
    let mut log = Vec::new();
    for epoch in OLD {
        let mut records = Vec::new();
        if epoch == granting {
            records.push(granted(epoch));
        }
        if rng.one_in(3) {
            records.extend(created(100 + epoch));
        }
        log.push(Seg {
            epoch,
            through: if epoch == mine { 0 } else { rng.below(3) },
            rows: vec![],
            records,
        });
    }
    let mut markers: Vec<Seg> = Vec::new();
    let mut epoch = 2;
    for _ in 0..=rng.below(3) {
        if markers.is_empty() || !rng.one_in(4) {
            epoch += 1;
        }
        let mut records = Vec::new();
        for prev_epoch in OLD {
            let through = rng.below(5);
            match rng.below(6) {
                0..=2 => records.push(LogRecord::TailFollowsThrough {
                    prev_epoch,
                    through,
                }),
                3 => records.push(LogRecord::TailFollows { prev_epoch }),
                _ => {}
            }
        }
        if rng.one_in(3) {
            records.push(LogRecord::GroupAbandoned {
                epoch: rng.pick(&OLD),
                gen: 0,
                through_known: rng.below(5),
            });
        }
        markers.push(Seg {
            epoch,
            through: 0,
            rows: vec![],
            records,
        });
    }
    Case {
        seed,
        mine,
        log,
        markers,
        next: rng.pick(&[
            Next::Gate,
            Next::LaterGate,
            Next::Foreign,
            Next::NoStrand,
            Next::Rebuild,
        ]),
    }
}

fn apply(meta: &Meta, seq: u64, seg: &Seg) {
    let pending = TouchSet::default();
    let (rows, records) = (&seg.rows, &seg.records);
    meta.apply_segment_rows(seq, seg.epoch, seg.through, rows, &[], records, &pending)
        .expect("apply");
}

/// What a node holds beside the log when the claims begin: rows of its own
/// tenure, copies and entries of another's, its queue, its rows as a delegate.
fn hold(meta: &Meta, case: &Case) {
    let mut rng = Rng(case.seed.wrapping_mul(0xd134_2543_de82_ef95) | 1);
    for (seg, seq) in case.log.iter().zip(1..) {
        apply(meta, seq, seg);
    }
    let mine = case.mine;
    let other = OLD[0] + OLD[1] - mine;
    let gate = case.next == Next::Gate;
    let shipped = case.log[other as usize - 1].through;
    let classes = [
        RowCommit::ROOT_GROUP,
        RowCommit::LONE,
        RowCommit::FINAL,
        RowCommit::ARCHIVE,
    ];
    let own_classes = &classes[..classes.len() - usize::from(gate)];
    let mut copies = Vec::new();
    for first in shipped + 1..=shipped + rng.below(5) {
        let n = 20 + first;
        copies.push(MemberTx {
            tx: BackupTx {
                first,
                last: first,
                records: created(n),
                origin: (0, 0),
            },
            class: rng.pick(&classes),
            rid: rng.one_in(2).then(|| rid(n)),
            op: rng.one_in(2).then(|| create_op(n)),
            lock_tag: LockTag::default(),
        });
    }
    if !copies.is_empty() {
        meta.member_copy_put_rows(other, 3, &copies).expect("copy");
    }
    for n in 1..=8 {
        match rng.below(7) {
            0..=2 => {
                meta.set_holder_epoch(mine);
                let _class = PendingClass::set(rng.pick(own_classes));
                execute_mutate(meta, &create_op(n), Some(rid(n))).expect("own row");
                meta.set_holder_epoch(0);
            }
            3 => {
                let gen = rng.pick(&[0, gen_of(1), gen_of(2)]);
                let (op, tag) = (create_op(n), LockTag::default());
                let committed = !gate && rng.one_in(2);
                let records = created(n);
                let _ = meta
                    .install_shadow_committed(rid(n), other, gen, &op, &tag, &records, committed)
                    .expect("shadow");
            }
            4 => {
                let mut records = created(n);
                if rng.one_in(2) {
                    records.insert(0, granted(other));
                }
                let (first, committed) = (10 + 3 * n, !gate && rng.one_in(2));
                let last = first + records.len() as u64 - 1;
                meta.install_streamed_committed(other, 1, first, last, &records, committed, (0, 0))
                    .expect("streamed");
            }
            5 => {
                let gen = gen_of(rng.pick(&OLD));
                let listed = case
                    .log
                    .iter()
                    .any(|s| s.records.contains(&granted(gen >> GEN_EPOCH_SHIFT)));
                if gate && !listed {
                    continue;
                }
                let (deps, tag) = (Position::default(), LockTag::default());
                let _class = PendingClass::set(rng.pick(&[RowCommit::LONE, RowCommit::ARCHIVE]));
                let op = create_op(n);
                // (Refused in a generation that ended.)
                let _ = meta.delegate_execute(&op, Some(rid(n)), gen, deps, &tag, Now::same(0));
            }
            _ => meta
                .queue_replay(rid(n), &create_op(n), &LockTag::default())
                .expect("queue"),
        }
    }
}

/// Two nodes that hold the same: a store and its copy.
fn two(case: &Case) -> [Meta; 2] {
    let dir = tempfile::tempdir().expect("dir");
    let meta = Meta::open(dir.path().join("m.db")).expect("open");
    hold(&meta, case);
    meta.close().expect("close");
    drop(meta);
    [(); 2].map(|()| {
        let copy = tempfile::tempdir().expect("dir").keep();
        copy_dir(&dir.path().join("m.db"), &copy);
        Meta::open_owned_copy_for_tests(copy).expect("open the copy")
    })
}

fn copy_dir(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).expect("mkdir");
    for entry in std::fs::read_dir(from).expect("read dir") {
        let entry = entry.expect("entry");
        let to = to.join(entry.file_name());
        if entry.file_type().expect("type").is_dir() {
            copy_dir(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), to).expect("copy");
        }
    }
}

/// The rows of a store by keyspace and key.
type Stored = BTreeMap<(&'static str, Vec<u8>), Vec<u8>>;

/// All that `meta` stores but the times it took from its clock.
fn stored(meta: &Meta) -> Stored {
    let r = meta.db.read_tx();
    let mut out = BTreeMap::new();
    let all: [(_, &fjall::Keyspace); 13] = [
        ("ns", meta.ns.as_ref()),
        ("orphans", meta.orphans.as_ref()),
        ("journal", meta.journal_ks.as_ref()),
        ("journal_tx", meta.journal_tx.as_ref()),
        ("journal_origin", meta.journal_origin.as_ref()),
        ("local", meta.local.as_ref()),
        ("spec", meta.spec.as_ref()),
        ("spec_live", meta.spec_live.as_ref()),
        ("pending_replay", meta.pending_replay.as_ref()),
        ("backup_tail", meta.backup_tail.as_ref()),
        ("completed", meta.completed.as_ref()),
        ("chunk_ref", meta.chunk_ref.as_ref()),
        ("xattr_by_name", meta.xattr_by_name.as_ref()),
    ];
    let root = constellation_mtree::keys::inode(ROOT_INO);
    for (name, ks) in all {
        for guard in r.iter(ks) {
            let (k, v) = guard.into_inner().expect("row");
            let mut v = v.to_vec();
            if name == "ns" && k == root {
                continue;
            }
            if name == "completed" {
                v[8..16].fill(0);
            }
            out.insert((name, k.to_vec()), v);
        }
    }
    out
}

/// What a gate notes of the generations it ended.
const ENDED: [&[u8]; 2] = [b"deleg_ended_at_gate:", b"deleg_idx:"];

/// `stored` but for what a gate alone notes, and for the numbers of its layers
/// and its queue (the order of the queue stays).
fn of_the_gate(stored: Stored) -> Stored {
    const NOTES: [&str; 4] = [
        "next_dirty_seq",
        "next_spec_seq",
        "pending_replay_gen",
        "spec_floor",
    ];
    let mut out = Stored::new();
    let queue: Vec<Vec<u8>> = (stored.keys())
        .filter(|(ks, _)| *ks == "pending_replay")
        .map(|(_, key)| key.clone())
        .collect();
    let nth = |key: &[u8]| queue.iter().position(|k| k == key).expect("queued");
    for ((ks, key), v) in stored {
        let note = |n: &&[u8]| ks == "local" && key.starts_with(n);
        let numbers = NOTES.map(str::as_bytes);
        if ks == "spec" || numbers.iter().chain(&ENDED).any(note) {
            continue;
        }
        if ks == "pending_replay" {
            out.insert((ks, nth(&key).to_be_bytes().to_vec()), v);
        } else if let Some(seq) = (ks == "local")
            .then(|| key.strip_prefix(b"replay_origin/"))
            .flatten()
        {
            let seq: u64 = std::str::from_utf8(seq)
                .expect("a number")
                .parse()
                .expect("one");
            let place = nth(&seq.to_be_bytes());
            out.insert((ks, format!("replay_origin/{place}").into_bytes()), v);
        } else if ks == "local" && key.starts_with(b"queue_place/") {
            out.insert((ks, key), nth(&v).to_be_bytes().to_vec());
        } else {
            out.insert((ks, key), v);
        }
    }
    out
}

/// This node's own marker landed.
fn ack(meta: &Meta, seq: u64, marker: &Seg) {
    let (epoch, jseq) = (marker.epoch, marker.through);
    meta.ack_own_marker(seq, JournalPos { epoch, jseq }, &marker.records)
        .expect("ack");
}

/// The gate of the claim whose marker is `last`, without a tail.
fn gate(meta: &Meta, last: &Seg) {
    gate_with(meta, last, None);
}

fn gate_with(meta: &Meta, last: &Seg, tail: Option<TailArgs>) {
    let proof = OrphanProof::of(&last.records);
    let args = StrandArgs {
        epoch: last.epoch,
        own_gens: &[],
        abandoned: proof.upto,
        carried: &HashSet::new(),
        proof: &proof,
        marker: &last.records,
        own_lost_from: &BTreeMap::new(),
        reappend_version: 0,
    };
    meta.reship_at_takeover(Some(args), tail).expect("the gate");
}

/// The claimant of `case` and a node that applied its markers.
fn compare(case: &Case) -> Result<(), String> {
    let [claimant, replica] = two(case);
    assert!(stored(&claimant) == stored(&replica), "premise: alike");
    let last = case.markers.last().expect("a marker");
    let mut seq = case.log.len() as u64;
    for (i, marker) in case.markers.iter().enumerate() {
        seq += 1;
        ack(&claimant, seq, marker);
        if case.next == Next::LaterGate && i + 1 == case.markers.len() {
            ack(&replica, seq, marker);
        } else {
            apply(&replica, seq, marker);
        }
    }
    match case.next {
        Next::Gate => gate(&claimant, last),
        Next::NoStrand => {
            claimant.reship_at_takeover(None, None).expect("the gate");
        }
        Next::LaterGate => {
            gate(&claimant, last);
            gate(&replica, last);
        }
        Next::Foreign => {
            let next = Seg {
                epoch: last.epoch + 1,
                through: 0,
                rows: vec![],
                records: vec![LogRecord::TailFollowsThrough {
                    prev_epoch: last.epoch,
                    through: 1,
                }],
            };
            for meta in [&claimant, &replica] {
                apply(meta, seq + 1, &next);
            }
        }
        Next::Rebuild => {
            let side = Meta::open_in_memory().expect("open");
            for (seg, at) in case.log.iter().chain(&case.markers).zip(1..) {
                apply(&side, at, seg);
            }
            for meta in [&claimant, &replica] {
                meta.replace_ns_from_rebuilt(&side, &HashSet::new())
                    .expect("rebuild");
            }
        }
    }
    let (mut here, mut there) = (stored(&claimant), stored(&replica));
    if case.next == Next::LaterGate {
        for m in [&mut here, &mut there] {
            // (It notes the generations that the markers before ended, too.)
            m.retain(|(ks, k), _| *ks != "local" || !ENDED.iter().any(|n| k.starts_with(n)));
        }
    }
    if case.next == Next::Gate {
        (here, there) = (of_the_gate(here), of_the_gate(there));
    }
    let show = |(ks, k): &(&str, Vec<u8>)| format!("{ks}/{}", k.escape_ascii());
    let mut differs = Vec::new();
    for key in here.keys().chain(there.keys()).collect::<BTreeSet<_>>() {
        if here.get(key) != there.get(key) {
            let is = |m: Option<&Vec<u8>>| m.map(|v| v.escape_ascii().to_string());
            let (here, there) = (is(here.get(key)), is(there.get(key)));
            differs.push(format!("{}: {here:?}, replica {there:?}", show(key)));
        }
    }
    if differs.is_empty() {
        return Ok(());
    }
    Err(format!("{case:?}\n  {}", differs.join("\n  ")))
}

/// Whatever a node held when it claimed, and whoever judges it by its markers
/// (the gate, another epoch's first segment, a rebuild), all it stores is what a
/// node stores that applied them.
#[test]
fn a_claimant_stores_what_a_node_does_that_applied_its_markers() {
    let env = |name: &str, or: u64| std::env::var(name).map_or(or, |v| v.parse().expect("number"));
    let (from, cases) = (env("OWN_MARKER_FROM", 0), env("OWN_MARKER_CASES", 1000));
    let failed: Vec<String> = std::thread::scope(|scope| {
        let threads = 6;
        let one = |t| {
            move || {
                let seeds = (from + t..from + cases).step_by(threads as usize);
                seeds
                    .filter_map(|seed| compare(&case(seed)).err())
                    .collect::<Vec<_>>()
            }
        };
        let running: Vec<_> = (0..threads).map(|t| scope.spawn(one(t))).collect();
        running
            .into_iter()
            .flat_map(|r| r.join().expect("a thread"))
            .collect()
    });
    let shown = failed
        .iter()
        .take(env("OWN_MARKER_SHOW", 6) as usize)
        .cloned()
        .collect::<Vec<_>>();
    assert!(
        failed.is_empty(),
        "{} of {cases}:\n{}",
        failed.len(),
        shown.join("\n")
    );
}

/// A claimant whose gate judged its marker and a node that applied it, each
/// after `held`. The marker says that the tail of epoch 1 follows.
fn gate_and_replica(held: impl Fn(&Meta)) -> [Meta; 2] {
    let marker = Seg {
        epoch: 2,
        through: 0,
        rows: vec![],
        records: vec![LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through: 9,
        }],
    };
    let [claimant, replica] = [(); 2].map(|()| Meta::open_in_memory().expect("open"));
    held(&claimant);
    held(&replica);
    ack(&claimant, 1, &marker);
    gate(&claimant, &marker);
    apply(&replica, 1, &marker);
    [claimant, replica]
}

/// The copies `meta` keeps of rows of epoch 1, and the rids it queues.
fn kept_and_queued(meta: &Meta) -> (usize, Vec<Rid>) {
    let copies = meta.member_copy_rows(1).expect("copies");
    let queued = meta.pending_replays().expect("queue");
    let copies = copies.map_or(0, |(_, rows)| rows.len());
    (copies, queued.iter().map(|q| q.rid).collect())
}

/// Difference 1 of the gate: an own `Archive` row was never answered. The gate
/// drops it; what it said is gone from the namespace, too.
#[test]
fn a_gate_drops_an_own_archive_row() {
    let nodes = gate_and_replica(|meta| {
        meta.set_holder_epoch(1);
        let _class = PendingClass::set(RowCommit::ARCHIVE);
        execute_mutate(meta, &create_op(1), Some(rid(1))).expect("own row");
        meta.set_holder_epoch(0);
    });
    for meta in &nodes {
        assert!(meta.lookup(ROOT_INO, "f1").expect("read").is_none());
        assert_eq!(meta.journal_len().expect("read"), 0);
    }
    assert_eq!(kept_and_queued(&nodes[0]), (0, vec![]), "the gate");
}

/// Difference 2: a committed entry. A replica keeps it until the log carries the
/// row. The gate puts the tail in its place, which holds every row the holder
/// answered; a streamed one the tail does not name is queued, as this node may
/// hold the only copy.
#[test]
fn a_gate_takes_committed_entries_out_and_queues_a_streamed_one() {
    let answered = |meta: &Meta| {
        let (op, tag, records) = (create_op(1), LockTag::default(), created(1));
        let _ = meta
            .install_shadow_committed(rid(1), 1, 0, &op, &tag, &records, true)
            .expect("shadow");
    };
    let streamed = |meta: &Meta| {
        meta.install_streamed_committed(1, 1, 1, 2, &created(1), true, (0, 0))
            .expect("streamed");
    };
    for (nodes, queued) in [
        (gate_and_replica(answered), vec![]),
        (gate_and_replica(streamed), vec![rid(1)]),
    ] {
        let [claimant, replica] = nodes;
        assert_eq!(kept_and_queued(&claimant), (0, queued), "the gate");
        assert!(!claimant.has_outstanding_speculation());
        assert_eq!(kept_and_queued(&replica), (0, vec![]), "a replica");
        assert!(replica.has_outstanding_speculation());
    }
}

/// Difference 3: an own row as the delegate of a generation the log lists no
/// grant of. In the journal of the new root it would ship ungranted: the gate
/// queues it and ends the generation. A replica ships nothing.
#[test]
fn a_gate_queues_an_own_row_of_a_generation_without_a_grant() {
    let gen = gen_of(1);
    let [claimant, replica] = gate_and_replica(|meta| {
        let (op, deps, tag) = (create_op(1), Position::default(), LockTag::default());
        let _class = PendingClass::set(RowCommit::LONE);
        meta.delegate_execute(&op, Some(rid(1)), gen, deps, &tag, Now::same(0))
            .expect("delegate");
    });
    assert_eq!(kept_and_queued(&claimant), (0, vec![rid(1)]), "the gate");
    assert_eq!(claimant.void_cut(gen).expect("read"), Some(0), "ended");
    assert!(claimant.journal_own_gens().expect("read").is_empty());
    assert_eq!(kept_and_queued(&replica), (0, vec![]), "a replica");
    assert_eq!(replica.journal_own_gens().expect("read"), [gen]);
}

/// The process ended between a marker and its gate, and the node claims again:
/// the gate has a tail and an earlier marker is still kept. That one is applied
/// before the tail, and nothing else comes of it than of the gate alone: each
/// row is once in the journal or in the queue, and no read waits for a copy.
#[test]
fn a_gate_with_a_tail_applies_the_marker_of_the_claim_before() {
    // The tail reaches the second of three rows of epoch 1, of two records each.
    const THROUGH: u64 = 4;
    // This node was the holder ...
    let holder = |meta: &Meta| {
        meta.set_holder_epoch(1);
        for (n, class) in [
            (1, RowCommit::ARCHIVE),
            (2, RowCommit::ROOT_GROUP),
            (3, RowCommit::ROOT_GROUP),
        ] {
            let _class = PendingClass::set(class);
            execute_mutate(meta, &create_op(n), Some(rid(n))).expect("own row");
        }
        meta.set_holder_epoch(0);
    };
    // ... or another was: it streamed the rows here, and they are committed.
    let member = |meta: &Meta| {
        for n in 1..=3 {
            meta.install_streamed_committed(1, 1, 2 * n - 1, 2 * n, &created(n), true, (0, 0))
                .expect("streamed");
        }
        let (op, deps, tag) = (create_op(4), Position::default(), LockTag::default());
        let _class = PendingClass::set(RowCommit::LONE);
        meta.delegate_execute(&op, Some(rid(4)), gen_of(1), deps, &tag, Now::same(0))
            .expect("delegate");
    };
    let tail = [1, 2].map(|n| BackupTx {
        first: 2 * n - 1,
        last: 2 * n,
        records: created(n),
        origin: (0, 0),
    });
    let held: [&dyn Fn(&Meta); 2] = [&holder, &member];
    for (held, queued) in held.into_iter().zip([vec![3], vec![3, 4]]) {
        for (next_epoch, abandon) in [(2, false), (2, true), (3, false), (3, true)] {
            let mut records = vec![LogRecord::TailFollowsThrough {
                prev_epoch: 1,
                through: THROUGH,
            }];
            if abandon {
                records.push(LogRecord::GroupAbandoned {
                    epoch: 1,
                    gen: 0,
                    through_known: THROUGH,
                });
            }
            let marker = |epoch| Seg {
                epoch,
                through: 0,
                rows: vec![],
                records: records.clone(),
            };
            let [again, once] = [true, false].map(|again| {
                let meta = Meta::open_in_memory().expect("open");
                held(&meta);
                if again {
                    ack(&meta, 1, &marker(2));
                }
                let last = marker(next_epoch);
                ack(&meta, 2, &last);
                meta.backup_append(1, &tail).expect("tail");
                let args = TailArgs {
                    epoch: 1,
                    through: THROUGH,
                    config_version: 3,
                    class: None,
                };
                gate_with(&meta, &last, Some(args));
                let txs = meta.journal_txs_from(1, usize::MAX).expect("journal");
                (txs, kept_and_queued(&meta), meta.read_holds())
            });
            // (An own row of the group past the tail was answered by nobody, and
            // its client asks again; after an abandon that is not known.)
            let mut queued = queued.clone();
            if !(abandon || queued.contains(&4)) {
                queued.clear();
            }
            let case = format!("epoch {next_epoch}, abandon {abandon}, queued {queued:?}");
            assert_eq!(again, once, "as without the earlier marker: {case}");
            let (txs, (_, in_queue), holds) = &again;
            let records = txs.iter().flat_map(|tx| &tx.records);
            let journaled: Vec<Rid> = records
                .filter_map(|r| match r {
                    LogRecord::Completed { rid } => Some(*rid),
                    _ => None,
                })
                .collect();
            assert_eq!(journaled, [rid(1), rid(2)], "journal: {case}");
            let mut in_queue = in_queue.clone();
            in_queue.sort_unstable();
            let queued: Vec<Rid> = queued.iter().map(|n| rid(*n)).collect();
            assert_eq!(in_queue, queued, "queue: {case}");
            assert!(holds.is_empty(), "{holds:?}: {case}");
        }
    }
}

/// Every publish asks for the markers to be applied. With none kept, that asks
/// for no write transaction: it waits for no writer and writes nothing.
#[test]
fn without_a_kept_marker_a_publish_asks_no_writer() {
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    let meta = Meta::open_in_memory().expect("open");
    let writers = std::sync::Arc::new(AtomicU64::new(0));
    let asked = writers.clone();
    let hook = move || {
        asked.fetch_add(1, Relaxed);
    };
    meta.set_writer_wait_hook_for_tests(Some(std::sync::Arc::new(hook)));
    let of_a_publish = || {
        let before = writers.load(Relaxed);
        meta.reship_epochs_at_takeover(None, &[]).expect("applied");
        writers.load(Relaxed) - before
    };
    assert_eq!(of_a_publish(), 0);
    let marker = Seg {
        epoch: 2,
        through: 0,
        rows: vec![],
        records: vec![LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through: 9,
        }],
    };
    ack(&meta, 1, &marker);
    assert_eq!(of_a_publish(), 1, "the kept marker is applied");
    assert_eq!(of_a_publish(), 0);
}
