//! `Meta::prune_recent_shipped` against the walk it replaced: the same
//! `recent` entries are dropped in every state.

use crate::floor::FloorPins;
use crate::mutate::{execute, MutateOp};
use crate::rid::Rid;
use crate::store::inbox::CompletedOutcome;
use crate::store::{journal, Meta};
use constellation_fs_core::types::ROOT_INO;
use std::collections::BTreeSet;

fn rid(inc: u32, seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: inc,
        seq,
    }
}

fn create(name: &str, n: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino: (7 << 40) | n,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn held(meta: &Meta) -> BTreeSet<Rid> {
    meta.recent
        .lock()
        .expect("recent")
        .iter()
        .flat_map(|((node, incarnation), bucket)| {
            bucket.keys().map(move |seq| Rid {
                node: *node,
                incarnation: *incarnation,
                seq: *seq,
            })
        })
        .collect()
}

/// The walk this replaced, as the oracle: the entries it would drop now.
fn old_drops(meta: &Meta, upto: u64) -> BTreeSet<Rid> {
    held(meta)
        .into_iter()
        .filter(|rid| {
            matches!(
                meta.completed_outcome(*rid).expect("read the row"),
                Some(CompletedOutcome::Executed { position }) if position != 0 && position <= upto
            )
        })
        .collect()
}

fn set_row(meta: &Meta, rid: Rid, row: Option<Vec<u8>>) {
    let mut tx = meta.db.write_tx();
    match row {
        Some(v) => meta.completed.put(&mut tx, rid, v),
        None => meta.completed.drop_row(&mut tx, rid),
    }
    tx.commit().expect("commit the row");
}

/// A row written again at a new own position, as a re-applied transaction
/// does (`append_completion_tx`).
fn rejournal(meta: &Meta, rid: Rid) {
    let mut tx = meta.db.write_tx();
    journal::append_completion_tx(
        &mut tx,
        &meta.journal_ks,
        &meta.local,
        &meta.completed,
        &meta.recent_pos,
        rid,
    )
    .expect("append the completion");
    tx.commit().expect("commit the completion");
}

fn checked_prune(meta: &Meta, upto: u64) -> u64 {
    let before = held(meta);
    let expected = old_drops(meta, upto);
    let pruned = meta.prune_recent_shipped(upto).expect("prune");
    let after = held(meta);
    let expected_after: BTreeSet<Rid> = before.difference(&expected).copied().collect();
    assert_eq!(after, expected_after, "upto {upto}");
    assert_eq!(pruned as usize, expected.len(), "upto {upto}");
    pruned
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Mixed positions, the log's rows (position 0), refusals, removed rows,
/// rows written again, rids dead by a floor or pinned, entries
/// remembered twice: after every prune, `recent` is what the old walk left.
#[test]
fn prune_drops_what_the_walk_dropped() {
    for seed in 1..=6u64 {
        let meta = Meta::open_in_memory().expect("open");
        let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        let mut next_seq = [1u64, 1u64];
        let mut executed: Vec<Rid> = Vec::new();
        let mut max_pos = 8u64;
        let mut dropped_total = 0u64;
        for _ in 0..400 {
            match rng.below(10) {
                0..=2 => {
                    let inc = 1 + rng.below(2) as u32;
                    let seq = next_seq[(inc - 1) as usize];
                    next_seq[(inc - 1) as usize] += 1;
                    let r = rid(inc, seq);
                    execute(
                        &meta,
                        &create(&format!("f{inc}-{seq}"), seq + 1000 * inc as u64),
                        Some(r),
                    )
                    .expect("execute");
                    meta.remember_outcome(r, &[]);
                    executed.push(r);
                    max_pos += 4;
                }
                3 => {
                    if let Some(r) = executed.get(rng.below(executed.len().max(1) as u64) as usize)
                    {
                        set_row(
                            &meta,
                            *r,
                            Some(Meta::encode_completed_row(0, 0, &meta.local)),
                        );
                    }
                }
                4 => {
                    if let Some(r) = executed.get(rng.below(executed.len().max(1) as u64) as usize)
                    {
                        let row = if rng.below(2) == 0 {
                            None
                        } else {
                            Some(Meta::encode_refused_row(
                                1 + rng.below(max_pos),
                                0,
                                constellation_types::Code::NotFound,
                                &meta.local,
                            ))
                        };
                        set_row(&meta, *r, row);
                    }
                }
                5 => {
                    if let Some(r) = executed.get(rng.below(executed.len().max(1) as u64) as usize)
                    {
                        if rng.below(2) == 0 {
                            rejournal(&meta, *r);
                        } else {
                            let n = 100_000 + max_pos;
                            execute(&meta, &create(&format!("again{n}"), n), Some(*r))
                                .expect("execute again");
                        }
                        max_pos += 4;
                    }
                }
                6 => {
                    if let Some(r) = executed.get(rng.below(executed.len().max(1) as u64) as usize)
                    {
                        meta.remember_outcome(*r, &[]);
                    }
                }
                7 => {
                    if let Some(r) = executed.get(rng.below(executed.len().max(1) as u64) as usize)
                    {
                        meta.forget_recent(*r);
                    }
                }
                8 => {
                    let inc = 1 + rng.below(2) as u32;
                    let top = next_seq[(inc - 1) as usize];
                    let floor = rng.below(top + 1);
                    let a = rng.below(top + 1);
                    let fp = FloorPins {
                        floor,
                        pins: vec![(a, a + rng.below(3))],
                    };
                    meta.note_requester_floor(7, inc, fp);
                }
                _ => {
                    let upto = match rng.below(6) {
                        0 => 0,
                        1 => u64::MAX,
                        _ => rng.below(max_pos + 3),
                    };
                    dropped_total += checked_prune(&meta, upto);
                }
            }
        }
        dropped_total += checked_prune(&meta, u64::MAX);
        assert!(
            dropped_total > 0,
            "seed {seed}: the scenario drops something"
        );
    }
}

/// Table: each kind of row, shipped before, at and after its position.
#[test]
fn prune_table_of_rows_and_positions() {
    let meta = Meta::open_in_memory().expect("open");
    let make = |seq: u64| {
        let r = rid(1, seq);
        execute(&meta, &create(&format!("t{seq}"), seq), Some(r)).expect("execute");
        meta.remember_outcome(r, &[]);
        r
    };
    let own = make(1);
    let logged = make(2);
    let refused = make(3);
    let removed = make(4);
    let pinned = make(5);
    let later = make(6);
    let p = |r: Rid| meta.completed_position(r).expect("read").expect("a row");
    let own_pos = p(own);
    let pinned_pos = p(pinned);
    let later_pos = p(later);
    set_row(
        &meta,
        logged,
        Some(Meta::encode_completed_row(0, 0, &meta.local)),
    );
    set_row(
        &meta,
        refused,
        Some(Meta::encode_refused_row(
            2,
            0,
            constellation_types::Code::NotFound,
            &meta.local,
        )),
    );
    set_row(&meta, removed, None);
    // Every rid at or below the floor is pinned: the floor keeps them all,
    // and a ship still drops them (as the walk did).
    meta.note_requester_floor(
        7,
        1,
        FloorPins {
            floor: 5,
            pins: vec![(1, 5)],
        },
    );
    assert!(held(&meta).contains(&pinned));
    // Before the first position: nothing. At it: that rid alone.
    assert_eq!(checked_prune(&meta, own_pos - 1), 0);
    assert_eq!(checked_prune(&meta, own_pos), 1);
    assert!(!held(&meta).contains(&own));
    // Position 0 rows, refusals and removed rows stay.
    for r in [logged, refused, removed] {
        assert!(held(&meta).contains(&r));
    }
    assert_eq!(checked_prune(&meta, pinned_pos), 1);
    assert!(!held(&meta).contains(&pinned));
    // The row moves on after it was noted: dropped when its new position ships.
    rejournal(&meta, later);
    let moved = p(later);
    assert!(moved > later_pos);
    assert_eq!(checked_prune(&meta, later_pos), 0);
    assert_eq!(checked_prune(&meta, moved), 1);
    // The same rid executed again, after its outcome was remembered: its
    // new row's position is the one a ship drops it at.
    let again = make(7);
    let again_pos = p(again);
    execute(&meta, &create("t7b", 70), Some(again)).expect("execute again");
    let again_moved = p(again);
    assert!(again_moved > again_pos);
    assert_eq!(checked_prune(&meta, again_pos), 0);
    assert_eq!(checked_prune(&meta, again_moved), 1);
    assert_eq!(checked_prune(&meta, u64::MAX), 0);
}

/// A ship that covered a row before its outcome was remembered still
/// drops the entry afterwards.
#[test]
fn prune_after_the_ship_that_came_before_the_remember() {
    let meta = Meta::open_in_memory().expect("open");
    let r = rid(1, 1);
    execute(&meta, &create("early", 1), Some(r)).expect("execute");
    let pos = meta.completed_position(r).expect("read").expect("a row");
    assert_eq!(meta.prune_recent_shipped(pos).expect("prune"), 0);
    meta.remember_outcome(r, &[]);
    assert_eq!(checked_prune(&meta, pos), 1);
}

/// An entry that leaves `recent` leaves the index.
#[test]
fn the_index_follows_recent() {
    let meta = Meta::open_in_memory().expect("open");
    let make = |seq: u64| {
        let r = rid(1, seq);
        execute(&meta, &create(&format!("i{seq}"), seq), Some(r)).expect("execute");
        meta.remember_outcome(r, &[]);
        r
    };
    // The write notes each; the remember notes it again (one candidate).
    let a = make(1);
    let b = make(2);
    let c = make(3);
    let d = make(4);
    assert_eq!(meta.recent_pos.len(), 4);
    meta.forget_recent(a);
    assert_eq!(meta.recent_pos.len(), 3);
    meta.note_requester_floor(
        7,
        1,
        FloorPins {
            floor: 2,
            pins: vec![],
        },
    );
    assert_eq!(meta.recent_pos.len(), 2, "b dead by the floor");
    assert!(held(&meta).contains(&c) && held(&meta).contains(&d) && !held(&meta).contains(&b));
    meta.prune_recent_older_than(i64::MAX / 2, 0);
    assert_eq!(held(&meta).len(), 2, "alive by the floor: kept");
    meta.note_requester_floor(
        7,
        1,
        FloorPins {
            floor: 9,
            pins: vec![],
        },
    );
    assert_eq!(meta.recent_pos.len(), 0);
    meta.prune_recent_older_than(i64::MAX / 2, 0);
}

/// A prune that runs after `remember_outcome` read the row and before it
/// inserted the entry must not cost the entry its ship.
#[test]
fn a_prune_between_the_row_read_and_the_insert() {
    let meta = Meta::open_in_memory().expect("open");
    let r = rid(1, 1);
    execute(&meta, &create("race", 1), Some(r)).expect("execute");
    super::REMEMBER_PAUSE.with(|p| {
        *p.borrow_mut() = Some(Box::new(|m: &Meta| {
            m.prune_recent_shipped(u64::MAX)
                .expect("prune in the pause");
        }));
    });
    meta.remember_outcome(r, &[]);
    super::REMEMBER_PAUSE.with(|p| *p.borrow_mut() = None);
    assert!(held(&meta).contains(&r));
    assert_eq!(checked_prune(&meta, u64::MAX), 1);
}

/// A row that does not read stays a failure of the prune (as of the walk),
/// at remember time and later, and costs no candidate.
#[test]
fn a_corrupt_row_fails_the_prune_until_it_reads() {
    let meta = Meta::open_in_memory().expect("open");
    let a = rid(1, 1);
    let b = rid(1, 2);
    for (r, n) in [(a, 1), (b, 2)] {
        execute(&meta, &create(&format!("c{n}"), n), Some(r)).expect("execute");
    }
    let pos_a = meta.completed_position(a).expect("read").expect("row");
    let pos_b = meta.completed_position(b).expect("read").expect("row");
    // `a`: unreadable when remembered. `b`: when its ship comes.
    set_row(&meta, a, Some(vec![1, 2, 3]));
    meta.remember_outcome(a, &[]);
    meta.remember_outcome(b, &[]);
    set_row(&meta, b, Some(vec![1, 2, 3]));
    assert!(meta.prune_recent_shipped(u64::MAX).is_err());
    assert!(
        meta.prune_recent_shipped(u64::MAX).is_err(),
        "still unreadable"
    );
    assert_eq!(held(&meta).len(), 2);
    set_row(
        &meta,
        a,
        Some(Meta::encode_completed_row(pos_a, 0, &meta.local)),
    );
    set_row(
        &meta,
        b,
        Some(Meta::encode_completed_row(pos_b, 0, &meta.local)),
    );
    assert_eq!(checked_prune(&meta, u64::MAX), 2);
}

/// The cap's eviction takes the index entries with the outcomes.
#[test]
fn cap_eviction_leaves_no_index_entry() {
    let meta = Meta::open_in_memory().expect("open");
    let cap = crate::store::MAX_RECENT_PER_INCARNATION as u64;
    meta.note_requester_floor(
        7,
        1,
        FloorPins {
            floor: u64::MAX / 2,
            pins: vec![],
        },
    );
    for seq in 1..=cap + 3 {
        let r = rid(1, seq);
        execute(&meta, &create(&format!("cap{seq}"), seq), Some(r)).expect("execute");
        meta.remember_outcome(r, &[]);
    }
    assert_eq!(held(&meta).len() as u64, cap);
    assert_eq!(meta.recent_pos.len() as u64, cap);
    assert_eq!(meta.recent_pos.live_len() as u64, cap);
}

/// A row that moved past `upto` after it was noted is noted again, with
/// nothing but the prune to learn of it.
#[test]
fn a_row_that_moved_past_upto_is_noted_again() {
    let meta = Meta::open_in_memory().expect("open");
    let r = rid(1, 1);
    execute(&meta, &create("mv", 1), Some(r)).expect("execute");
    meta.remember_outcome(r, &[]);
    let p1 = meta.completed_position(r).expect("read").expect("row");
    set_row(
        &meta,
        r,
        Some(Meta::encode_completed_row(p1 + 10, 0, &meta.local)),
    );
    assert_eq!(checked_prune(&meta, p1), 0);
    assert_eq!(checked_prune(&meta, p1 + 10), 1);
}

/// A rid whose row was the log's when remembered, then executed again:
/// the write's own note is all there is to find it by.
#[test]
fn a_write_after_the_remember_is_noted_by_the_writer() {
    let meta = Meta::open_in_memory().expect("open");
    let r = rid(1, 1);
    execute(&meta, &create("w1", 1), Some(r)).expect("execute");
    set_row(
        &meta,
        r,
        Some(Meta::encode_completed_row(0, 0, &meta.local)),
    );
    meta.remember_outcome(r, &[]);
    execute(&meta, &create("w2", 2), Some(r)).expect("execute again");
    assert_eq!(checked_prune(&meta, u64::MAX), 1);
}

/// Writers, log applies, re-journals and ships at once: once they stop,
/// one prune leaves what the walk would have left.
#[test]
fn prune_under_concurrent_writers() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    let meta = std::sync::Arc::new(Meta::open_in_memory().expect("open"));
    let stop = AtomicBool::new(false);
    // What the pruner has dropped so far: the writers go on until it is
    // some, so that the two have run side by side.
    let pruned = AtomicU64::new(0);
    let started = std::time::Instant::now();
    std::thread::scope(|s| {
        let pruner = s.spawn(|| {
            let mut rng = Rng(0x1234_5678_9abc_def1);
            let mut runs = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let tip = meta.journal_tip().expect("tip");
                let upto = if rng.below(4) == 0 {
                    rng.below(tip + 1)
                } else {
                    tip
                };
                let dropped = meta.prune_recent_shipped(upto).expect("prune");
                pruned.fetch_add(dropped, Ordering::Relaxed);
                runs += 1;
            }
            runs
        });
        let writers: Vec<_> = (0..4u64)
            .map(|t| {
                let meta = meta.clone();
                let pruned = &pruned;
                s.spawn(move || {
                    let mut rng = Rng(0xfeed_0000 + t * 7919);
                    let mut mine: Vec<Rid> = Vec::new();
                    // (Below 50 000: the second create's number.)
                    for seq in 1..50_000u64 {
                        let waited = started.elapsed() > std::time::Duration::from_secs(30);
                        if seq > 150 && (pruned.load(Ordering::Relaxed) > 0 || waited) {
                            break;
                        }
                        let r = Rid {
                            node: 20 + t,
                            incarnation: 1,
                            seq,
                        };
                        let n = t * 100_000 + seq;
                        execute(&meta, &create(&format!("k{n}"), n), Some(r)).expect("execute");
                        meta.remember_outcome(r, &[]);
                        mine.push(r);
                        let other = mine[rng.below(mine.len() as u64) as usize];
                        match rng.below(4) {
                            0 => set_row(
                                &meta,
                                other,
                                Some(Meta::encode_completed_row(0, 0, &meta.local)),
                            ),
                            1 => rejournal(&meta, other),
                            2 => {
                                let m = n + 50_000;
                                execute(&meta, &create(&format!("k{m}"), m), Some(other))
                                    .expect("execute again");
                            }
                            _ => {}
                        }
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().expect("writer");
        }
        stop.store(true, Ordering::Relaxed);
        let runs = pruner.join().expect("pruner");
        let dropped = pruned.load(Ordering::Relaxed);
        assert!(
            runs > 0 && dropped > 0,
            "the pruner ran and dropped entries: runs {runs}, dropped {dropped}"
        );
    });
    checked_prune(&meta, u64::MAX);
}

/// The paths that write an executed row at a position, and the one that
/// fills `recent`, are the ones the index is told of. A new one fails here.
#[test]
fn every_writer_of_a_positioned_row_is_known() {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for e in std::fs::read_dir(dir).expect("read_dir") {
            let p = e.expect("entry").path();
            if p.is_dir() {
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    walk(&root, &mut files);
    let mut positioned = BTreeSet::new();
    let mut fillers = BTreeSet::new();
    for f in files {
        let name = f
            .strip_prefix(&root)
            .expect("under src")
            .display()
            .to_string();
        let src = std::fs::read_to_string(&f).expect("read");
        for line in src.lines() {
            let l = line.trim();
            if l.starts_with("//") {
                continue;
            }
            if l.contains("encode_completed_row(")
                && !l.contains("fn encode_completed_row")
                && !l.contains("encode_completed_row(0,")
                && !l.contains("Self::encode_completed_row(position")
            {
                positioned.insert(name.clone());
            }
            if l.contains("recent.entry(") {
                fillers.insert(name.clone());
            }
        }
    }
    // Test code in these files writes rows directly, after `remember_outcome`
    // or without it, and is exercised against the oracle above.
    let known: BTreeSet<String> = [
        "store/journal.rs",
        "store/floor.rs",
        "store/lock_bench.rs",
        "store/originwalk_tests.rs",
        "store/recent_prune_tests.rs",
    ]
    .iter()
    .map(|s| s.to_string())
    .collect();
    assert_eq!(positioned, known, "a writer of positioned completed rows");
    // `store/mod.rs`: `remember_outcome`, and a test that seeds `recent`;
    // this file names the pattern.
    let known: BTreeSet<String> = ["store/mod.rs", "store/recent_prune_tests.rs"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(fillers, known, "a filler of `recent`");
}

/// A candidate whose row fails to read when its ship comes is not lost.
#[test]
fn a_candidate_survives_a_failed_prune() {
    let meta = Meta::open_in_memory().expect("open");
    let r = rid(1, 1);
    execute(&meta, &create("cand", 1), Some(r)).expect("execute");
    meta.remember_outcome(r, &[]);
    let pos = meta.completed_position(r).expect("read").expect("row");
    set_row(&meta, r, Some(vec![1, 2, 3]));
    assert!(meta.prune_recent_shipped(u64::MAX).is_err());
    set_row(
        &meta,
        r,
        Some(Meta::encode_completed_row(pos, 0, &meta.local)),
    );
    assert_eq!(checked_prune(&meta, u64::MAX), 1);
}

/// A write for a rid `recent` does not hold notes nothing.
#[test]
fn a_write_for_a_rid_not_in_recent_is_not_indexed() {
    let meta = Meta::open_in_memory().expect("open");
    execute(&meta, &create("nr", 1), Some(rid(1, 1))).expect("execute");
    assert_eq!(meta.recent_pos.len(), 0);
}
