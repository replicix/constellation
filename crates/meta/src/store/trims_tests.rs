//! `store::trims`: when a rid without an outcome may have run.

use super::*;
use crate::floor::FloorPins;
use crate::rid::Rid;
use crate::{execute_mutate, MetaStore, MutateOp};
use constellation_fs_core::types::ROOT_INO;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 7,
        incarnation: 1,
        seq,
    }
}

fn set() -> MutateOp {
    MutateOp::SetXattr {
        ino: ROOT_INO,
        name: "user.v".into(),
        value: "x".into(),
        mode: 0,
    }
}

fn floor(meta: &Meta, floor: u64, pins: &[(u64, u64)]) {
    let pins = pins.to_vec();
    let fp = FloorPins { floor, pins };
    meta.journal_requester_floor(7, 1, &fp).unwrap();
}

/// Everything shipped and past the retention.
fn trim(meta: &Meta) {
    let rows = MetaStore::take_journal(meta, usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
    meta.ack_journal_rows_at(&seqs, 1).unwrap();
    meta.prune_completed(i64::MAX / 2, 0).unwrap();
    meta.prune_recent_older_than(i64::MAX / 2, 0);
}

fn refused(meta: &Meta, seq: u64) -> bool {
    match execute_mutate(meta, &set(), Some(rid(seq))) {
        Ok(_) => false,
        Err(MetaError::OutcomeTrimmed) => true,
        Err(error) => panic!("{error}"),
    }
}

#[test]
fn a_rid_above_what_was_trimmed_runs_and_a_trimmed_one_does_not() {
    let meta = Meta::open_in_memory().unwrap();
    for seq in [1, 3] {
        execute_mutate(&meta, &set(), Some(rid(seq))).unwrap();
    }
    floor(&meta, 9, &[]);
    assert!(
        !meta.outcome_trimmed(rid(3)).unwrap(),
        "its outcome is here"
    );
    trim(&meta);
    assert!(refused(&meta, 3));
    assert!(refused(&meta, 2), "below the mark nothing tells");
    assert!(
        !refused(&meta, 4),
        "nothing above 3 was trimmed: it never ran"
    );
}

#[test]
fn a_pinned_rid_below_the_mark_runs() {
    let meta = Meta::open_in_memory().unwrap();
    execute_mutate(&meta, &set(), Some(rid(5))).unwrap();
    floor(&meta, 9, &[(3, 3)]);
    trim(&meta);
    assert!(!refused(&meta, 3));
    assert!(refused(&meta, 5));
}

#[test]
fn the_marks_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let meta = Meta::open(dir.path()).unwrap();
        execute_mutate(&meta, &set(), Some(rid(3))).unwrap();
        floor(&meta, 9, &[]);
        trim(&meta);
    }
    let meta = Meta::open(dir.path()).unwrap();
    assert!(refused(&meta, 3));
    assert!(!refused(&meta, 4));
}

#[test]
fn a_store_from_a_commit_or_an_older_version_does_not_know() {
    let dir = tempfile::tempdir().unwrap();
    {
        let meta = Meta::open(dir.path()).unwrap();
        floor(&meta, 9, &[(8, 8)]);
        assert!(!refused(&meta, 3), "a new store knows it trimmed nothing");
        // As the older version left it.
        let mut tx = meta.db.write_tx();
        tx.remove(&meta.local, "trims");
        tx.commit().unwrap();
    }
    let old = Meta::open(dir.path()).unwrap();
    assert!(refused(&old, 4));
    assert!(!refused(&old, 8), "a pinned rid");
    assert!(!refused(&old, 10), "above the floor");

    let loaded = Meta::open_in_memory().unwrap();
    loaded.begin_bootstrap().unwrap();
    loaded.finish_bootstrap().unwrap();
    floor(&loaded, 9, &[]);
    assert!(refused(&loaded, 4));
}

#[test]
fn a_rebuilt_store_takes_over_what_the_side_does_not_know() {
    let keep = Default::default();
    let side = Meta::open_in_memory().unwrap();
    execute_mutate(&side, &set(), Some(rid(3))).unwrap();
    floor(&side, 9, &[]);
    trim(&side);
    let meta = Meta::open_in_memory().unwrap();
    meta.replace_ns_from_rebuilt(&side, &keep).unwrap();
    assert!(refused(&meta, 3));
    assert!(!refused(&meta, 4));

    side.begin_bootstrap().unwrap();
    side.finish_bootstrap().unwrap();
    meta.replace_ns_from_rebuilt(&side, &keep).unwrap();
    assert!(refused(&meta, 5));
}

#[test]
fn the_rows_a_requester_may_replay_are_named() {
    let meta = Meta::open_in_memory().unwrap();
    assert!(meta.replayable_seqs(7, 1).unwrap().is_empty());
    execute_mutate(&meta, &set(), Some(rid(2))).unwrap();
    meta.queue_replay(rid(5), &set(), &Default::default())
        .unwrap();
    assert_eq!(meta.replayable_seqs(7, 1).unwrap(), [2, 5]);
    assert!(meta.replayable_seqs(7, 2).unwrap().is_empty());
}
