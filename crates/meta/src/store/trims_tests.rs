//! `store::trims`: when a rid without an outcome may have run.

use super::*;
use crate::floor::FloorPins;
use crate::rid::Rid;
use crate::{execute_mutate, LogRecord, MetaStore, MutateOp, Replayable};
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

fn lock_adopted(meta: &Meta) -> std::sync::MutexGuard<'_, Vec<Rid>> {
    meta.adopted_own.lock().unwrap()
}

fn seqs(meta: &Meta, known: &mut Replayable) -> Vec<u64> {
    meta.refresh_replayable(7, 1, known).unwrap();
    let mut seqs = known.seqs.clone();
    seqs.sort_unstable();
    seqs.dedup();
    seqs
}

#[test]
fn the_rows_a_requester_may_replay_are_named() {
    let meta = Meta::open_in_memory().unwrap();
    let mut known = Replayable::default();
    assert!(seqs(&meta, &mut known).is_empty());
    execute_mutate(&meta, &set(), Some(rid(2))).unwrap();
    assert_eq!(seqs(&meta, &mut known), [2]);
    // Rows recorded since, with no segment applied: of a shadow, of the
    // queue, and of the journal.
    let shadow = [LogRecord::SetXattr {
        ino: ROOT_INO,
        name: "user.s".into(),
        value: "x".into(),
        time_ns: 1,
    }];
    let _ = meta.install_shadow(rid(3), 1, &set(), &shadow).unwrap();
    assert_eq!(seqs(&meta, &mut known), [2, 3]);
    execute_mutate(&meta, &set(), Some(rid(4))).unwrap();
    assert_eq!(seqs(&meta, &mut known), [2, 3, 4]);
    meta.queue_replay(rid(5), &set(), &Default::default())
        .unwrap();
    assert_eq!(seqs(&meta, &mut known), [2, 3, 4, 5]);
    // A row adopted from the stream, whose place is before the last read's
    // end, is named after a read that failed, too.
    lock_adopted(&meta).push(rid(1));
    crate::fail_forwarded_awaiting_log_on_this_thread_for_tests(1);
    meta.refresh_replayable(7, 1, &mut known).unwrap_err();
    assert_eq!(seqs(&meta, &mut known), [1, 2, 3, 4, 5]);
    let mut other = Replayable::default();
    meta.refresh_replayable(7, 2, &mut other).unwrap();
    assert!(other.seqs.is_empty());
}

#[test]
fn only_incarnations_from_before_the_load_are_in_doubt() {
    let dir = tempfile::tempdir().unwrap();
    let inc = |incarnation| Rid {
        incarnation,
        ..rid(4)
    };
    {
        let meta = Meta::open(dir.path()).unwrap();
        meta.begin_bootstrap().unwrap();
        meta.finish_bootstrap().unwrap();
        let fp = FloorPins {
            floor: 9,
            pins: Vec::new(),
        };
        for incarnation in 1..=3 {
            meta.journal_requester_floor(7, incarnation, &fp).unwrap();
        }
        assert!(meta.outcome_trimmed(inc(3)).unwrap(), "nothing says yet");
        meta.scope_trims([(7, 2)]).unwrap();
        // (A second listing does not widen it.)
        meta.scope_trims([(7, 3)]).unwrap();
    }
    let meta = Meta::open(dir.path()).unwrap();
    assert!(!meta.trims_unscoped());
    assert!(meta.outcome_trimmed(inc(1)).unwrap());
    assert!(meta.outcome_trimmed(inc(2)).unwrap());
    assert!(!meta.outcome_trimmed(inc(3)).unwrap(), "it began after");

    // A rebuild from a store that knows as little takes its scope over.
    let new = Meta::open_in_memory().unwrap();
    new.replace_ns_from_rebuilt(&meta, &Default::default())
        .unwrap();
    assert!(new.outcome_trimmed(inc(2)).unwrap());
    assert!(!new.outcome_trimmed(inc(3)).unwrap());
    // Loaded again, it knows nothing again.
    meta.begin_bootstrap().unwrap();
    meta.finish_bootstrap().unwrap();
    assert!(meta.trims_unscoped());
}

fn apply(meta: &Meta, seq: u64, records: &[LogRecord]) {
    meta.apply_segment(seq, 1, records, &crate::replay::TouchSet::default())
        .unwrap();
}

/// What one sequencer could not vouch for is no outcome, and nobody runs it.
#[test]
fn an_unvouched_rid_keeps_its_outcome_and_runs_nowhere() {
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, &[LogRecord::Completed { rid: rid(3) }]);
    let row = |seq| LogRecord::Unvouched { rid: rid(seq) };
    apply(&meta, 2, &[row(3), row(4)]);
    let ran = |seq| meta.completed_position(rid(seq)).unwrap().is_some();
    assert!(ran(3) && !ran(4));
    assert!(
        !meta.outcome_trimmed(rid(3)).unwrap(),
        "its outcome is here"
    );
    assert!(refused(&meta, 4) && !refused(&meta, 5));
    let side = Meta::open_in_memory().unwrap();
    side.replace_ns_from_rebuilt(&meta, &Default::default())
        .unwrap();
    assert!(refused(&side, 4) && side.unvouched_in_log(rid(4)).unwrap());
}

/// A refusal is the log's word once its row ships, and is journaled once; one
/// that went down with its tenure is not.
#[test]
fn an_unvouched_row_counts_once_the_log_has_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.journal_unvouched(rid(4)).unwrap();
    meta.journal_unvouched(rid(4)).unwrap();
    assert_eq!(meta.journal_len().unwrap(), 1);
    assert!(refused(&meta, 4) && !meta.unvouched_in_log(rid(4)).unwrap());
    trim(&meta);
    assert!(meta.unvouched_in_log(rid(4)).unwrap());

    meta.journal_unvouched(rid(5)).unwrap();
    apply(&meta, 2, &[]);
    meta.strand_below_epoch(2).unwrap();
    assert_eq!(meta.journal_len().unwrap(), 0, "setup: stranded");
    assert!(!refused(&meta, 5) && !meta.unvouched_in_log(rid(5)).unwrap());
}
