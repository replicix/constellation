//! [`Meta::changed_seq_at`]: where the last change of an entry sits in the
//! log, as a follower needs it to tell that the head commit holds all of it.

use super::{kv_set_tx, Meta, KV_APPLIED_SEQ, KV_CHANGED_SEQ};
use crate::replay::TouchSet;
use crate::LogRecord;
use constellation_fs_core::types::ROOT_INO;

fn floor(at: u64) -> LogRecord {
    LogRecord::RequesterFloor {
        node: 2,
        incarnation: 1,
        floor: at,
        pins: Vec::new(),
    }
}

fn mkdir(n: u64) -> LogRecord {
    LogRecord::Mkdir {
        parent: ROOT_INO,
        name: format!("d{n}"),
        ino: (1 << 33) + n,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }
}

fn apply(meta: &Meta, seq: u64, records: &[LogRecord]) {
    meta.apply_segment(seq, 1, records, &TouchSet::default())
        .unwrap();
}

/// `(changed, applied)`, read in one snapshot.
fn positions(meta: &Meta) -> (u64, u64) {
    let snap = meta.db.read_tx();
    (
        meta.changed_seq_at(&snap).unwrap(),
        meta.applied_seq_at(&snap).unwrap(),
    )
}

#[test]
fn only_a_segment_that_changes_no_entry_leaves_the_position_behind() {
    let meta = Meta::open_in_memory().unwrap();
    assert_eq!(positions(&meta), (0, 0));
    apply(&meta, 1, &[mkdir(1)]);
    assert_eq!(positions(&meta), (1, 1));
    apply(&meta, 2, &[floor(5)]);
    apply(&meta, 3, &[floor(6), floor(7)]);
    assert_eq!(positions(&meta), (1, 3));
    apply(&meta, 4, &[floor(8), mkdir(2)]);
    assert_eq!(positions(&meta), (4, 4));
    apply(&meta, 5, &[floor(9)]);
    assert_eq!(positions(&meta), (4, 5));
}

#[test]
fn a_position_moved_without_the_records_counts_as_a_change() {
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, &[mkdir(1)]);
    apply(&meta, 2, &[floor(5)]);
    assert_eq!(positions(&meta), (1, 2));

    // A segment that is stepped over, a ship of this node's own rows, and a
    // gap in what was applied.
    meta.set_applied_seq(3).unwrap();
    assert_eq!(positions(&meta), (3, 3));
    apply(&meta, 4, &[floor(6)]);
    assert_eq!(positions(&meta), (3, 4));
    meta.ack_journal_rows_at(&[], 5).unwrap();
    assert_eq!(positions(&meta), (5, 5));
    apply(&meta, 6, &[floor(7)]);
    assert_eq!(positions(&meta), (5, 6));
    apply(&meta, 8, &[floor(8)]);
    assert_eq!(positions(&meta), (8, 8), "7 is not known");
}

/// A writer that knows nothing of the row (an earlier program started again
/// on this store) moves the applied position alone: the row is void.
#[test]
fn a_row_noted_at_another_applied_position_is_void() {
    let meta = Meta::open_in_memory().unwrap();
    apply(&meta, 1, &[mkdir(1)]);
    apply(&meta, 2, &[floor(5)]);
    let mut tx = meta.db.write_tx();
    kv_set_tx(&mut tx, &meta.local, KV_APPLIED_SEQ, "3");
    tx.commit().unwrap();
    assert_eq!(meta.kv_get(KV_CHANGED_SEQ).unwrap().as_deref(), Some("1:2"));
    assert_eq!(positions(&meta), (3, 3));
    apply(&meta, 4, &[floor(6)]);
    assert_eq!(positions(&meta), (3, 4), "not the void row's position");
}

#[test]
fn the_position_survives_a_restart_and_not_a_rebuild() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    {
        let meta = Meta::open(&path).unwrap();
        apply(&meta, 1, &[mkdir(1)]);
        apply(&meta, 2, &[floor(5)]);
    }
    let meta = Meta::open(&path).unwrap();
    assert_eq!(positions(&meta), (1, 2));

    // Even at the same position: it is another store's word for the log.
    let side = Meta::open_in_memory().unwrap();
    apply(&side, 1, &[mkdir(1)]);
    side.set_applied_seq(2).unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(positions(&meta), (2, 2));
}

/// What `false` promises: the apply marks no key dirty.
#[test]
fn a_record_that_changes_no_entry_marks_nothing_dirty() {
    let meta = Meta::open_in_memory().unwrap();
    // (A new store has its root directory marked.)
    let marks = |meta: &Meta| meta.dirty_snapshot(&meta.db.read_tx()).unwrap();
    let before = marks(&meta);
    let record = floor(5);
    assert!(!record.changes_an_entry());
    apply(&meta, 1, &[record]);
    assert_eq!(meta.requester_floor(2, 1).unwrap().unwrap().floor, 5);
    assert_eq!(marks(&meta), before);
    assert!(mkdir(1).changes_an_entry());
    apply(&meta, 2, &[mkdir(1)]);
    assert!(marks(&meta).len() > before.len());
}
