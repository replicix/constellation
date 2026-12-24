//! [`Meta::changed_seq_at`]: where the last change of an entry sits in the
//! log, as a follower needs it to tell that the head commit holds all of it.

use super::{kv_set_tx, last_dirty_seq, Meta, KV_APPLIED_SEQ, KV_CHANGED_SEQ};
use crate::replay::TouchSet;
use crate::LogRecord;
use constellation_fs_core::types::{InodeKind, ROOT_INO};
use constellation_fs_core::Manifest;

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

    // At the same position and at the next one: it is another store's word for
    // the log.
    for at in [2, 3] {
        let side = Meta::open_in_memory().unwrap();
        apply(&side, 1, &[mkdir(1)]);
        side.set_applied_seq(at).unwrap();
        meta.replace_ns_from_rebuilt(&side, &Default::default())
            .unwrap();
        assert_eq!(positions(&meta), (at, at));
    }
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

/// Every namespace record, each alone in its segment, as a commit's record is
/// not (its completion travels with it): it marks a key dirty and says so. One
/// that was listed as no change would let a follower drop its marks early.
#[test]
fn every_record_that_marks_a_key_dirty_counts_as_a_change() {
    let (dir, file, link, fifo) = ((1 << 33) + 1, (1 << 33) + 2, (1 << 33) + 3, (1 << 33) + 4);
    let (parent, time_ns, uid, gid) = (dir, 2, 0, 0);
    let s = str::to_string;
    let records = [
        mkdir(1),
        LogRecord::Create {
            parent,
            name: s("f"),
            ino: file,
            mode: 0o644,
            uid,
            gid,
            time_ns,
        },
        LogRecord::Symlink {
            parent,
            name: s("s"),
            ino: link,
            target: s("f"),
            uid,
            gid,
            time_ns,
        },
        LogRecord::Mknod {
            parent,
            name: s("p"),
            ino: fifo,
            kind: InodeKind::Fifo.as_u8(),
            mode: 0o644,
            uid,
            gid,
            rdev: Default::default(),
            time_ns,
        },
        LogRecord::WriteManifest {
            ino: file,
            base_manifest: None,
            manifest: Manifest::empty(1 << 20).encode(),
            size: 0,
            time_ns: 3,
            mtime_ns: 3,
        },
        LogRecord::SnapCreate {
            id: s("s1"),
            path: s("/"),
            name: s("one"),
            root_hash: s("00"),
            created_unix_ms: 1,
        },
        LogRecord::SnapDelete {
            id: s("s1"),
            path: s("/"),
            name: s("one"),
        },
        LogRecord::SetQuota {
            max_logical_bytes: Some(1 << 40),
        },
        LogRecord::Rename {
            parent,
            name: s("f"),
            new_parent: ROOT_INO,
            new_name: s("g"),
            time_ns,
        },
        LogRecord::Exchange {
            parent: ROOT_INO,
            name: s("g"),
            new_parent: parent,
            new_name: s("s"),
            time_ns,
            ino: file,
            new_ino: link,
        },
        LogRecord::Link {
            ino: file,
            parent,
            name: s("l"),
            time_ns,
        },
        LogRecord::Setattr {
            ino: file,
            mode: Some(0o600),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 3,
        },
        LogRecord::SetXattr {
            ino: file,
            name: s("user.a"),
            value: b"1".to_vec(),
            time_ns: 4,
        },
        LogRecord::RemoveXattr {
            ino: file,
            name: s("user.a"),
            time_ns: 5,
        },
        LogRecord::Unlink {
            parent,
            name: s("l"),
            time_ns: 6,
        },
        LogRecord::Unlink {
            parent,
            name: s("s"),
            time_ns: 7,
        },
        LogRecord::Unlink {
            parent,
            name: s("p"),
            time_ns: 8,
        },
        LogRecord::Rmdir {
            parent: ROOT_INO,
            name: s("d1"),
            time_ns: 8,
        },
    ];
    let meta = Meta::open_in_memory().unwrap();
    let marked = || last_dirty_seq(&meta.db.read_tx(), &meta.local).unwrap();
    for (seq, record) in (1..).zip(records) {
        let before = marked();
        assert!(record.changes_an_entry(), "{record:?}");
        apply(&meta, seq, std::slice::from_ref(&record));
        assert!(marked() > before, "marked nothing: {record:?}");
    }
}
