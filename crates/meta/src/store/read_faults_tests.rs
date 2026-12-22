//! One failed read of each kind a decision of the store rests on, and what is
//! decided then.

use super::read_faults::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
use super::Meta;
use crate::mutate::MutateOp;
use crate::session::{JournalPos, ReadKey};
use crate::{execute_mutate, MetaError, MetaStore, Rid};
use constellation_fs_core::types::{Ino, ROOT_INO};
use fjall::Readable as _;

/// Run `call` with the next read named `what` failing.
fn with_fault<T>(what: &'static str, call: impl FnOnce() -> T) -> T {
    fail_reads_on_this_thread_for_tests(what, 0, 1);
    let got = call();
    assert_eq!(
        armed_read_faults_for_tests(what),
        0,
        "the read under test ({what}) was not met"
    );
    got
}

fn rid(seq: u64) -> Rid {
    Rid {
        node: 1,
        incarnation: 1,
        seq,
    }
}

fn truncate(ino: Ino) -> MutateOp {
    MutateOp::Setattr {
        ino,
        mode: None,
        uid: None,
        gid: None,
        size: Some(0),
        atime_ns: None,
        mtime_ns: None,
    }
}

/// `None` lets an answer leave: the row is still in the journal.
#[test]
fn an_unshipped_row_is_not_taken_as_shipped() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap();
    let pending = meta.journal_position(1);
    assert!(pending.is_some());
    assert_eq!(
        with_fault("journal position", || meta.journal_position(1)),
        pending
    );
}

/// The queue's readers that gate an op or a read block on what they cannot
/// read; a key of the op that cannot be read overlaps.
#[test]
fn an_unreadable_replay_queue_blocks() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let g = meta.create(ROOT_INO, "g", 0o644, 0, 0).unwrap().ino;
    let op = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "g".into(),
    };
    assert!(!meta.has_pending_replays());
    assert!(with_fault("replay queue count", || meta.has_pending_replays()));
    assert!(!meta.has_outstanding_speculation());
    assert!(with_fault("speculation count", || {
        meta.has_outstanding_speculation()
    }));
    meta.queue_replay(rid(1), &truncate(f), &Default::default())
        .unwrap();
    assert!(!meta.queue_overlaps_op(&op));
    assert!(with_fault("replay queue", || meta.queue_overlaps_op(&op)));
    assert!(with_fault("queue key", || meta.queue_overlaps_op(&op)));
    let keys = [ReadKey::Ino(g)];
    assert!(!meta.replay_touches(&keys));
    assert!(with_fault("replay queue", || meta.replay_touches(&keys)));
}

/// A stranded truncate is not queued without the content it cut: replayed
/// plain, it would cut what another node wrote since.
#[test]
fn a_truncate_is_not_stranded_without_its_base() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    meta.set_manifest(f, b"M", 5).unwrap();
    let rows = meta.take_journal(usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, 1).unwrap();
    meta.set_holder_epoch(1);
    execute_mutate(&meta, &truncate(f), Some(rid(1))).unwrap();
    meta.set_holder_epoch(0);
    assert!(with_fault("truncate base", || meta.strand_below_epoch(2)).is_err());
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "nothing half done"
    );
    meta.strand_below_epoch(2).unwrap();
    let queued = meta.pending_replays().unwrap();
    assert!(queued[0].truncate_base.is_some());
}

/// The applied position never goes back, and is not taken as unset.
#[test]
fn an_unreadable_applied_position_is_not_overwritten() {
    let meta = Meta::open_in_memory().unwrap();
    let at = |epoch, jseq| JournalPos { epoch, jseq };
    meta.note_applied_pos(at(3, 8)).unwrap();
    let older = with_fault("applied position", || meta.note_applied_pos(at(2, 1)));
    assert!(older.is_err());
    assert_eq!(meta.applied_pos().unwrap(), Some(at(3, 8)));
    assert!(with_fault("applied position", || meta.applied_pos()).is_err());
}

/// A hold of an acknowledged row stays while the committed set of them cannot
/// be read.
#[test]
fn an_unreadable_hold_set_releases_nothing() {
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let meta = Meta::open_in_memory().unwrap();
    meta.test_index_hold_in_dropped_tx(5, 1, "a").unwrap();
    assert!(!with_fault("read holds", || meta.reconcile_read_holds()));
    assert!(meta.member_copy_touches(&a), "released on a guess");
    assert!(meta.reconcile_read_holds());
    assert!(!meta.member_copy_touches(&a));
}

/// What a drop decided or retired is not "nothing" when it cannot be read.
#[test]
fn an_unreadable_drop_is_not_an_absent_one() {
    let meta = Meta::open_in_memory().unwrap();
    assert!(with_fault("retired row", || meta.row_retired(1, 1)).is_err());
    assert!(with_fault("drop plan", || meta.drop_plan_of(5)).is_err());
    assert!(with_fault("drop plan", || meta.drop_plan_shipped(5)).is_err());
    assert!(!meta.stream_drop_pending(3));
    assert!(with_fault("stream drops", || meta.stream_drop_pending(3)));
}

/// A store whose applied position cannot be read does not open: its session
/// would begin at nothing applied.
#[test]
fn an_open_does_not_seed_from_an_unreadable_row() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    meta.note_applied_pos(JournalPos { epoch: 3, jseq: 8 })
        .unwrap();
    drop(meta);
    for read in ["applied_seq", "applied position"] {
        assert!(
            with_fault(read, || Meta::open(dir.path())).is_err(),
            "{read}"
        );
    }
    let meta = Meta::open(dir.path()).unwrap();
    assert_eq!(
        meta.applied_pos().unwrap(),
        Some(JournalPos { epoch: 3, jseq: 8 })
    );
}

/// A spilled manifest whose body is gone is an error, not an empty manifest
/// (which a commit composed on it would make the file's content).
#[test]
fn a_missing_spilled_body_is_not_an_empty_one() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let manifest = vec![7u8; 1 << 16];
    meta.set_manifest(f, &manifest, 5).unwrap();
    assert_eq!(meta.manifest(f).unwrap(), Some(manifest));
    let mut tx = meta.db.write_tx();
    let blobs: Vec<_> = tx
        .prefix(&meta.blobs, b"")
        .map(|g| g.into_inner().unwrap().0)
        .collect();
    assert!(!blobs.is_empty(), "nothing spilled: vacuous");
    for key in blobs {
        tx.remove(&meta.blobs, key);
    }
    tx.commit().unwrap();
    assert!(meta.manifest(f).is_err());
}

/// Whether an inode is of the scratch area is never guessed; one the shared
/// namespace has no row of is looked up there.
#[test]
fn an_unreadable_scratch_mark_is_an_error() {
    let meta = Meta::open_in_memory().unwrap();
    assert!(!meta.in_scratch(ROOT_INO).unwrap());
    assert!(!meta.in_scratch(12345).unwrap());
    for read in ["is_scratch_dir", "scratch_getattr"] {
        let got = with_fault(read, || meta.in_scratch(ROOT_INO));
        assert!(matches!(got, Err(MetaError::Io(_))), "{read}: {got:?}");
    }
}
