//! One failed read of each kind a decision of the store rests on, and what is
//! decided then.

use super::read_faults::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
use super::store_fault::FaultRow;
use super::{backup::BackupTx, kv_set_tx, Meta};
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
    let row = BackupTx {
        first: 1,
        last: 1,
        records: Vec::new(),
        origin: (0, 0),
    };
    assert!(with_fault("retired row", || meta.row_dropped(1, &row)).is_err());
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

/// What a truncate cut is there to queue it with, although a later commit
/// replaced it: a before-image's body stays in the store, which removes none,
/// so one row cannot keep a whole deposition from being rolled back.
#[test]
fn a_truncates_replaced_base_can_still_be_read() {
    let meta = Meta::open_in_memory().unwrap();
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let base = vec![7u8; 1 << 16];
    meta.set_manifest(f, &base, 5).unwrap();
    let rows = meta.take_journal(usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(s, _)| *s).collect();
    meta.ack_journal_rows_at(&seqs, 1).unwrap();
    meta.set_holder_epoch(1);
    execute_mutate(&meta, &truncate(f), Some(rid(1))).unwrap();
    meta.set_manifest(f, &vec![8u8; 1 << 16], 5).unwrap();
    meta.unlink(ROOT_INO, "f").unwrap();
    meta.set_holder_epoch(0);
    meta.strand_below_epoch(2).unwrap();
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued[0].truncate_base.as_deref(), Some(&base[..]));
}

/// A store on the protocol clock `clock` (ms).
fn clocked(dir: &std::path::Path, clock: &std::sync::Arc<std::sync::atomic::AtomicI64>) -> Meta {
    let meta = Meta::open(dir).unwrap();
    let clock = clock.clone();
    meta.locks().set_clock(std::sync::Arc::new(move || {
        constellation_types::clock::Now::same(clock.load(std::sync::atomic::Ordering::Relaxed))
    }));
    meta
}

/// A row whose readers all hold does not stay unreadable unseen: it is
/// counted from the first failure, and past the bound it is a store fault
/// that the next open checks again.
#[test]
fn a_row_that_stays_unreadable_stops_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let clock = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(1_000));
    let pass = |ms| clock.fetch_add(ms, std::sync::atomic::Ordering::Relaxed);
    let row = FaultRow::Outcome { rid: rid(1) };
    let write = |meta: &Meta, value: Option<&[u8]>| {
        let mut tx = meta.db.write_tx();
        match value {
            Some(v) => meta.completed.put(&mut tx, rid(1), v.to_vec()),
            None => meta.completed.drop_row(&mut tx, rid(1)),
        }
        tx.commit().unwrap();
        meta.sync().unwrap();
    };
    let meta = clocked(dir.path(), &clock);
    meta.panic_on_store_fault_for_tests();
    let read = |meta: &Meta| meta.held_read(|| row.clone(), meta.completed_outcome(rid(1)));
    // Failures far apart, the row readable in between: no fault.
    for _ in 0..2 {
        assert!(with_fault("completed_outcome", || read(&meta)).is_err());
        pass(10_000);
    }
    // One that ended with a good read does not count for the next.
    assert!(with_fault("completed_outcome", || read(&meta)).is_err());
    assert!(read(&meta).is_ok());
    pass(10_000);
    assert!(!meta.store_fenced());
    assert_eq!(meta.read_fault_stats().errors, 3);
    // Undecodable, and it stays so.
    write(&meta, Some(b"?"));
    assert!(read(&meta).is_err());
    assert!(read(&meta).is_err(), "inside the bound");
    pass(10_000);
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| read(&meta)));
    assert!(stopped.is_err(), "held for ever");
    assert!(meta.store_fenced());
    drop(meta);
    let refused = Meta::open(dir.path()).err().map(|e| e.to_string());
    assert!(refused.is_some_and(|e| e.contains("the outcome of")));
    // Repaired: the open reads it again and goes on.
    let record = dir.path().join(super::store_fault::FAULT_FILE);
    let kept = std::fs::read(&record).unwrap();
    std::fs::remove_file(&record).unwrap();
    let meta = Meta::open(dir.path()).unwrap();
    write(&meta, None);
    drop(meta);
    std::fs::write(&record, kept).unwrap();
    Meta::open(dir.path()).unwrap();
}

/// Every row a fault can name is one the open can read again.
#[test]
fn the_open_can_repeat_every_named_read() {
    let meta = Meta::open_in_memory().unwrap();
    for row in [
        FaultRow::Outcome { rid: rid(1) },
        FaultRow::Journal,
        FaultRow::StreamIndex { gen: 1 },
        FaultRow::Generations,
        FaultRow::MemberCopies,
        FaultRow::ReplayQueue,
        FaultRow::Speculation,
        FaultRow::DropPlans,
        FaultRow::InboxAck { epoch: 1, node: 2 },
        FaultRow::PendingUploads,
    ] {
        assert!(meta.probe(&row).is_ok(), "{row}");
        let json = serde_json::to_string(&row).unwrap();
        assert_eq!(serde_json::from_str::<FaultRow>(&json).unwrap(), row);
    }
}

/// A value that is there but does not decode is not an unset one.
#[test]
fn an_undecodable_value_is_not_an_unset_one() {
    use replicix_chunkfmt::ChunkHash;
    let meta = Meta::open_in_memory().unwrap();
    let set = |key: &str, value: &str| {
        let mut tx = meta.db.write_tx();
        kv_set_tx(&mut tx, &meta.local, key, value);
        tx.commit().unwrap();
    };
    set(&super::local::deleg_idx_key(7), "seven");
    set(&super::local::deleg_log_idx_key(7), "seven");
    set(&super::local::deleg_void_cut_key(7), "seven");
    assert!(meta.delegate_idx(7).is_err());
    assert!(meta.log_stream_idx(7).is_err());
    assert!(meta.void_cut(7).is_err());
    set("member_extent:1:3", "?");
    let seq3 = format!("member_extent:1:{:020}", 3);
    set(&seq3, "?");
    assert!(meta.log_names_seq(1, 3).is_err());
    let f = meta.create(ROOT_INO, "f", 0o644, 0, 0).unwrap().ino;
    let hash = ChunkHash([9; 32]);
    meta.enroll_remote_chunks(f, &[hash], 2).unwrap();
    assert!(meta.remote_chunk(&hash, f).unwrap().is_some());
    let uploaders = || super::remote::remote_uploaders_tx(&meta.db.read_tx(), &meta);
    assert_eq!(uploaders().unwrap()[&f], [2].into());
    meta.damage_remote_mark_for_tests(&hash, f);
    assert!(meta.remote_chunk(&hash, f).is_err());
    assert!(uploaders().is_err());
    let mut tx = meta.db.write_tx();
    meta.completed.put(&mut tx, rid(4), b"?".to_vec());
    tx.commit().unwrap();
    assert!(meta.outcome_from_log(rid(4)).is_err());
    // A decoder's: unset, empty, a value, and one it cannot read.
    let number = |v: &str| v.parse::<u64>().ok();
    assert_eq!(meta.must_kv_decode("k", number), None);
    set("k", "");
    assert_eq!(meta.must_kv_decode("k", number), None);
    set("k", "5");
    assert_eq!(meta.must_kv_decode("k", number), Some(5));
    set("k", "five");
    meta.panic_on_store_fault_for_tests();
    let stopped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        meta.must_kv_decode("k", number)
    }));
    assert!(stopped.is_err());
}

/// A rebuild that replaced the namespace seeds the session from it, whatever
/// one read says: failed there, it would be tried again as if nothing had been
/// replaced, over a session that knows the old generations.
#[test]
fn a_rebuild_seeds_its_session_past_a_failed_read() {
    let meta = Meta::open_in_memory().unwrap();
    let side = Meta::open_in_memory().unwrap();
    let dir = side.mkdir(ROOT_INO, "a", 0o755, 0, 0).unwrap().ino;
    let grant = [crate::LogRecord::DelegateNode {
        node: 3,
        gen: 7,
        dirs: vec![crate::SubtreeGrant {
            dir,
            kind: crate::SubtreeKind::Placed,
        }],
    }];
    side.apply_segment(1, 1, &grant, &Default::default())
        .unwrap();
    with_fault("generation seed", || {
        meta.replace_ns_from_rebuilt(&side, &Default::default())
    })
    .unwrap();
    assert!(meta.delegation_table().has_gen(7));
}
