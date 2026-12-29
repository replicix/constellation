//! Plan 43 C1-4: nothing committed is re-executed — member copies, the tail
//! identity, and the committed requester/subscriber entries that survive a
//! takeover (the store half; the core's half is in `authority`).

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    execute_mutate, BackupTx, FloorPins, GroupOn, JournalPos, LogRecord, MemberTx, Meta, MetaStore,
    MutateOp, PendingClass, Position, ReadKey, Rid, RowCommit, TouchSet,
};

const HOLDER: u64 = 1;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 2,
        incarnation: 1,
        seq,
    }
}

fn ino(n: u64) -> u64 {
    (HOLDER << 40) | n
}

fn create(name: &str, ino: u64, t: i64) -> LogRecord {
    LogRecord::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: t,
    }
}

fn create_op(name: &str, ino: u64) -> MutateOp {
    MutateOp::Create {
        parent: ROOT_INO,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

fn completed(r: Rid) -> LogRecord {
    LogRecord::Completed { rid: r }
}

fn raw_ns(meta: &Meta) -> Vec<(Vec<u8>, Vec<u8>)> {
    meta.read_consistent(|snap| meta.ns_dump_at(snap)).unwrap()
}

fn shipped(seq: u64) -> Position {
    Position {
        seq,
        ..Position::ZERO
    }
}

/// Run `create name` as the holder at epoch 1 under `class`, rid `seq`.
fn holder_create(meta: &Meta, class: RowCommit, name: &str, n: u64, seq: u64) {
    let _c = PendingClass::set(class);
    execute_mutate(meta, &create_op(name, ino(n)), Some(rid(seq))).unwrap();
}

fn apply_rows(meta: &Meta, seq: u64, epoch: u64, through: u64, rows: &[u64], recs: &[LogRecord]) {
    meta.apply_segment_rows(seq, epoch, through, rows, &[], recs, &TouchSet::default())
        .unwrap();
}

fn mtx(first: u64, last: u64, class: RowCommit, records: Vec<LogRecord>) -> MemberTx {
    MemberTx {
        tx: BackupTx {
            first,
            last,
            records,
            origin: (0, 0),
        },
        class,
        rid: None,
        op: None,
        lock_tag: Default::default(),
    }
}

// ------------------------------------------------ a deposed group tenure

/// A deposed holder's gated rows are rolled back and kept as the member copy
/// of their epoch; only its lone rows are queued for replay.
#[test]
fn strand_below_epoch_moves_gated_rows_to_the_member_copy() {
    let meta = Meta::open_in_memory().unwrap();
    let before = raw_ns(&meta);
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    holder_create(&meta, RowCommit::LONE, "b", 2, 2);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.member_copied, 1);
    assert_eq!(stranded.locals, 1);
    assert_eq!(raw_ns(&meta), before, "both rolled back");
    assert_eq!(meta.journal_len().unwrap(), 0);
    let queued = meta.pending_replays().unwrap();
    assert_eq!(
        queued.iter().map(|q| q.rid).collect::<Vec<_>>(),
        vec![rid(2)],
        "only the lone row is replayed"
    );
    let (info, rows) = meta.member_copy_rows(1).unwrap().expect("a member copy");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].class, RowCommit::ROOT_GROUP);
    assert_eq!(rows[0].rid, Some(rid(1)));
    assert!(rows[0].op.is_some());
    // (A recovery's strand holds reads of it, as a segment's does.)
    assert!(meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "a".into())]));
    assert_eq!(info.through, rows[0].tx.last);
    assert!(meta.member_copy_carries(rid(1)).unwrap());
    assert!(!meta.member_copy_carries(rid(2)).unwrap());
    assert_eq!(
        meta.completed_position(rid(1)).unwrap(),
        None,
        "this node no longer claims to have executed it"
    );
}

/// The ungated rows keep today's behaviour: queued for replay by rid.
#[test]
fn an_ungated_row_is_still_queued() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ARCHIVE, "a", 1, 1);
    holder_create(&meta, RowCommit::FINAL, "b", 2, 2);
    meta.set_holder_epoch(0);
    // (An Archive row is gated by Q12 but a never-acknowledged one: it goes
    // to the member copy and is dropped at the next marker.)
    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.member_copied, 1);
    assert_eq!(stranded.locals, 1);
    assert_eq!(
        meta.pending_replays()
            .unwrap()
            .iter()
            .map(|q| q.rid)
            .collect::<Vec<_>>(),
        vec![rid(2)]
    );
}

/// `long-delegated-late-answers` seed 5839 (lease-read knob, main before
/// 9fe5531b): a deposed root's committed own row, stranded by the
/// successor's first segment, moves to the member copy and leaves the
/// namespace until the successor's re-ship lands. Meanwhile a delegate's
/// row that this root appended after it (a marker written after the data)
/// stays visible, and a reader of the data saw it vanish: no queued replay
/// touched its keys, so the session wait did not hold the read. A member
/// copy row the namespace lacks holds reads of its keys, as a queued
/// replay does, until the log carries it.
#[test]
fn a_committed_row_moved_to_the_member_copy_holds_its_readers() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
    meta.set_holder_epoch(0);
    let key = [ReadKey::Dentry(ROOT_INO, "data".into())];
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_some());
    // The successor's first segment (epoch 2, an unrelated row).
    let other = vec![create("b", ino(2), 11), completed(rid(2))];
    apply_rows(&meta, 1, 2, 2, &[1, 2], &other);
    assert!(
        meta.lookup(ROOT_INO, "data").unwrap().is_none(),
        "rolled back"
    );
    assert!(meta.member_copy_carries(rid(1)).unwrap());
    assert!(meta.pending_replays().unwrap().is_empty(), "not queued");
    assert!(
        meta.member_copy_touches(&key),
        "a read of the rolled-back committed row must wait for its re-ship"
    );
    assert!(!meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "unrelated".into())]));
    // The successor re-ships the row with its identity: visible again, and
    // nothing holds the read any more.
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("data", ino(1), 10),
        completed(rid(1)),
    ];
    apply_rows(&meta, 2, 2, 5, &[3, 4, 5], &reship);
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_some());
    assert!(
        !meta.member_copy_carries(rid(1)).unwrap(),
        "retired by the re-ship"
    );
    assert!(!meta.member_copy_touches(&key));
}

/// A deposed root's recovery (`Core::recover_deposed`) strands before the
/// successor's first segment arrives: its committed own row goes to the
/// member copy by `strand_below_epoch`, and a delegate's row it appended
/// after it stays applied (the journal is not empty), so the recovery
/// rebuilds from the log, serving reads meanwhile. Reads of the row's keys
/// wait for the re-ship, as after a segment's strand.
#[test]
fn a_recovery_strand_holds_its_readers_until_the_reship() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
    meta.set_holder_epoch(0);
    let key = [ReadKey::Dentry(ROOT_INO, "data".into())];
    assert_eq!(meta.strand_below_epoch(2).unwrap().member_copied, 1);
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_none());
    assert!(meta.pending_replays().unwrap().is_empty(), "not queued");
    assert!(
        meta.member_copy_touches(&key),
        "a read of the rolled-back committed row must wait for its re-ship"
    );
    // The successor's first segment strands nothing more; still held.
    let other = vec![create("b", ino(2), 11), completed(rid(2))];
    apply_rows(&meta, 1, 2, 2, &[1, 2], &other);
    assert!(meta.member_copy_touches(&key));
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("data", ino(1), 10),
        completed(rid(1)),
    ];
    apply_rows(&meta, 2, 2, 5, &[3, 4, 5], &reship);
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_some());
    assert!(!meta.member_copy_carries(rid(1)).unwrap());
    assert!(!meta.member_copy_touches(&key), "released by the re-ship");
}

/// ADR-57 (H2): the hold is persisted with the strand that took the row out
/// of the served state, so a restart inside the re-ship window keeps it. Both
/// kinds: a gated own row (member copy of its epoch) and a delegate row the
/// deposed root appended (member copy of its generation).
#[test]
fn a_hold_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let own = [ReadKey::Dentry(ROOT_INO, "data".into())];
    let other = [ReadKey::Dentry(ROOT_INO, "z".into())];
    {
        let meta = Meta::open(&db).unwrap();
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
        meta.apply_delegate_tx(
            &[create("a", ino(2), 11), completed(rid(2))],
            Some(rid(2)),
            5,
            1,
            Position::ZERO,
        )
        .unwrap();
        let stranded = meta.strand_deposed(2).unwrap();
        assert_eq!(stranded.member_copied, 1);
        assert_eq!(stranded.deleg_member_copied, 1);
        assert!(meta.member_copy_touches(&a));
        assert!(meta.member_copy_touches(&own));
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(
        meta.member_copy_touches(&a),
        "the delegate row's hold is loaded at open"
    );
    assert!(
        meta.member_copy_touches(&own),
        "the gated own row's hold is loaded at open"
    );
    assert!(!meta.member_copy_touches(&other));
    // The re-ship of the own row releases its hold, only its own.
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("data", ino(1), 10),
        completed(rid(1)),
    ];
    apply_rows(&meta, 1, 2, 3, &[1, 2, 3], &reship);
    assert!(!meta.member_copy_touches(&own));
    assert!(meta.member_copy_touches(&a));
    meta.deleg_backup_clear(5).unwrap();
    assert!(!meta.member_copy_touches(&a));
    meta.close().unwrap();
    drop(meta);
    let meta = Meta::open(&db).unwrap();
    assert!(
        !meta.member_copy_touches(&a) && !meta.member_copy_touches(&own),
        "a release is persisted too"
    );
}

/// A deposed root's append of a delegate's row `a` (gen 5, idx 1, rid 2), held.
fn deposed_with_a_delegate_row(meta: &Meta) {
    meta.set_holder_epoch(1);
    meta.apply_delegate_tx(
        &[create("a", ino(2), 11), completed(rid(2))],
        Some(rid(2)),
        5,
        1,
        Position::ZERO,
    )
    .unwrap();
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(stranded.deleg_member_copied, 1);
}

/// ADR-57 review MUST-1: the segment that ends a generation releases the
/// holds of its rows in its own transaction. Without `deleg_backup_clear`
/// (which runs after the commit, best effort: a crash or an error between
/// left the holds for good) the hold is gone, and stays gone across a
/// restart.
#[test]
fn the_segment_that_ends_a_generation_releases_its_holds_itself() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    {
        let meta = Meta::open(&db).unwrap();
        deposed_with_a_delegate_row(&meta);
        assert!(meta.member_copy_touches(&a));
        // The end, cut below the held row: it never returns.
        apply_rows(
            &meta,
            1,
            2,
            1,
            &[1],
            &[LogRecord::DelegateNodeEnded {
                node: 2,
                gen: 5,
                through: 0,
            }],
        );
        assert!(
            !meta.member_copy_touches(&a),
            "released with the end, not by a later best-effort clear"
        );
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(!meta.member_copy_touches(&a), "and persisted so");
    assert!(meta.read_holds().is_empty());
}

/// ADR-57 review MUST-1: a rebuild whose log ended the generation (the side
/// replica carries the end) releases the holds its reset set on the
/// generation's rows.
#[test]
fn a_rebuild_whose_log_ended_the_generation_releases_its_holds() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    meta.set_holder_epoch(0);
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let side = Meta::open_in_memory().unwrap();
    apply_rows(
        &side,
        1,
        2,
        1,
        &[1],
        &[LogRecord::DelegateNodeEnded {
            node: 2,
            gen: 5,
            through: 0,
        }],
    );
    // (The rebuild strands nothing more of it: the row left the journal.)
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(!meta.member_copy_touches(&a));
}

/// ADR-57 review MUST-1: a hold of a generation that has a persisted end
/// (left by an older crash between the end and the release) is dropped when
/// the holds are loaded at open, and a row of an ended generation is not
/// held to begin with.
#[test]
fn a_hold_of_an_ended_generation_is_never_loaded_nor_set() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    {
        let meta = Meta::open(&db).unwrap();
        deposed_with_a_delegate_row(&meta);
        assert!(meta.member_copy_touches(&a));
        // The end landed, its release did not.
        meta.kv_set("deleg_void_cut:5", "0").unwrap();
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(!meta.member_copy_touches(&a), "not loaded");
    assert!(meta.read_holds().is_empty());
    // A strand after the end holds nothing of it either.
    let meta = Meta::open_in_memory().unwrap();
    meta.kv_set("deleg_void_cut:5", "0").unwrap();
    deposed_with_a_delegate_row(&meta);
    assert!(!meta.member_copy_touches(&a), "not set");
}

/// ADR-57 review SHOULD-1: a delegate's row this root appended that never
/// returns under its `(gen, idx)` (the delegate re-executed it by rid under
/// another identity) is released when the log carries its rid.
#[test]
fn a_held_delegate_row_is_released_when_the_log_carries_its_rid() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    assert!(meta.member_copy_touches(&a));
    // Another row of the log: still held.
    apply_rows(
        &meta,
        1,
        2,
        1,
        &[1],
        &[create("b", ino(3), 12), completed(rid(3))],
    );
    assert!(meta.member_copy_touches(&a));
    // The rid under another origin ((0, 0): no generation index reaches it).
    apply_rows(
        &meta,
        2,
        2,
        2,
        &[2],
        &[create("a", ino(2), 11), completed(rid(2))],
    );
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(!meta.member_copy_touches(&a), "released by the rid");
}

/// ADR-57 (`locks-unlinked-delegated-dcrash-pause` seeds 651, 1439, 1687,
/// 1897): an own gated row whose client retried by rid, so that the log
/// carries the rid under another identity (no tail names the copy), is
/// released when the log carries the rid, and a row stranded after the log
/// carried it is not held at all.
#[test]
fn a_held_own_row_is_released_when_the_log_carries_its_rid() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
    meta.set_holder_epoch(0);
    assert_eq!(meta.strand_below_epoch(2).unwrap().member_copied, 1);
    let key = [ReadKey::Dentry(ROOT_INO, "data".into())];
    assert!(meta.member_copy_touches(&key));
    // The retry executed at the new holder: the rid is in the log, under
    // another identity (no `TailOf`).
    apply_rows(
        &meta,
        1,
        2,
        2,
        &[1, 2],
        &[create("data", ino(9), 20), completed(rid(1))],
    );
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_some());
    assert!(!meta.member_copy_touches(&key), "released by the rid");
}

/// ADR-57 round-2 MUST-1: the lazy reap of holds whose row is back
/// (`completed[rid]` is there) must not take a hold whose strand has not
/// committed. The strand indexes its hold and removes `completed[rid]` in one
/// transaction; a reader that runs meanwhile sees the committed snapshot,
/// where the row looks back; the reap that follows blocks on the writer until
/// the strand commits, and (before the fix) removed the hold the strand had
/// just committed, with the row rolled back and nothing left to hold its
/// readers. Fails before: the hold is gone after the commit.
#[test]
fn the_reap_does_not_take_a_hold_whose_strand_is_in_flight() {
    use std::sync::mpsc;
    use std::time::Duration;
    let meta = Meta::open_in_memory().unwrap();
    let (sig, seen) = mpsc::channel::<()>();
    let sig = std::sync::Mutex::new(sig);
    meta.set_reap_hook(Box::new(move || {
        let _ = sig.lock().unwrap().send(());
    }));
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    std::thread::scope(|scope| {
        let mut reader = None;
        meta.test_strand_hold_while(5, 1, "a", rid(9), || {
            reader = Some(scope.spawn(|| {
                // The strand's hold is indexed, its transaction open.
                assert!(
                    meta.member_copy_touches(&a),
                    "an uncommitted hold is held, not back"
                );
                meta.reap_completed_holds_for_tests();
            }));
            // Where the bug is, the reap has chosen its victim by now and
            // waits for the writer; where it is fixed it never gets there.
            let _ = seen.recv_timeout(Duration::from_millis(800));
        })
        .unwrap();
        reader.unwrap().join().unwrap();
    });
    assert!(
        meta.member_copy_touches(&a),
        "the committed hold survived the reap"
    );
    assert_eq!(meta.read_holds(), vec![(5, 1)]);
    assert!(!meta.reconcile_read_holds(), "its key is committed");
}

/// ADR-57 review SHOULD-3: a hold indexed in memory by a transaction that
/// was dropped has no key behind it and no staged release; the thread's next
/// flush, and a reconcile, take it out of the index.
#[test]
fn a_hold_of_a_dropped_transaction_does_not_stay() {
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let meta = Meta::open_in_memory().unwrap();
    meta.test_index_hold_in_dropped_tx(5, 1, "a").unwrap();
    assert!(meta.member_copy_touches(&a), "indexed before the commit");
    assert!(meta.reconcile_read_holds());
    assert!(!meta.member_copy_touches(&a), "reconciled");
    // The thread's next flush does the same.
    meta.test_index_hold_in_dropped_tx(5, 1, "a").unwrap();
    meta.flush_held_releases_for_tests();
    assert!(!meta.member_copy_touches(&a), "flushed");
    // A committed hold stays through both.
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    let a_key = [ReadKey::Dentry(ROOT_INO, "a".into())];
    assert!(!meta.reconcile_read_holds());
    meta.flush_held_releases_for_tests();
    assert!(meta.member_copy_touches(&a_key));
}

/// ADR-57 review SHOULD-4: a hold indexed after a read took the hold epoch
/// (and passed its wait) is a race the read re-checks; one indexed before,
/// or on other keys, is not.
#[test]
fn a_read_that_waited_before_a_hold_was_indexed_sees_the_race() {
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let z = [ReadKey::Dentry(ROOT_INO, "z".into())];
    let meta = Meta::open_in_memory().unwrap();
    let e = meta.hold_epoch();
    assert!(!meta.hold_raced(e, &a));
    deposed_with_a_delegate_row(&meta);
    assert!(meta.hold_raced(e, &a), "a hold of its keys came in");
    assert!(!meta.hold_raced(e, &z), "other keys: no race");
    assert!(
        !meta.hold_raced(meta.hold_epoch(), &a),
        "taken after: held, not raced"
    );
}

/// ADR-57 review SHOULD-6: a lock grant's floor wait (`session_wait_floor`)
/// does not run the hold phase: it returns at once over a held key, where
/// the read itself waits the span out and is refused.
#[test]
fn a_floor_wait_does_not_wait_for_a_hold() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    meta.set_read_hold_span(std::time::Duration::from_millis(300));
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let t = std::time::Instant::now();
    let budget = std::time::Duration::from_secs(2);
    let w = meta.session_wait_floor(&a, &Position::ZERO, budget, &|| false);
    assert!(
        !matches!(
            w,
            constellation_meta::SessionWait::Unserved(_)
                | constellation_meta::SessionWait::Interrupted(_)
        ),
        "{w:?}"
    );
    assert!(t.elapsed() < std::time::Duration::from_millis(150));
    assert!(matches!(
        meta.session_wait_at(&a, &Position::ZERO),
        constellation_meta::SessionWait::Unserved(_)
    ));
}

/// ADR-57 review SHOULD-7: a read waiting for a held row ends with its
/// caller's interrupt, long before the read hold span.
#[test]
fn a_held_read_ends_with_the_callers_interrupt() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    meta.set_read_hold_span(std::time::Duration::from_secs(60));
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    let cancelled = std::sync::atomic::AtomicBool::new(false);
    let t = std::time::Instant::now();
    let w = std::thread::scope(|sc| {
        sc.spawn(|| {
            std::thread::sleep(std::time::Duration::from_millis(100));
            cancelled.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        meta.session_wait_cancellable(&a, &Position::ZERO, &|| {
            cancelled.load(std::sync::atomic::Ordering::SeqCst)
        })
    });
    assert!(
        matches!(w, constellation_meta::SessionWait::Interrupted(_)),
        "{w:?}"
    );
    assert!(t.elapsed() < std::time::Duration::from_secs(5));
    assert!(meta.member_copy_touches(&a), "the hold stays");
}

/// ADR-57: a row that never leaves the member copy (a leak) does not let a
/// read of its keys through: after the read hold span the read is refused
/// (`Unserved`, the engine's `EIO`), never answered without the row, whatever
/// the session budget (a budget of 0 included); the hold stays until the
/// row is released, and an unrelated key answers at once.
#[test]
fn a_held_read_is_refused_after_the_span_never_answered() {
    use constellation_meta::{Admission, SessionWait};
    use std::time::Duration;
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
    meta.set_holder_epoch(0);
    let key = [ReadKey::Dentry(ROOT_INO, "data".into())];
    let dir = [ReadKey::Dir(ROOT_INO)];
    let other = [ReadKey::Dentry(ROOT_INO, "z".into())];
    apply_rows(
        &meta,
        1,
        2,
        2,
        &[1, 2],
        &[create("b", ino(2), 11), completed(rid(2))],
    );
    assert!(meta.member_copy_carries(rid(1)).unwrap());
    meta.set_read_hold_span(Duration::from_millis(60));
    assert_eq!(meta.read_admission(&key), Admission::Held);
    assert_eq!(
        meta.read_admission(&dir),
        Admission::Held,
        "its parent's listing too"
    );
    assert_eq!(meta.read_admission(&other), Admission::Ready);
    assert!(matches!(
        meta.session_wait(&other),
        SessionWait::Fast | SessionWait::Covered
    ));
    for budget_ms in [2_000, 0] {
        meta.session().set_budget_ms(budget_ms);
        let t = std::time::Instant::now();
        match meta.session_wait(&key) {
            SessionWait::Unserved(d) => assert!(d >= Duration::from_millis(60), "{d:?}"),
            other => panic!("budget {budget_ms}: a held read was answered: {other:?}"),
        }
        assert!(t.elapsed() >= Duration::from_millis(60));
    }
    let stats = meta.read_hold_stats();
    assert_eq!((stats.holds, stats.refused), (1, 2), "{stats:?}");
    // Still held: the cap that used to let it through is gone.
    assert_eq!(meta.read_admission(&key), Admission::Held);
    assert!(meta.member_copy_carries(rid(1)).unwrap());
    // The re-ship releases it, and a waiting read is let go meanwhile.
    meta.set_read_hold_span(Duration::from_secs(30));
    meta.session().set_budget_ms(2_000);
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| meta.session_wait(&key));
        std::thread::sleep(Duration::from_millis(100));
        let reship = vec![
            LogRecord::TailOf {
                epoch: 1,
                jseq: 1,
                last: 1,
            },
            create("data", ino(1), 10),
            completed(rid(1)),
        ];
        apply_rows(&meta, 2, 2, 5, &[3, 4, 5], &reship);
        let waited = waiter.join().unwrap();
        assert!(
            matches!(
                waited,
                SessionWait::Waited(_) | SessionWait::Fast | SessionWait::Covered
            ),
            "{waited:?}"
        );
    });
    assert_eq!(meta.read_admission(&key), Admission::Ready);
}

/// The successor's copy of the rows it re-ships (`member_copy_put`, after it
/// applied them) and a claimant's seal snapshot are in its namespace: no
/// read of their keys waits.
#[test]
fn a_row_the_namespace_already_has_does_not_hold_its_readers() {
    let meta = Meta::open_in_memory().unwrap();
    // The successor journaled the re-shipped row itself: its outcome is at
    // the journal's own seq, not the log's (position 0), so a copy is kept.
    holder_create(&meta, RowCommit::ROOT_GROUP, "data", 1, 1);
    assert!(meta.lookup(ROOT_INO, "data").unwrap().is_some());
    assert!(!meta.outcome_from_log(rid(1)).unwrap());
    let r = create("data", ino(1), 10);
    let row = mtx(1, 2, RowCommit::ROOT_GROUP, vec![r, completed(rid(1))]);
    meta.member_copy_put_rows(1, 1, &[row]).unwrap();
    assert!(meta.member_copy_carries(rid(1)).unwrap());
    assert!(!meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "data".into())]));
    assert!(!meta.member_copy_touches(&[ReadKey::Dir(ROOT_INO)]));
}

// ------------------------------------- committed requester/subscriber entries

/// A committed shadow is not stranded by a later epoch's segment; the
/// successor's segment that completes its rid retires it.
#[test]
fn a_committed_shadow_survives_a_takeover_and_retires_by_the_re_ship() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow_committed(
            rid(1),
            1,
            0,
            &create_op("a", ino(1)),
            &Default::default(),
            &recs,
            true
        )
        .unwrap()
        .installed());
    // Another node's row of epoch 2 arrives (the marker and an unrelated
    // transaction): the shadow stays.
    let other = vec![create("b", ino(2), 11), completed(rid(2))];
    apply_rows(&meta, 1, 2, 2, &[1, 2], &other);
    assert!(meta.has_outstanding_speculation(), "not stranded");
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    // The successor re-ships the row (with its identity): retired.
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("a", ino(1), 10),
        completed(rid(1)),
    ];
    apply_rows(&meta, 2, 2, 5, &[3, 4, 5], &reship);
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.pending_replays().unwrap().is_empty());
    assert_eq!(meta.speculation_counts().unwrap().outstanding, 0);
}

/// The same shadow installed as uncommitted strands as before.
#[test]
fn an_uncommitted_shadow_still_strands_at_a_later_epoch() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow(rid(1), 1, &create_op("a", ino(1)), &recs)
        .unwrap()
        .installed());
    let other = vec![create("b", ino(2), 11), completed(rid(2))];
    apply_rows(&meta, 1, 2, 2, &[1, 2], &other);
    assert_eq!(meta.pending_replays().unwrap().len(), 1);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
}

/// A committed streamed transaction retires when a segment carries its
/// `TailOf`, and the segment's records are applied once (the namespace is
/// what the log alone produces).
#[test]
fn a_tail_origin_retires_a_streamed_entry() {
    let tx1 = vec![create("a", ino(1), 10), completed(rid(1))];
    let reference = Meta::open_in_memory().unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("a", ino(1), 10),
        completed(rid(1)),
    ];
    apply_rows(&reference, 1, 2, 3, &[1, 2, 3], &reship);

    let meta = Meta::open_in_memory().unwrap();
    meta.install_streamed_committed(1, HOLDER, 1, 2, &tx1, true, (0, 0))
        .unwrap();
    assert!(meta.has_outstanding_speculation());
    // A marker of the successor: the entry is not stranded by it.
    apply_rows(&meta, 1, 2, 0, &[], &[]);
    assert!(meta.has_outstanding_speculation());
    assert!(meta.pending_replays().unwrap().is_empty());
    apply_rows(&meta, 2, 2, 3, &[1, 2, 3], &reship);
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.pending_replays().unwrap().is_empty());
    // (The root's own times are the wall clock of the apply; the namespace
    // below it is what the log alone produces.)
    let names = |m: &Meta| -> Vec<(String, u64)> {
        m.readdir(ROOT_INO)
            .unwrap()
            .into_iter()
            .map(|e| (e.name, e.ino))
            .collect()
    };
    assert_eq!(names(&meta), names(&reference));
    assert_eq!(names(&meta), vec![("a".to_string(), ino(1))]);
}

/// Only an operator's abandon of the group strands a committed entry; it is
/// then replayed, and counted as a committed rollback.
#[test]
fn an_abandon_strands_a_committed_entry() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow_committed(
            rid(1),
            1,
            0,
            &create_op("a", ino(1)),
            &Default::default(),
            &recs,
            true,
        )
        .unwrap()
        .installed());
    let marker = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 0,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.stranded.shadows, 1);
    assert_eq!(applied.stranded.committed_rolled_back, 1);
    assert_eq!(meta.pending_replays().unwrap().len(), 1);
}

/// The copy came while the flag for member copies was being refreshed, and the operator
/// abandons its group: its row is queued like any other copy's. This node can have the
/// last copy of it.
#[test]
fn an_abandon_queues_a_row_whose_copy_came_with_the_flags_refresh() {
    let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
    let row = |name: &str, n| {
        let records = vec![create(name, ino(n), 10), completed(rid(n))];
        mtx(1, 2, RowCommit::ROOT_GROUP, records)
    };
    meta.member_copy_put_rows(8, 1, &[row("old", 1)]).unwrap();
    let late = meta.clone();
    let last = row("last", 2);
    constellation_meta::run_before_read_on_this_thread_for_tests(
        "member copy flag",
        Box::new(move || late.member_copy_put_rows(9, 1, &[last]).unwrap()),
    );
    meta.member_copy_drop(8).unwrap();
    assert_eq!(meta.member_copy_epochs().unwrap(), [9], "premise");

    let marker = [LogRecord::GroupAbandoned {
        epoch: 9,
        gen: 0,
        through_known: 0,
    }];
    apply_rows(&meta, 1, 10, 0, &[], &marker);
    let queued = meta.pending_replays().unwrap();
    let queued: Vec<Rid> = queued.iter().map(|q| q.rid).collect();
    assert_eq!(queued, [rid(2)]);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
}

/// The takeover gate takes its own committed entries out without queueing
/// them (the tail it re-applies carries the rows) — unless the group was
/// abandoned. A committed streamed transaction that no tail names (plan 46
/// M1.4 step 4: a hold member's copy of what it acknowledged, the owner
/// retired) is the only copy left: it is queued as a committed replay.
#[test]
fn the_takeover_gate_supersedes_a_committed_entry_without_queueing() {
    for abandoned in [None, Some(1)] {
        let meta = Meta::open_in_memory().unwrap();
        let before = raw_ns(&meta);
        let recs = vec![create("a", ino(1), 10), completed(rid(1))];
        assert!(meta
            .install_shadow_committed(
                rid(1),
                1,
                0,
                &create_op("a", ino(1)),
                &Default::default(),
                &recs,
                true,
            )
            .unwrap()
            .installed());
        meta.install_streamed_committed(
            1,
            HOLDER,
            5,
            6,
            &[create("c", ino(3), 12), completed(rid(3))],
            true,
            (0, 0),
        )
        .unwrap();
        let stranded = meta.strand_for_takeover(2, &[], abandoned).unwrap();
        assert_eq!(raw_ns(&meta), before, "rolled back");
        assert!(!meta.has_outstanding_speculation());
        match abandoned {
            None => {
                assert_eq!(stranded.superseded, 1);
                assert_eq!(stranded.committed_rolled_back, 1);
                let queued = meta.pending_replays().unwrap();
                assert_eq!(queued.len(), 1, "{queued:?}");
                assert_eq!(queued[0].rid, rid(3));
            }
            Some(_) => {
                assert_eq!(stranded.superseded, 0);
                assert_eq!(stranded.committed_rolled_back, 2);
                assert_eq!(meta.pending_replays().unwrap().len(), 2);
            }
        }
    }
}

/// The claimant's own takeover gate keeps no copy of an own `Archive` row of
/// an older epoch that the log does not carry: its marker landed first, so the
/// row was never committed nor answered (rule 4's reason, which the claimant
/// never applies to its own marker). Rolled back, not queued; the requester
/// retries by rid. The drop survives a restart (no copy comes back).
#[test]
fn the_takeover_gate_keeps_no_copy_of_an_own_archive_row_of_an_older_epoch() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    {
        let meta = Meta::open(&db).unwrap();
        let before = raw_ns(&meta);
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "a", 1, 1);
        meta.set_holder_epoch(0);
        let stranded = meta.strand_for_takeover(2, &[], None).unwrap();
        assert_eq!(stranded.archive_dropped, 1);
        assert_eq!(stranded.member_copied, 0);
        assert!(stranded.any());
        assert_eq!(stranded.committed_rolled_back, 0);
        assert_eq!(meta.member_copy_rows(1).unwrap(), None);
        assert!(meta.pending_replays().unwrap().is_empty());
        assert_eq!(meta.completed_position(rid(1)).unwrap(), None);
        assert_eq!(raw_ns(&meta), before, "rolled back");
        assert_eq!(meta.journal_len().unwrap(), 0);
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(meta.member_copy_epochs().unwrap().is_empty());
}

/// An answered change that ran again from the queue in a tenure that ended before the row was
/// uploaded: the gate drops the row and the queue still has the change. It does not count as
/// one that nobody had been told of.
#[test]
fn a_dropped_row_whose_change_is_still_queued_is_not_counted_as_unanswered() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::LONE, "a", 1, 1);
    meta.set_holder_epoch(0);
    assert_eq!(meta.strand_below_epoch(2).unwrap().locals, 1, "setup");
    meta.set_holder_epoch(3);
    holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "a", 1, 1);
    holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "b", 2, 2);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_for_takeover(4, &[], None).unwrap();
    assert_eq!((stranded.locals, stranded.archive_dropped), (1, 1));
    let queue = meta.pending_replays().unwrap();
    let rids: Vec<_> = queue.iter().map(|q| q.rid).collect();
    assert_eq!(rids, [rid(1)]);
}

/// The same once the queue has forgotten the change, because it ran or because its outcome
/// was found here: its program may have been answered long ago, so it counts as a loss, also
/// after a restart. The row beside it, which never was in the queue, does not.
#[test]
fn a_dropped_row_whose_change_left_the_queue_counts_as_lost() {
    for (accepted, restart) in [(false, false), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.db");
        let mut meta = Meta::open(&db).unwrap();
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::LONE, "a", 1, 1);
        meta.set_holder_epoch(0);
        assert_eq!(meta.strand_below_epoch(2).unwrap().locals, 1, "setup");
        meta.set_holder_epoch(3);
        holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "a", 1, 1);
        holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "b", 2, 2);
        let entry = meta.pending_replays().unwrap()[0].queue_seq;
        if accepted {
            assert!(meta.forget_accepted_replay(entry).unwrap());
        } else {
            meta.forget_replay(entry).unwrap();
        }
        meta.set_holder_epoch(0);
        if restart {
            meta.close().unwrap();
            drop(meta);
            meta = Meta::open(&db).unwrap();
        }
        let stranded = meta.strand_for_takeover(4, &[], None).unwrap();
        let counts = (stranded.answered_lost, stranded.archive_dropped);
        assert_eq!(counts, (1, 1), "accepted: {accepted}, restart: {restart}");
        assert_eq!(stranded.locals, 0);
        assert!(meta.pending_replays().unwrap().is_empty());
    }
}

/// This node takes its own lease back with its sealed tail, which has the row: the change is
/// in the journal again, so it is neither lost nor dropped. If the tail lacks the row, or has a
/// refusal of the change in its place, it is lost.
#[test]
fn a_change_that_the_own_tail_brings_back_is_not_lost() {
    for (brought, refused) in [(true, false), (false, false), (false, true)] {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::LONE, "a", 1, 1);
        meta.set_holder_epoch(0);
        assert_eq!(meta.strand_below_epoch(2).unwrap().locals, 1, "setup");
        meta.set_holder_epoch(3);
        holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "b", 2, 2);
        holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "a", 1, 1);
        let entry = meta.pending_replays().unwrap()[0].queue_seq;
        meta.forget_replay(entry).unwrap();
        let rows = meta.journal_txs_from(0, usize::MAX).unwrap();
        // (A hole for the row that the strand took, then "b" and "a".)
        assert_eq!(rows.len(), 3, "setup: {rows:?}");
        let mut tail = rows[..rows.len() - usize::from(!brought)].to_vec();
        if refused {
            let first = rows[2].first;
            tail.push(BackupTx {
                first,
                last: first,
                records: vec![LogRecord::Refused {
                    rid: rid(1),
                    code: constellation_types::Code::Exists,
                }],
                origin: rows[2].origin,
            });
        }
        meta.backup_append(3, &tail).unwrap();
        meta.set_holder_epoch(0);
        let (carried, proof) = Default::default();
        let report = meta
            .reship_at_takeover(
                Some(constellation_meta::StrandArgs {
                    epoch: 4,
                    own_gens: &[],
                    abandoned: None,
                    carried: &carried,
                    proof: &proof,
                    marker: &[],
                    own_lost_from: &Default::default(),
                    reappend_version: 0,
                }),
                Some(constellation_meta::TailArgs {
                    epoch: 3,
                    through: tail.last().unwrap().last,
                    config_version: 3,
                    class: None,
                }),
            )
            .unwrap();
        assert_eq!(
            report.stranded.answered_lost,
            usize::from(!brought),
            "{report:?}"
        );
        // ("b", which the strand cannot tell from one that no tail has.)
        assert_eq!(report.stranded.archive_dropped, 1, "{report:?}");
        let there = meta.lookup(ROOT_INO, "a").unwrap().is_some();
        assert_eq!(there, brought, "{report:?}");
    }
}

/// Control: the gate still copies an own root-group row (kept until
/// coverage; it may be the inherited tail of a tenure that has not shipped).
#[test]
fn the_takeover_gate_still_copies_an_own_root_group_row() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_for_takeover(2, &[], None).unwrap();
    assert_eq!(stranded.member_copied, 1);
    assert_eq!(stranded.archive_dropped, 0);
    assert!(meta.member_copy_rows(1).unwrap().is_some());
}

/// Control (scope): a deposition still copies the same `Archive` row; the
/// successor's marker drops it by rule 4.
#[test]
fn a_deposition_still_copies_an_own_archive_row() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::group(3, GroupOn::Archive), "a", 1, 1);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_below_epoch(2).unwrap();
    assert_eq!(stranded.member_copied, 1);
    assert_eq!(stranded.archive_dropped, 0);
    assert!(meta.member_copy_rows(1).unwrap().is_some());
}

/// A rebuild of the namespace keeps a committed shadow (re-installed on the
/// rebuilt namespace) and drops it only if the log it was rebuilt from
/// completes the rid.
#[test]
fn a_rebuild_keeps_a_committed_shadow() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow_committed(
            rid(1),
            1,
            0,
            &create_op("a", ino(1)),
            &Default::default(),
            &recs,
            true,
        )
        .unwrap()
        .installed());
    // A gated row of this node's own journal: member copy; a lone one: queue.
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "g", 4, 4);
    holder_create(&meta, RowCommit::LONE, "l", 5, 5);
    meta.set_holder_epoch(0);
    let side = Meta::open_in_memory().unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(
        meta.lookup(ROOT_INO, "a").unwrap().is_some(),
        "the committed shadow is on the rebuilt namespace"
    );
    assert!(meta.lookup(ROOT_INO, "g").unwrap().is_none());
    assert!(meta.has_outstanding_speculation());
    assert_eq!(
        meta.pending_replays()
            .unwrap()
            .iter()
            .map(|q| q.rid)
            .collect::<Vec<_>>(),
        vec![rid(5)],
        "the lone row replays; the committed shadow and the gated row do not"
    );
    assert!(meta.member_copy_carries(rid(4)).unwrap());
    // The log the rebuild came from completes the shadow's rid: retired.
    let meta = Meta::open_in_memory().unwrap();
    assert!(meta
        .install_shadow_committed(
            rid(1),
            1,
            0,
            &create_op("a", ino(1)),
            &Default::default(),
            &recs,
            true,
        )
        .unwrap()
        .installed());
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 2, 2, &[1, 2], &recs);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

/// ADR-57 (P3): a rebuild from the log replaces the namespace with one that
/// lacks this node's acknowledged rows the log does not carry yet (a gated own
/// row; a delegate row this root appended): reads of their keys are held. A
/// log that carries them holds nothing.
#[test]
fn a_rebuild_holds_reads_of_the_acknowledged_rows_its_log_lacks() {
    let g = [ReadKey::Dentry(ROOT_INO, "g".into())];
    let d = [ReadKey::Dentry(ROOT_INO, "d".into())];
    let other = [ReadKey::Dentry(ROOT_INO, "z".into())];
    let build = || {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::ROOT_GROUP, "g", 4, 4);
        meta.apply_delegate_tx(
            &[create("d", ino(6), 12), completed(rid(6))],
            Some(rid(6)),
            5,
            1,
            Position::ZERO,
        )
        .unwrap();
        meta.set_holder_epoch(0);
        meta
    };
    // The log lacks both.
    let meta = build();
    let side = Meta::open_in_memory().unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.lookup(ROOT_INO, "g").unwrap().is_none());
    assert!(meta.lookup(ROOT_INO, "d").unwrap().is_none());
    assert!(meta.member_copy_touches(&g), "the gated row is held");
    assert!(meta.member_copy_touches(&d), "the delegate row is held");
    assert!(!meta.member_copy_touches(&other));
    // The log carries both: the rebuilt namespace has them, nothing is held.
    let meta = build();
    let side = Meta::open_in_memory().unwrap();
    side.apply_segment_rows(
        1,
        2,
        3,
        &[1, 2, 3],
        &[(0, 0), (0, 0), (5, 1)],
        &[
            LogRecord::TailOf {
                epoch: 1,
                jseq: 1,
                last: 1,
            },
            create("g", ino(4), 10),
            create("d", ino(6), 12),
        ],
        &TouchSet::default(),
    )
    .unwrap();
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.lookup(ROOT_INO, "g").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "d").unwrap().is_some());
    assert!(!meta.member_copy_touches(&g));
    assert!(!meta.member_copy_touches(&d));
}

/// A rebuild retires a committed streamed transaction that the log it was
/// rebuilt from carries, whether its own epoch's segment shipped it or a
/// successor re-shipped it (`TailOf`) — also when it completes no rid. Fails
/// on the parent: such an entry was re-installed on a namespace that holds
/// it already, its records applied a second time.
#[test]
fn a_rebuild_retires_a_committed_streamed_entry_the_log_carries() {
    let tx1 = vec![create("a", ino(1), 10)];
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("a", ino(1), 10),
    ];
    for (epoch, recs) in [(1u64, tx1.clone()), (2, reship)] {
        let meta = Meta::open_in_memory().unwrap();
        meta.install_streamed_committed(1, HOLDER, 1, 1, &tx1, true, (0, 0))
            .unwrap();
        let side = Meta::open_in_memory().unwrap();
        apply_rows(&side, 1, epoch, 1, &[1], &recs);
        let rebuilt = meta.replace_ns_from_rebuilt(&side, &Default::default());
        assert!(rebuilt.is_ok(), "epoch {epoch}: {rebuilt:?}");
        assert!(
            !meta.has_outstanding_speculation(),
            "epoch {epoch}: the entry the log carries is retired"
        );
        assert_eq!(raw_ns(&meta), raw_ns(&side), "epoch {epoch}: applied once");
    }
    // Not carried (the log stops before it): re-installed, as before.
    let meta = Meta::open_in_memory().unwrap();
    meta.install_streamed_committed(1, HOLDER, 2, 2, &tx1, true, (0, 0))
        .unwrap();
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 1, 1, &[1], &[create("b", ino(2), 9)]);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert!(meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

/// A delegate's committed answer (`gen` != 0: its generation's group held
/// the row) installs a committed shadow too: a later root epoch's segment
/// does not strand it (the delegate re-streams the row to the next root),
/// and the segment that completes its rid retires it. Fails on the parent
/// (placement-hot seeds 539, 1746, 1798: only a root's answer made a
/// committed shadow, and the requester rolled the acknowledged row back and
/// queued it at the root's takeover).
#[test]
fn a_delegates_committed_shadow_survives_a_root_takeover() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create("a", ino(1), 10), completed(rid(1))];
    assert!(meta
        .install_shadow_committed(
            rid(1),
            1,
            7,
            &create_op("a", ino(1)),
            &Default::default(),
            &recs,
            true
        )
        .unwrap()
        .installed());
    let other = vec![create("b", ino(2), 11), completed(rid(2))];
    apply_rows(&meta, 1, 2, 2, &[1, 2], &other);
    assert!(meta.has_outstanding_speculation(), "not stranded");
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    // The next root appends the delegate's re-streamed row.
    meta.apply_segment_rows(
        2,
        2,
        4,
        &[3, 4],
        &[(7, 1), (7, 1)],
        &recs,
        &TouchSet::default(),
    )
    .unwrap();
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
}

/// The takeover gate takes a delegate's committed shadow out only when the
/// tail it re-applies carries the row (the predecessor appended it); one it
/// does not carry stays, for the delegate's re-stream to replace in place.
/// Fails on the parent (the shadow was stranded and queued).
#[test]
fn the_takeover_gate_keeps_a_delegates_committed_shadow_its_tail_lacks() {
    for carried in [false, true] {
        let meta = Meta::open_in_memory().unwrap();
        let recs = vec![create("a", ino(1), 10), completed(rid(1))];
        assert!(meta
            .install_shadow_committed(
                rid(1),
                1,
                7,
                &create_op("a", ino(1)),
                &Default::default(),
                &recs,
                true,
            )
            .unwrap()
            .installed());
        let tail: std::collections::HashSet<Rid> = if carried {
            [rid(1)].into()
        } else {
            Default::default()
        };
        let stranded = meta
            .strand_for_takeover_carrying(2, &[], None, &tail, &Default::default())
            .unwrap();
        assert!(
            meta.pending_replays().unwrap().is_empty(),
            "carried {carried}"
        );
        if carried {
            assert_eq!(stranded.superseded, 1);
            assert!(!meta.has_outstanding_speculation());
        } else {
            assert!(!stranded.any());
            assert!(meta.has_outstanding_speculation());
            assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
        }
    }
}

/// A rebuild of the namespace from a log that re-shipped rows of an epoch
/// (`TailOf`) drops the member copy this node already held of them: no
/// segment applied here runs the drop rules for that re-ship. Fails on the
/// parent (placement-hot seed 904: the copy outlived the archive).
#[test]
fn a_rebuild_drops_the_member_rows_its_log_re_shipped() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(4, 4, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(5, 5, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
        ],
    );
    let side = Meta::open_in_memory().unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 4,
            last: 4,
        },
        create("a", ino(1), 10),
    ];
    apply_rows(&side, 1, 2, 2, &[1, 2], &reship);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    let (_, rows) = meta.member_copy_rows(1).unwrap().expect("one row is left");
    assert_eq!(
        rows.iter()
            .map(|r| (r.tx.first, !r.tx.records.is_empty()))
            .collect::<Vec<_>>(),
        [(4, false), (5, true)],
        "the re-shipped row is a span below the other, which stays"
    );
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 5,
            last: 5,
        },
        create("b", ino(2), 11),
    ];
    let side2 = Meta::open_in_memory().unwrap();
    apply_rows(&side2, 1, 2, 2, &[1, 2], &reship);
    meta.replace_ns_from_rebuilt(&side2, &Default::default())
        .unwrap();
    assert_eq!(meta.member_copy(1).unwrap(), None);
}

/// A committed stream entry of an earlier tenure retires by the segment that
/// completes (or refuses) its rid under no identity it names: the next root
/// appended the delegate's re-stream of a row the old root had appended and
/// streamed, from no tail of the old tenure (a claimant's tail fetched from a
/// member copy holds none of a delegate's rows). The segment's copy is
/// applied once. The completion's fails on main (the entry was redone over
/// the segment and stayed outstanding for good); the refusal's retired by the
/// segment's rewind already, and is matched by its rid now too.
#[test]
fn a_committed_stream_entry_retires_by_its_rid_without_a_tail_identity() {
    for refusal in [false, true] {
        let tx1 = if refusal {
            vec![LogRecord::Refused {
                rid: rid(1),
                code: constellation_types::Code::Exists,
            }]
        } else {
            vec![create("a", ino(1), 10), completed(rid(1))]
        };
        let rows: Vec<u64> = (1..=tx1.len() as u64).collect();
        let reference = Meta::open_in_memory().unwrap();
        apply_rows(&reference, 1, 2, rows.len() as u64, &rows, &tx1);
        let meta = Meta::open_in_memory().unwrap();
        meta.install_streamed_committed(1, HOLDER, 5, 4 + tx1.len() as u64, &tx1, true, (0, 0))
            .unwrap();
        apply_rows(&meta, 1, 2, 0, &[], &[]);
        assert!(meta.has_outstanding_speculation(), "refusal {refusal}");
        let origins = vec![(7u64, 1u64); tx1.len()];
        meta.apply_segment_rows(
            2,
            2,
            rows.len() as u64,
            &rows,
            &origins,
            &tx1,
            &TouchSet::default(),
        )
        .unwrap();
        assert!(!meta.has_outstanding_speculation(), "refusal {refusal}");
        assert!(meta.pending_replays().unwrap().is_empty());
        // (The root's own times are the wall clock of the apply; the
        // namespace below it is what the log alone produces.)
        let names = |m: &Meta| -> Vec<(String, u64)> {
            m.readdir(ROOT_INO)
                .unwrap()
                .into_iter()
                .map(|e| (e.name, e.ino))
                .collect()
        };
        assert_eq!(names(&meta), names(&reference), "refusal {refusal}");
    }
}

// -------------------------------------------------------- the drop rules

fn put(meta: &Meta, rows: &[MemberTx]) {
    meta.member_copy_put_rows(1, 3, rows).unwrap();
}

/// The copy of `epoch` as `(first, last, has records)`, after a check that it
/// is contiguous from its first row (what `backup_acked` reads).
fn shape(meta: &Meta, epoch: u64) -> Vec<(u64, u64, bool)> {
    let (_, rows) = meta.member_copy_rows(epoch).unwrap().unwrap();
    for pair in rows.windows(2) {
        assert_eq!(pair[1].tx.first, pair[0].tx.last + 1, "a gap in the copy");
    }
    rows.iter()
        .map(|r| (r.tx.first, r.tx.last, !r.tx.records.is_empty()))
        .collect()
}

/// The archive carries a row (its identity, or its own epoch's segment): the
/// copy is dropped.
#[test]
fn the_member_copy_is_dropped_when_the_archive_carries_it() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 2, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
            mtx(4, 4, RowCommit::ROOT_GROUP, vec![create("c", ino(3), 12)]),
        ],
    );
    // A re-ship names the first by identity.
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("a", ino(1), 10),
    ];
    let applied = meta
        .apply_segment_rows(1, 2, 2, &[1, 2], &[], &reship, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.retired, 1);
    // Row 1 is a hole now (D6): rows 3 and 4 with records stay above it, and
    // the copy stays contiguous to them.
    assert_eq!(shape(&meta, 1), [(1, 2, false), (3, 3, true), (4, 4, true)]);
    // The holder's own epoch's late segment carries the second by row.
    let late = vec![create("b", ino(2), 11)];
    let applied = meta
        .apply_segment_rows(2, 1, 3, &[3], &[], &late, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.retired, 1);
    // Row 3 is a hole too; row 4 with records still stays above both.
    assert_eq!(
        shape(&meta, 1),
        [(1, 2, false), (3, 3, false), (4, 4, true)]
    );
    // The last by another re-ship; the copy is gone.
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 4,
            last: 4,
        },
        create("c", ino(3), 12),
    ];
    apply_rows(&meta, 3, 2, 4, &[3, 4], &reship);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
}

/// Three own rows in the copy of epoch 1.
fn put_three(meta: &Meta) {
    put(
        meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(2, 2, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, vec![create("c", ino(3), 12)]),
        ],
    );
}

/// The holder's own epoch confirms the row `first` (a row shipped ahead of a
/// deferred one): the log carries it.
fn confirm_own(meta: &Meta, seq: u64, first: u64, rec: LogRecord) {
    apply_rows(meta, seq, 1, 0, &[first], &[rec]);
}

/// The log carries a row of epoch 1 by identity (a re-ship's `TailOf`).
fn reship_of(meta: &Meta, seq: u64, jseq: u64, rec: LogRecord) {
    let recs = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq,
            last: jseq,
        },
        rec,
    ];
    apply_rows(meta, seq, 2, jseq, &[jseq], &recs);
}

/// M1: a row the log covers while a row with records stays above it leaves a
/// record-less span, not a gap: the copy stays contiguous, so its
/// `backup_acked` (a self-claim's `through`) reaches the rows above. (Fails
/// before: the copy read `[1, 3]`.)
#[test]
fn a_covered_row_below_a_kept_row_leaves_a_hole() {
    let meta = Meta::open_in_memory().unwrap();
    put_three(&meta);
    confirm_own(&meta, 1, 2, create("b", ino(2), 11));
    assert_eq!(shape(&meta, 1), [(1, 1, true), (2, 2, false), (3, 3, true)]);
}

/// M2 (negative control): a covered row above every row that stays leaves
/// nothing.
#[test]
fn a_covered_row_above_every_kept_row_leaves_nothing() {
    let meta = Meta::open_in_memory().unwrap();
    put_three(&meta);
    confirm_own(&meta, 1, 3, create("c", ino(3), 12));
    assert_eq!(shape(&meta, 1), [(1, 1, true), (2, 2, true)]);
}

/// M3 (quiescence): the hole goes in the same pass as the last row with
/// records above it, and the copy with it.
#[test]
fn a_covered_hole_goes_with_the_last_row_above_it() {
    let meta = Meta::open_in_memory().unwrap();
    put_three(&meta);
    confirm_own(&meta, 1, 2, create("b", ino(2), 11));
    // The row above the hole is carried: the hole above row 1 goes with it.
    reship_of(&meta, 2, 3, create("c", ino(3), 12));
    assert_eq!(shape(&meta, 1), [(1, 1, true)]);
    // The last row is carried: nothing is left.
    reship_of(&meta, 3, 1, create("a", ino(1), 10));
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// M4 (hold): a row the log covers releases its read hold when it becomes a
/// hole, whether or not the hole stays.
#[test]
fn a_covered_row_releases_its_hold_when_it_becomes_a_hole() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_two_rows(&meta);
    assert_eq!(meta.read_hold_stats().holds, 2);
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    let first = rows[0].tx.first;
    confirm_own(&meta, 1, first, create("a", ino(1), 10));
    // The first row is a hole below the second; its hold is gone.
    let after = shape(&meta, 1);
    assert_eq!(after.len(), 2, "{after:?}");
    assert!(!after[0].2 && after[1].2, "{after:?}");
    assert_eq!(meta.read_hold_stats().holds, 1);
    assert!(!meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "a".into())]));
    assert!(meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "b".into())]));
}

/// A marker's `TailFollowsThrough` drops the rows the sealer's hold did not
/// reach (never committed).
#[test]
fn tail_follows_drops_member_rows_past_through() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(2, 2, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, vec![create("c", ino(3), 12)]),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 2,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 1);
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(rows.iter().map(|r| r.tx.first).collect::<Vec<_>>(), [1, 2]);
}

/// ADR-88 (flex-backup seeds 351, 716, 772, 1464): a deposed holder's
/// `RequesterFloor` row, kept as a member copy of its epoch, goes when a newer
/// epoch names that epoch's tail. The new holder ships what its gate carries
/// and never the floor (the requester's next forward publishes it again), so
/// nothing would cover the row, and it outlived the archive
/// (`member_copies_drained`).
#[test]
fn a_deposed_holders_floor_row_is_dropped_when_a_newer_epoch_names_the_tail() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(
                2,
                2,
                RowCommit::ROOT_GROUP,
                vec![LogRecord::RequesterFloor {
                    node: 2,
                    incarnation: 1,
                    floor: 7,
                    pins: Vec::new(),
                }],
            ),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 2,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 1, "{applied:?}");
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(
        rows.iter().map(|r| r.tx.first).collect::<Vec<_>>(),
        [1],
        "the row the tail carries stays; the floor row goes"
    );
}

/// The same, with a row of records above the floor row: the floor row leaves a
/// record-less span, not a gap, so the copy stays contiguous and the rows past
/// it are not dropped by the gate (`tail_answer_gaps`, flex-tight-late-applied
/// seed 1956: dropped outright, an answered row went with the gap).
#[test]
fn a_dropped_floor_row_leaves_a_span_while_a_row_with_records_stays_above() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(
                1,
                1,
                RowCommit::ROOT_GROUP,
                vec![LogRecord::RequesterFloor {
                    node: 2,
                    incarnation: 1,
                    floor: 7,
                    pins: Vec::new(),
                }],
            ),
            mtx(2, 2, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 2,
    }];
    meta.apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    let shape: Vec<(u64, bool)> = rows
        .iter()
        .map(|r| (r.tx.first, r.tx.records.is_empty()))
        .collect();
    assert_eq!(shape, [(1, true), (2, false)], "{rows:?}");
}

/// ADR-88 (review confirm (i)): the tail drop of a deposed holder's floor row
/// removes the member copy only. The floor the holder journaled is applied to
/// this node's `local` keyspace in the journaling transaction, and nothing
/// but `set_requester_floor_tx` (a monotone merge) writes `req_floor:*`: a
/// prune that relied on the floor before it shipped still finds it after the
/// drop, so a rid it pruned stays dead here.
#[test]
fn a_tail_drop_of_the_floor_row_leaves_the_logged_floor() {
    let meta = Meta::open_in_memory().unwrap();
    let fp = FloorPins {
        floor: 7,
        pins: vec![(3, 4)],
    };
    meta.journal_requester_floor(2, 1, &fp).unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(
                2,
                2,
                RowCommit::ROOT_GROUP,
                vec![LogRecord::RequesterFloor {
                    node: 2,
                    incarnation: 1,
                    floor: fp.floor,
                    pins: fp.pins.clone(),
                }],
            ),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 2,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(
        applied.member.dropped, 1,
        "the floor row was not dropped: {applied:?}"
    );
    assert_eq!(meta.requester_floor(2, 1).unwrap(), Some(fp));
    for (seq, dead) in [(2, true), (3, false), (4, false), (5, true), (8, false)] {
        let rid = Rid {
            node: 2,
            incarnation: 1,
            seq,
        };
        assert_eq!(meta.rid_is_dead(rid).unwrap(), dead, "seq {seq}");
    }
}

/// A deposed holder's two committed rows, rolled back into the member copy of
/// epoch 1 with a read hold each (`strand_below_epoch`).
fn deposed_with_two_rows(meta: &Meta) -> [Vec<ReadKey>; 2] {
    meta.set_holder_epoch(1);
    holder_create(meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    holder_create(meta, RowCommit::ROOT_GROUP, "b", 2, 2);
    meta.set_holder_epoch(0);
    assert_eq!(meta.strand_below_epoch(2).unwrap().member_copied, 2);
    let keys = [
        vec![ReadKey::Dentry(ROOT_INO, "a".into())],
        vec![ReadKey::Dentry(ROOT_INO, "b".into())],
    ];
    assert!(meta.member_copy_touches(&keys[0]) && meta.member_copy_touches(&keys[1]));
    keys
}

/// A claim of epoch 3 over an epoch 2 whose marker never landed carries no
/// tail (`TailFollowsThrough { 2, 0 }`): the rows epoch 1's deposed holder
/// kept are no one's to re-ship. Their copies go with their read holds, or
/// the holds outlive the run and reads of the keys fail at the bound.
/// (Fails before: only the epoch the marker names was settled, and a
/// group-committed row of an older one stayed for good.)
#[test]
fn a_claim_without_a_tail_drops_the_older_epochs_copies_and_holds() {
    let meta = Meta::open_in_memory().unwrap();
    let keys = deposed_with_two_rows(&meta);
    // A marker that names a tail it carries leaves the copies to it.
    let named = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 9,
    }];
    apply_rows(&meta, 1, 3, 0, &[], &named);
    assert_eq!(meta.member_copy_rows(1).unwrap().unwrap().1.len(), 2);
    assert!(meta.member_copy_touches(&keys[0]));
    let none = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 0,
    }];
    let applied = meta
        .apply_segment_rows(2, 4, 0, &[], &[], &none, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 2);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
    assert!(!meta.member_copy_touches(&keys[0]) && !meta.member_copy_touches(&keys[1]));
}

/// ADR-57 round-2 MUST-2: the rule of a claim without a tail is a fact the
/// replica keeps (`member_settled_below`), so a copy made after the marker was
/// applied is judged by it too. A namespace rebuilt from a log that carries
/// the marker (`dcrash-pause` seed 558) adopts it: the rows its reset moves
/// out of the journal are not kept as a copy, and not held (before: the
/// epoch-1 row stayed with its hold, and reads of its keys failed at the
/// bound for good); copies already there go.
#[test]
fn a_rebuild_from_a_log_with_a_no_tail_marker_keeps_no_older_copy_nor_hold() {
    let side = || {
        let side = Meta::open_in_memory().unwrap();
        let none = vec![LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 0,
        }];
        apply_rows(&side, 1, 3, 0, &[], &none);
        side
    };
    let a = [ReadKey::Dentry(ROOT_INO, "a".into())];
    // Rows still in the journal when the rebuild strands them.
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    meta.replace_ns_from_rebuilt(&side(), &Default::default())
        .unwrap();
    assert_eq!(meta.member_copy(1).unwrap(), None, "no copy of epoch 1");
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
    assert!(!meta.member_copy_touches(&a));
    // Copies made before the rebuild go with it.
    let meta = Meta::open_in_memory().unwrap();
    let keys = deposed_with_two_rows(&meta);
    meta.replace_ns_from_rebuilt(&side(), &Default::default())
        .unwrap();
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
    assert!(!meta.member_copy_touches(&keys[0]));
    // An acknowledged row lost by the rule is counted as abandoned.
    assert_eq!(meta.read_hold_stats().abandoned, 2);
}

/// The fact outlives the segment: a strand that runs after a marker was
/// applied in an earlier transaction judges its rows by it.
#[test]
fn a_strand_after_a_no_tail_marker_was_applied_keeps_no_older_copy() {
    let meta = Meta::open_in_memory().unwrap();
    let none = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 0,
    }];
    // (A copy-less replica applies the marker; nothing to drop yet.)
    apply_rows(&meta, 1, 3, 0, &[], &none);
    // The rows of epoch 1 come to the journal after, and a later pass
    // strands them: the marker was applied in an earlier transaction.
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    meta.strand_below_epoch(4).unwrap();
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty());
    // A marker that named a tail of the epoch leaves it to that tail.
    let meta = Meta::open_in_memory().unwrap();
    let named = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 9,
    }];
    apply_rows(&meta, 1, 3, 0, &[], &named);
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    meta.strand_below_epoch(4).unwrap();
    assert!(meta.member_copy(1).unwrap().is_some());
    assert_eq!(meta.read_holds().len(), 1);
}

fn takeover_with_marker(meta: &Meta, epoch: u64, marker: &[LogRecord]) {
    let carried = Default::default();
    let proof = Default::default();
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker,
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        None,
    )
    .unwrap();
}

/// The claimant never applies its own marker as a segment: its own copies of
/// rows past a sealed `through` (or of the epochs a claim without a tail
/// settles) go at its gate, with their holds. (Fails before: the claimant's
/// copy and hold of an epoch-1 row nobody re-ships stayed for good,
/// `locks-unlinked-delegated-dcrash-pause` seeds 651, 5767.)
#[test]
fn the_claimant_applies_its_own_markers_drops_to_its_copies_and_holds() {
    // No tail at all: both rows go.
    let meta = Meta::open_in_memory().unwrap();
    let keys = deposed_with_two_rows(&meta);
    takeover_with_marker(
        &meta,
        3,
        &[LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 0,
        }],
    );
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
    assert!(!meta.member_copy_touches(&keys[0]) && !meta.member_copy_touches(&keys[1]));
    // A tail of epoch 1 that reaches the first row only: the second row,
    // past `through`, goes; the first stays held until its re-ship.
    let meta = Meta::open_in_memory().unwrap();
    let keys = deposed_with_two_rows(&meta);
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    let through = rows[0].tx.last;
    takeover_with_marker(
        &meta,
        2,
        &[LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through,
        }],
    );
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(rows.len(), 1);
    assert!(
        meta.member_copy_touches(&keys[0]),
        "the carried row stays held"
    );
    assert!(
        !meta.member_copy_touches(&keys[1]),
        "the row past through is dropped"
    );
    assert_eq!(meta.read_holds().len(), 1);
}

/// A hole is a record-less span of rows the holder shipped ahead of a held
/// one, streamed so the backup's hold reaches the tip. Nothing carries it (it
/// names no `TailOf` and no segment lists it once the epoch is over), so a
/// marker that follows the epoch retires it, whether or not the claim's
/// `through` reaches it. Fails on the parent: it stayed for good
/// (`member_copies_drained`).
#[test]
fn a_hole_is_retired_once_a_claim_follows_its_epoch() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(2, 3, RowCommit::LONE, Vec::new()),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 3,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 1);
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(
        rows.iter().map(|r| r.tx.first).collect::<Vec<_>>(),
        [1],
        "the row a claim carries stays until it is carried; the hole goes"
    );
}

/// ADR-59 part A (metered-shared+links seed 1781, review S2): a hole below a
/// row with records stays when a claim follows its epoch, across a restart,
/// so this node's own kept copy is contiguous to that row by itself: its next
/// claim merges the copy without asking the log view, which forgets after a
/// restart which rows of a closed epoch shipped ahead. A hole above every
/// such row still goes. Fails before: the hole below went, and the merge
/// found a gap under the row past it.
#[test]
fn a_hole_below_a_kept_row_stays_across_a_restart_and_the_epoch_change() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    {
        let meta = Meta::open(&db).unwrap();
        put(
            &meta,
            &[
                mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
                mtx(2, 3, RowCommit::LONE, Vec::new()),
                mtx(4, 4, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
                mtx(5, 6, RowCommit::LONE, Vec::new()),
            ],
        );
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 6,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 1, "only the hole above the rows");
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.tx.first, r.tx.last))
            .collect::<Vec<_>>(),
        [(1, 1), (2, 3), (4, 4)],
        "the copy reaches its last row contiguously"
    );
    // The row above is carried: nothing stays above the hole, and it goes
    // (else it outlives the archive, member_copies_drained).
    let carried = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 4,
            last: 4,
        },
        create("b", ino(2), 11),
    ];
    meta.apply_segment_rows(2, 2, 0, &[], &[], &carried, &TouchSet::default())
        .unwrap();
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.tx.first, r.tx.last))
            .collect::<Vec<_>>(),
        [(1, 1)]
    );
}

/// A marker of a later epoch that announces no tail of this epoch drops the
/// rows nobody was told were committed; a group-committed row stays until
/// coverage (it may be another tenure's inherited tail).
#[test]
fn a_marker_without_tail_follows_drops_only_archive_rows() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(2, 2, RowCommit::ARCHIVE, vec![create("b", ino(2), 11)]),
            mtx(3, 3, RowCommit::LONE, vec![create("c", ino(3), 12)]),
        ],
    );
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &[], &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.dropped, 2);
    let (_, rows) = meta.member_copy_rows(1).unwrap().unwrap();
    assert_eq!(rows.iter().map(|r| r.tx.first).collect::<Vec<_>>(), [1]);
    // A later marker (a third epoch) announcing another epoch's tail does
    // not drop it either.
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 9,
    }];
    apply_rows(&meta, 2, 3, 0, &[], &marker);
    assert_eq!(meta.member_copy_rows(1).unwrap().unwrap().1.len(), 1);
}

/// Every member of an abandoned group that holds a transaction no op gave a rid
/// (a local manifest commit, a snapshot row) queues it under the one its records
/// complete, so that the holder executing the replays runs it once whichever
/// members come back.
#[test]
fn an_abandoned_row_without_an_op_is_queued_under_one_rid_on_every_member() {
    let queued_on = |node: u64, epoch: u64, records: Vec<LogRecord>| -> Vec<Rid> {
        let meta = Meta::open_in_memory().unwrap();
        meta.set_node_prefix(node).unwrap();
        meta.member_copy_put_rows(epoch, 3, &[mtx(3, 3, RowCommit::ROOT_GROUP, records)])
            .unwrap();
        let marker = vec![LogRecord::GroupAbandoned {
            epoch,
            gen: 0,
            through_known: 0,
        }];
        let applied = meta
            .apply_segment_rows(1, epoch + 1, 0, &[], &[], &marker, &TouchSet::default())
            .unwrap();
        assert_eq!(applied.member.abandoned, 1, "node {node}");
        meta.pending_replays()
            .unwrap()
            .iter()
            .map(|q| q.rid)
            .collect()
    };
    let plain = vec![create("m", ino(7), 10), completed(rid(7))];
    let holder = queued_on(HOLDER, 1, plain.clone());
    assert_eq!(holder, [rid(7)]);
    assert_eq!(
        queued_on(5, 1, plain),
        holder,
        "a backup queues the same rid"
    );
    // A re-shipped transaction: its identity is its `TailOf`'s, on every
    // member, of whichever epoch's copy (here a successor's, epoch 2, which
    // re-journaled epoch 1's row 3 as its own row 3).
    let reshipped = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        create("m", ino(7), 10),
        completed(rid(7)),
    ];
    assert_eq!(queued_on(6, 2, reshipped), holder);
}

/// The operator abandoned the group: its member rows (but a lone node's
/// own) are queued as the lone branch's replay, once.
#[test]
fn group_abandoned_moves_the_member_copy_to_the_replay_queue() {
    let meta = Meta::open_in_memory().unwrap();
    let mut row1 = mtx(
        1,
        2,
        RowCommit::ROOT_GROUP,
        vec![create("a", ino(1), 10), completed(rid(1))],
    );
    row1.rid = Some(rid(1));
    row1.op = Some(create_op("a", ino(1)));
    let row2 = mtx(
        3,
        3,
        RowCommit::ROOT_GROUP,
        vec![create("b", ino(2), 11), completed(rid(2))],
    );
    let mut lone = mtx(4, 4, RowCommit::LONE, vec![create("c", ino(3), 12)]);
    lone.rid = Some(rid(3));
    lone.op = Some(create_op("c", ino(3)));
    put(&meta, &[row1, row2, lone]);
    let marker = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 0,
    }];
    let applied = meta
        .apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.abandoned, 2);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    let queued: Vec<Rid> = meta
        .pending_replays()
        .unwrap()
        .iter()
        .map(|q| q.rid)
        .collect();
    assert_eq!(queued, vec![rid(1), rid(2)]);
}

/// The copy, kept across a restart of the store, is dropped by the same
/// rules (the flag that skips the rules on a segment without one is
/// recomputed at open).
#[test]
fn a_member_copy_is_ruled_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    {
        let meta = Meta::open(&db).unwrap();
        put(
            &meta,
            &[mtx(
                1,
                1,
                RowCommit::ROOT_GROUP,
                vec![create("a", ino(1), 10)],
            )],
        );
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
        create("a", ino(1), 10),
    ];
    let applied = meta
        .apply_segment_rows(1, 2, 2, &[1, 2], &[], &reship, &TouchSet::default())
        .unwrap();
    assert_eq!(applied.member.retired, 1);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    let _ = shipped(0);
}

// ------------------------------------------- a holder's drop retracts its copies

/// The copies a member holds of a transaction the holder's `repair
/// drop-held` rolled back (`DropHeld`): a successor re-appended node 2's
/// op as `TailOf { 1, 3 }` and streamed it to the forwarder as committed;
/// the drop rolled it back and the forwarder applies the record in the
/// segment that carries it. The streamed entry is rolled back and not
/// queued, its member-copy row becomes a hole (the copy stays contiguous),
/// and a row the record does not name is kept. Without the record the
/// committed entry stays for good (`strand`s only run for `gated: false`
/// entries and earlier epochs): the member is diverged and never quiesces.
#[test]
fn a_streamed_committed_row_named_by_rolled_back_is_retracted() {
    let meta = Meta::open_in_memory().unwrap();
    let before = raw_ns(&meta);
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        create("a", ino(1), 10),
        completed(rid(1)),
    ];
    meta.install_streamed_committed(2, HOLDER, 1, 3, &reship, true, (0, 0))
        .unwrap();
    assert!(meta.has_outstanding_speculation());
    // Its member copy of epoch 1, and a row of the same copy nobody rolled back.
    meta.member_copy_put_rows(
        1,
        1,
        &[
            mtx(
                3,
                3,
                RowCommit::ROOT_GROUP,
                vec![create("a", ino(1), 10), completed(rid(1))],
            ),
            mtx(
                4,
                4,
                RowCommit::ROOT_GROUP,
                vec![create("k", ino(7), 13), completed(rid(7))],
            ),
        ],
    )
    .unwrap();

    // The successor's segment: the record, then its later rows.
    let seg = vec![
        drop_held_rec(vec![(1, 3), (9, 9)]),
        create("b", ino(2), 11),
        completed(rid(2)),
    ];
    apply_rows(&meta, 1, 2, 6, &[4, 5, 6], &seg);

    assert!(
        !meta.has_outstanding_speculation(),
        "the entry is retracted"
    );
    assert!(
        meta.lookup(ROOT_INO, "a").unwrap().is_none(),
        "its effect is rolled back"
    );
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_some());
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "no replay of it here: the holder's queue owns it: {:?}",
        meta.pending_replays().unwrap()
    );
    assert!(
        raw_ns(&meta).len() > before.len(),
        "b is new (and nothing of a is left)"
    );
    let (_, rows) = meta.member_copy_rows(1).unwrap().expect("the copy stays");
    assert_eq!(
        rows.iter()
            .map(|r| (r.tx.first, r.tx.records.len()))
            .collect::<Vec<_>>(),
        vec![(3, 0), (4, 2)],
        "the rolled-back row is a hole of the same span; the other is kept"
    );
    assert!(!meta.member_copy_carries(rid(1)).unwrap());
    assert!(meta.member_copy_carries(rid(7)).unwrap());
}

/// ADR-59 part B (D2), fail-before (`Meta::number_dropped_for_tests`): a segment
/// that carries a `DropHeld` retires the identities it names, whether or not
/// this replica holds a copy of them, and a member-copy row of one becomes a
/// hole; an identity it does not name stays.
#[test]
fn a_drop_held_applied_from_the_log_retires_the_identities_it_names() {
    let meta = Meta::open_in_memory().unwrap();
    meta.member_copy_put_rows(
        1,
        1,
        &[
            mtx(
                3,
                3,
                RowCommit::ROOT_GROUP,
                vec![create("a", ino(1), 10), completed(rid(1))],
            ),
            mtx(
                4,
                4,
                RowCommit::ROOT_GROUP,
                vec![create("k", ino(7), 13), completed(rid(7))],
            ),
        ],
    )
    .unwrap();
    assert!(!meta.number_dropped_for_tests(1, 3));
    let seg = vec![
        drop_held_rec(vec![(1, 3), (9, 9)]),
        create("b", ino(2), 11),
        completed(rid(2)),
    ];
    apply_rows(&meta, 1, 2, 6, &[4, 5, 6], &seg);
    assert!(meta.number_dropped_for_tests(1, 3), "named: retired");
    assert!(
        meta.number_dropped_for_tests(9, 9),
        "named without a copy: retired too"
    );
    assert!(
        !meta.number_dropped_for_tests(1, 4),
        "not named: not retired"
    );
    let (_, rows) = meta.member_copy_rows(1).unwrap().expect("a copy is left");
    assert!(
        rows.iter()
            .all(|m| m.tx.first != 3 || m.tx.records.is_empty()),
        "the copy at 3 is a hole: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|m| m.tx.first == 4 && !m.tx.records.is_empty()),
        "the copy at 4 stays: {rows:?}"
    );
}

/// The same record, streamed ahead of its segment, as committed or not: it takes nothing
/// back. The root may die before the log has it; then the drop did not happen, and
/// this may be the only copy of the rows. The segment takes them back, an own op's entry
/// included. Fails before: the stream did, if it was committed.
#[test]
fn a_streamed_drop_takes_nothing_back_before_the_log_has_it() {
    for committed in [false, true] {
        streamed_drop_then_its_segment(committed);
    }
}

fn streamed_drop_then_its_segment(committed: bool) {
    let meta = Meta::open_in_memory().unwrap();
    let a = vec![create("a", ino(1), 10), completed(rid(1))];
    let b = vec![create("b", ino(2), 11), completed(rid(2))];
    meta.install_streamed_committed(1, HOLDER, 1, 2, &a, true, (0, 0))
        .unwrap();
    meta.install_streamed_committed(1, HOLDER, 3, 4, &b, false, (0, 0))
        .unwrap();
    // Node 2's own op (a shadow its reply installed), adopted by the stream.
    let c = vec![create("c", ino(3), 12), completed(rid(3))];
    assert!(meta
        .install_shadow_committed(
            rid(3),
            1,
            0,
            &create_op("c", ino(3)),
            &Default::default(),
            &c,
            true,
        )
        .unwrap()
        .installed());
    meta.install_streamed_committed(1, HOLDER, 5, 6, &c, true, (0, 0))
        .unwrap();
    assert!(meta.has_outstanding_speculation());

    let drop_tx = vec![
        drop_held_rec(vec![(1, 1), (1, 3), (1, 5)]),
        LogRecord::Refused {
            rid: rid(9),
            code: constellation_types::Code::Io,
        },
    ];
    meta.install_streamed_committed(1, HOLDER, 7, 8, &drop_tx, committed, (0, 0))
        .unwrap();
    for (name, first) in [("a", 1), ("b", 3), ("c", 5)] {
        assert!(meta.lookup(ROOT_INO, name).unwrap().is_some(), "{name}");
        assert!(!meta.number_dropped_for_tests(1, first), "{name}");
    }
    apply_rows(&meta, 1, 1, 8, &[7, 8], &drop_tx);
    for (name, first) in [("a", 1), ("b", 3), ("c", 5)] {
        assert!(meta.lookup(ROOT_INO, name).unwrap().is_none(), "{name}");
        assert!(meta.number_dropped_for_tests(1, first), "{name}");
    }
    assert!(
        meta.pending_replays().unwrap().is_empty(),
        "{:?}",
        meta.pending_replays().unwrap()
    );
    assert!(!meta.has_outstanding_speculation());
}

/// The holder has applied its drop and goes on: a new file under the name of the dropped
/// one, then a change of that file. Both reach a member that has not read the drop's
/// segment yet (as a rule they wait for it). Once the log is there, the member has
/// what a node has that only read the log; also if it started again in between.
#[test]
fn rows_streamed_over_a_dropped_row_end_as_the_log_says() {
    let old = vec![create("a", ino(1), 10), completed(rid(1))];
    let kept = vec![create("b", ino(2), 11), completed(rid(2))];
    let dropped = vec![drop_held_rec(vec![(1, 1)])];
    let new = vec![create("a", ino(4), 14), completed(rid(4))];
    let change = LogRecord::Setattr {
        ino: ino(4),
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 15,
    };
    let change = vec![change, completed(rid(5))];
    let log = |meta: &Meta| {
        apply_rows(meta, 1, 1, 5, &[5], &dropped);
        apply_rows(
            meta,
            2,
            1,
            9,
            &[3, 4, 6, 7, 8, 9],
            &[&kept[..], &new, &change].concat(),
        );
    };
    let fresh = Meta::open_in_memory().unwrap();
    log(&fresh);
    for restarts in [false, true] {
        let mut meta = Meta::open_in_memory().unwrap();
        streamed(&meta, 1, 1, 2, &old);
        streamed(&meta, 1, 3, 4, &kept);
        streamed(&meta, 1, 5, 5, &dropped);
        streamed(&meta, 1, 6, 7, &new);
        streamed(&meta, 1, 8, 9, &change);
        if restarts {
            meta = meta.fork_for_tests().unwrap();
        }
        log(&meta);
        assert_eq!(
            meta.dump_replicated().unwrap(),
            fresh.dump_replicated().unwrap()
        );
        assert!(!meta.has_outstanding_speculation(), "{restarts}");
    }
}

/// A backup's tail: the record, appended, changes nothing (ADR-59 part B, D1:
/// the drop is decided when the log carries it, and a holder deposed before
/// that leaves the rows it named to re-ship). The segment that carries it
/// turns the tail transactions of the identities it names into holes, whether
/// named by their place or by their `TailOf`; the acknowledgement stays
/// contiguous.
#[test]
fn an_appended_rolled_back_record_turns_the_tail_transactions_into_holes() {
    let meta = Meta::open_in_memory().unwrap();
    let tx = |first: u64, last: u64, records: Vec<LogRecord>| BackupTx {
        first,
        last,
        records,
        origin: (0, 0),
    };
    meta.backup_append(
        2,
        &[
            tx(1, 2, vec![create("a", ino(1), 10), completed(rid(1))]),
            tx(
                3,
                4,
                vec![
                    LogRecord::TailOf {
                        epoch: 1,
                        jseq: 7,
                        last: 7,
                    },
                    create("b", ino(2), 11),
                    completed(rid(2)),
                ],
            ),
            tx(5, 6, vec![create("c", ino(3), 12), completed(rid(3))]),
        ],
    )
    .unwrap();
    meta.backup_append(
        2,
        &[tx(
            7,
            8,
            vec![
                drop_held_rec(vec![(2, 1), (1, 7)]),
                LogRecord::Refused {
                    rid: rid(9),
                    code: constellation_types::Code::Io,
                },
            ],
        )],
    )
    .unwrap();
    let shape = |meta: &Meta| {
        meta.backup_tail(2)
            .unwrap()
            .iter()
            .map(|t| (t.first, t.last, t.records.len()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        shape(&meta),
        vec![(1, 2, 2), (3, 4, 3), (5, 6, 2), (7, 8, 2)],
        "the appended record holes nothing"
    );
    let seg = vec![
        drop_held_rec(vec![(2, 1), (1, 7)]),
        LogRecord::Refused {
            rid: rid(9),
            code: constellation_types::Code::Io,
        },
    ];
    apply_rows(&meta, 1, 2, 8, &[7, 8], &seg);
    assert_eq!(
        shape(&meta),
        vec![(1, 2, 0), (3, 4, 0), (5, 6, 2), (7, 8, 2)],
        "the record in the log holes them"
    );
    assert_eq!(meta.backup_acked(2).unwrap(), 8, "contiguous still");
}

/// A `DropHeld` record that reaches a member on an uncommitted stream (an
/// epoch hold's tip, a lone tenure's) retracts nothing: the dropping holder
/// may be deposed or dead before the transaction commits, and the member's
/// copy alone may carry the row (its client was told it is committed). The
/// log's segment that carries the record retracts it then.
#[test]
fn an_uncommitted_rolled_back_record_retracts_nothing_until_the_log_carries_it() {
    let meta = Meta::open_in_memory().unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        create("a", ino(1), 10),
        completed(rid(1)),
    ];
    meta.install_streamed_committed(2, HOLDER, 1, 3, &reship, true, (0, 0))
        .unwrap();
    meta.member_copy_put_rows(
        1,
        1,
        &[mtx(
            3,
            3,
            RowCommit::ROOT_GROUP,
            vec![create("a", ino(1), 10), completed(rid(1))],
        )],
    )
    .unwrap();
    let drop_tx = vec![
        drop_held_rec(vec![(1, 3)]),
        LogRecord::Refused {
            rid: rid(9),
            code: constellation_types::Code::Io,
        },
    ];
    // The uncommitted stream: nothing is given up.
    meta.install_streamed_committed(2, HOLDER, 4, 5, &drop_tx, false, (0, 0))
        .unwrap();
    assert!(meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(
        meta.member_copy_carries(rid(1)).unwrap(),
        "the member's copy still carries the row"
    );
    // The log carries the record: now.
    apply_rows(&meta, 1, 2, 5, &[4, 5], &drop_tx);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
    assert!(!meta.member_copy_carries(rid(1)).unwrap());
}

fn streamed(meta: &Meta, epoch: u64, first: u64, last: u64, recs: &[LogRecord]) {
    meta.install_streamed_committed(epoch, HOLDER, first, last, recs, true, (0, 0))
        .unwrap();
}

/// Plan 46 M1.4 step 4 (review SHOULD-1): a claim that proves its
/// predecessor's tenure has no tail proves it of *that epoch only*: an older
/// epoch's committed copy may still ride a tail a later claim fetches (plan
/// 43 D2), so it stays; the proven epoch's own copy is the only one left and
/// strands.
#[test]
fn a_no_tail_proof_strands_only_the_epoch_it_names() {
    let meta = Meta::open_in_memory().unwrap();
    let old = vec![create("old", ino(1), 10), completed(rid(1))];
    let proven = vec![create("proven", ino(2), 11), completed(rid(2))];
    streamed(&meta, 1, 1, 1, &old);
    streamed(&meta, 2, 1, 1, &proven);
    let marker = [LogRecord::TailFollowsThrough {
        prev_epoch: 2,
        through: 0,
    }];
    meta.apply_segment_rows(1, 3, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(queued[0].rid, rid(2));
    assert!(meta.lookup(ROOT_INO, "old").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "proven").unwrap().is_none());
}

/// Plan 46 M1.4 step 4 (review SHOULD-3): a self-sealed holder re-claiming
/// its own epoch re-ships its tail over several segments. The copies the
/// first segment passes without naming stay until the re-ship names them (a
/// later segment's `TailOf`): rolled back at the first and re-applied at the
/// second they would vanish for a while, and a copy without a `Completed`
/// rid would never come back.
#[test]
fn a_reship_spanning_segments_keeps_the_copies_it_has_not_named_yet() {
    let meta = Meta::open_in_memory().unwrap();
    let a = vec![create("a", ino(1), 10), completed(rid(1))];
    let b = vec![create("b", ino(2), 11), completed(rid(2))];
    streamed(&meta, 2, 1, 1, &a);
    streamed(&meta, 2, 2, 2, &b);
    // First segment of the re-ship: the marker (the tail reaches seq 2) and
    // the first transaction, behind the old journal's seqs.
    let mut seg1 = vec![
        LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 2,
        },
        LogRecord::TailOf {
            epoch: 2,
            jseq: 1,
            last: 1,
        },
    ];
    seg1.extend(a.iter().cloned());
    apply_rows(&meta, 1, 2, 3, &[3], &seg1);
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_some());
    let mut seg2 = vec![LogRecord::TailOf {
        epoch: 2,
        jseq: 2,
        last: 3,
    }];
    seg2.extend(b.iter().cloned());
    apply_rows(&meta, 2, 2, 4, &[4], &seg2);
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(!meta.has_outstanding_speculation());
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_some());
}

/// ... and a copy past what the marker announced (the sealed prefix) is not
/// waited for.
#[test]
fn a_reship_does_not_wait_for_a_copy_past_the_sealed_prefix() {
    let meta = Meta::open_in_memory().unwrap();
    let a = vec![create("a", ino(1), 10), completed(rid(1))];
    let b = vec![create("b", ino(2), 11), completed(rid(2))];
    streamed(&meta, 2, 1, 1, &a);
    streamed(&meta, 2, 2, 2, &b);
    let mut seg1 = vec![
        LogRecord::TailFollowsThrough {
            prev_epoch: 2,
            through: 1,
        },
        LogRecord::TailOf {
            epoch: 2,
            jseq: 1,
            last: 1,
        },
    ];
    seg1.extend(a.iter().cloned());
    apply_rows(&meta, 1, 2, 3, &[3], &seg1);
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(queued[0].rid, rid(2));
}

/// A `DropHeld` record naming `idents` (ADR-59 part B), with no rids.
fn drop_held_rec(idents: Vec<(u64, u64)>) -> LogRecord {
    LogRecord::DropHeld {
        ino: 0,
        chunks: Vec::new(),
        rolled_back: idents.into_iter().map(|i| (i, None)).collect(),
        fills: Vec::new(),
        queued: Vec::new(),
    }
}

/// A hole that fills the gap of a copy is kept; one for a row the copy holds
/// with records never replaces it (a holder's re-put of the tail may carry
/// the row as a hole). Fails on the parent: the record row was replaced.
#[test]
fn a_filling_hole_never_replaces_a_row_with_records() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, vec![create("c", ino(3), 12)]),
        ],
    );
    // The gap at 2 is filled by a hole; row 3 stays as it is.
    put(
        &meta,
        &[
            mtx(2, 2, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(3, 3, RowCommit::ROOT_GROUP, Vec::new()),
        ],
    );
    assert_eq!(shape(&meta, 1), [(1, 1, true), (2, 2, false), (3, 3, true)]);
}

/// The twin of the above, D2: a transaction the log retired (`DropHeld`)
/// still replaces the row it lands on, with a hole.
#[test]
fn a_retired_rows_hole_still_replaces_a_row_with_records() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[mtx(
            3,
            3,
            RowCommit::ROOT_GROUP,
            vec![create("c", ino(3), 12)],
        )],
    );
    // Epoch 1's row 9 is retired; a row 3 that carries its identity is a
    // retired row's copy and is kept as a hole over what is there.
    apply_rows(&meta, 1, 2, 1, &[1], &[drop_held_rec(vec![(1, 9)])]);
    put(
        &meta,
        &[mtx(
            3,
            3,
            RowCommit::ROOT_GROUP,
            vec![
                LogRecord::TailOf {
                    epoch: 1,
                    jseq: 9,
                    last: 9,
                },
                create("d", ino(4), 13),
            ],
        )],
    );
    assert_eq!(shape(&meta, 1), [(3, 3, false)]);
}

/// S1: a row with records always replaces a stored filler (a record-less span,
/// stored gated), whatever its class: a Singleton row the strand puts for the
/// same key keeps its records. (Fails before: the gated hole stayed, the
/// records were lost.) The reverse order keeps the record row.
#[test]
fn a_row_with_records_replaces_a_filler_of_any_class() {
    for class in [RowCommit::LONE, RowCommit::ROOT_GROUP] {
        let meta = Meta::open_in_memory().unwrap();
        put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new())]);
        assert_eq!(shape(&meta, 1), [(1, 1, false)]);
        put(&meta, &[mtx(1, 1, class, vec![create("a", ino(1), 10)])]);
        assert_eq!(shape(&meta, 1), [(1, 1, true)], "{class:?}");
    }
    // A filler never replaces the row with records.
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[mtx(1, 1, RowCommit::LONE, vec![create("a", ino(1), 10)])],
    );
    put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new())]);
    assert_eq!(shape(&meta, 1), [(1, 1, true)]);
}

/// S2: a namespace rebuild drops the rows with records whose identity the log
/// carries (a `TailOf` of an older epoch) and the fillers below them in the
/// same pass: no copy, no epoch info, no hold stays. (Fails before: the
/// filler stayed until a later pass.)
#[test]
fn a_rebuild_drops_the_fillers_below_the_rows_it_drops() {
    let meta = Meta::open_in_memory().unwrap();
    let foreign = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 7,
            last: 7,
        },
        create("a", ino(1), 10),
    ];
    meta.member_copy_put_rows(
        2,
        3,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, foreign.clone()),
        ],
    )
    .unwrap();
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 3, 2, &[1, 2], &foreign);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(meta.member_copy(2).unwrap(), None);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// S5 (c): fillers below a row with records that stays are kept whatever the
/// log named (the copy stays contiguous to that row, D6); one with no such row
/// above it is refused (copyleak: the highest identity named no longer
/// decides a row with records, so a hole below one must not leave a gap).
#[test]
fn a_filler_the_log_settles_is_refused_only_when_no_row_stays_above_it() {
    let meta = Meta::open_in_memory().unwrap();
    // A re-ship of epoch 1's rows through 2 reached the log.
    reship_of(&meta, 1, 2, create("q", ino(2), 11));
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(3, 3, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(4, 4, RowCommit::ROOT_GROUP, vec![create("r", ino(3), 12)]),
        ],
    );
    assert_eq!(
        shape(&meta, 1),
        [(1, 1, false), (2, 2, false), (3, 3, false), (4, 4, true)]
    );
    let meta = Meta::open_in_memory().unwrap();
    reship_of(&meta, 1, 2, create("q", ino(2), 11));
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, Vec::new()),
        ],
    );
    assert!(meta
        .member_copy_rows(1)
        .unwrap()
        .is_none_or(|(_, r)| r.is_empty()));
}

/// SH1 (a): a rebuild whose log carries one row leaves the filler below a row
/// with records that stays: the copy keeps both, contiguous to its top (what
/// `backup_acked` reads).
#[test]
fn a_rebuild_keeps_the_filler_below_a_row_that_stays() {
    let meta = Meta::open_in_memory().unwrap();
    let foreign = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 7,
            last: 7,
        },
        create("a", ino(1), 10),
    ];
    meta.member_copy_put_rows(
        2,
        3,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, foreign.clone()),
        ],
    )
    .unwrap();
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 3, 2, &[1, 2], &foreign);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    // The carried row left; the filler stays below the row that remains.
    assert_eq!(shape(&meta, 2), [(1, 1, false), (2, 2, true)]);
    let (_, rows) = meta.member_copy_rows(2).unwrap().unwrap();
    assert_eq!(rows.last().map(|r| r.tx.last), Some(2), "the top");
}

/// SH1 (b): an abandon whose `through_known` covers the copy keeps the rows
/// with records at or below it and the holes below the last of them; the
/// holes above it go. (Guards against over-dropping: the holes at 1 and 3
/// stay.)
#[test]
fn an_abandon_keeps_the_holes_below_the_last_kept_row_and_drops_those_above() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, vec![create("a", ino(1), 10)]),
            mtx(3, 3, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(4, 4, RowCommit::ROOT_GROUP, vec![create("b", ino(2), 11)]),
            mtx(5, 5, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(6, 6, RowCommit::ROOT_GROUP, Vec::new()),
        ],
    );
    let marker = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 6,
    }];
    meta.apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    assert_eq!(
        shape(&meta, 1),
        [(1, 1, false), (2, 2, true), (3, 3, false), (4, 4, true)]
    );
}

// ------------------------------------------------ copyleak: level coverage

fn exists(r: Rid) -> LogRecord {
    LogRecord::Refused {
        rid: r,
        code: constellation_types::Code::Exists,
    }
}

/// The member copy of epoch 1 as the `first` seqs of its rows with records.
fn kept(meta: &Meta) -> Vec<u64> {
    meta.member_copy_rows(1)
        .unwrap()
        .map(|(_, rows)| {
            rows.iter()
                .filter(|r| !r.tx.records.is_empty())
                .map(|r| r.tx.first)
                .collect()
        })
        .unwrap_or_default()
}

/// Cause A (1859): the successor's re-ship was installed ahead of the log
/// before this node's backup tail became a member copy; the log segment that
/// carries it skips the installed rows, and its `TailOf` was filtered with
/// them, so nothing named the copy. Fails before: the copy stayed for good.
#[test]
fn a_reship_installed_ahead_still_retires_a_copy_made_after_the_install() {
    let meta = Meta::open_in_memory().unwrap();
    let body = vec![create("a", ino(1), 10), completed(rid(1))];
    let mut reship = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 1,
        last: 1,
    }];
    reship.extend(body.iter().cloned());
    streamed(&meta, 2, 1, 3, &reship);
    put(&meta, &[mtx(1, 2, RowCommit::ROOT_GROUP, body)]);
    assert_eq!(kept(&meta), [1], "the copy exists before the log has it");
    // Nothing is dropped by the install alone (it is not the log).
    apply_rows(&meta, 1, 2, 3, &[1, 2, 3], &reship);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// Cause B (607): a row the claimed tail never held (a refusal nobody
/// answered) lies below the identity the re-ship named. It stays while its
/// rid has no outcome in the log, and goes when the log decides the rid.
#[test]
fn a_row_the_log_decided_goes_though_no_reship_named_it() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[
            mtx(1, 1, RowCommit::ROOT_GROUP, vec![exists(rid(1))]),
            mtx(
                2,
                3,
                RowCommit::ROOT_GROUP,
                vec![create("b", ino(2), 11), completed(rid(2))],
            ),
        ],
    );
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 3,
    }];
    meta.apply_segment_rows(1, 2, 0, &[], &[], &marker, &TouchSet::default())
        .unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 2,
            last: 2,
        },
        create("b", ino(2), 11),
        completed(rid(2)),
    ];
    apply_rows(&meta, 2, 2, 3, &[1, 2, 3], &reship);
    // (The identity named is above the refusal, whose rid the log has not
    // decided: it stays.)
    assert_eq!(kept(&meta), [1]);
    apply_rows(&meta, 3, 2, 4, &[4], &[exists(rid(1))]);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
}

fn out_of_order_rows() -> (
    Vec<LogRecord>,
    Vec<LogRecord>,
    Vec<LogRecord>,
    Vec<LogRecord>,
) {
    let a = vec![create("a", ino(1), 10), completed(rid(1))];
    let b = vec![create("b", ino(2), 11), completed(rid(2))];
    let mut named_a = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 1,
        last: 1,
    }];
    named_a.extend(a.iter().cloned());
    let mut named_b = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 2,
        last: 2,
    }];
    named_b.extend(b.iter().cloned());
    (a, b, named_a, named_b)
}

/// MUST-2 (the decisive negative): a re-ship is journaled in order but ships
/// in no order, so the log may name `(1, 2)` while `(1, 1)` (a row whose
/// upload is pending) is not in it. The copy of the acknowledged row 1 is
/// the last one but the successor's: it stays, and only its own identity
/// retires it. (`member_copy.rs`'s `a_covered_hole_goes_with_the_last_row_above_it`
/// is the same on the other side: row 1 stays when `(1, 3)` is named.)
#[test]
fn an_out_of_order_reship_keeps_the_copy_of_the_lower_identity() {
    let (_, _, named_a, named_b) = out_of_order_rows();
    let meta = Meta::open_in_memory().unwrap();
    let keys = deposed_with_two_rows(&meta);
    assert_eq!(meta.read_hold_stats().holds, 2);
    apply_rows(&meta, 1, 2, 3, &[3, 4, 5], &named_b);
    assert_eq!(kept(&meta), [1], "row 2 is carried, row 1 is not");
    assert!(meta.member_copy_touches(&keys[0]), "its hold stays");
    assert!(!meta.member_copy_touches(&keys[1]));
    apply_rows(&meta, 2, 2, 6, &[6, 7, 8], &named_a);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// ... at put time: the copy is made after the out-of-order segment.
/// (Fails before: the put refused the row, the highest identity named being
/// above it.)
#[test]
fn a_copy_made_after_an_out_of_order_reship_is_kept() {
    let (a, _, _, named_b) = out_of_order_rows();
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 3, &[3, 4, 5], &named_b);
    put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, a)]);
    assert_eq!(kept(&meta), [1]);
}

/// A copy made after the log named its own identity is not kept (the fact
/// is the identity's, so the exact test holds at put time as well).
#[test]
fn a_copy_made_after_the_log_named_its_identity_is_not_kept() {
    let (_, b, _, named_b) = out_of_order_rows();
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 3, &[3, 4, 5], &named_b);
    put(&meta, &[mtx(2, 2, RowCommit::ROOT_GROUP, b)]);
    assert!(kept(&meta).is_empty(), "{:?}", kept(&meta));
}

/// ... and at a rebuild whose log names `(1, 2)` only. (Fails before: the
/// rebuild dropped the only copy of row 1.)
#[test]
fn a_rebuild_whose_log_names_a_higher_identity_keeps_the_copy() {
    let (a, _, _, named_b) = out_of_order_rows();
    let meta = Meta::open_in_memory().unwrap();
    put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, a)]);
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 2, 3, &[3, 4, 5], &named_b);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(kept(&meta), [1]);
}

/// A gated row with records, below a named identity, whose rid the log has
/// not decided stays (T2's refusal counterpart, S4d); a rid this node's own
/// journal completed (position of its own seq, not the log's) is not the
/// log's outcome either.
#[test]
fn an_own_unshipped_outcome_is_not_the_logs() {
    let meta = Meta::open_in_memory().unwrap();
    holder_create(&meta, RowCommit::ROOT_GROUP, "own", 7, 1);
    assert!(!meta.outcome_from_log(rid(1)).unwrap());
    put(
        &meta,
        &[mtx(
            1,
            2,
            RowCommit::ROOT_GROUP,
            vec![create("own", ino(7), 10), completed(rid(1))],
        )],
    );
    let named = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 5,
            last: 5,
        },
        create("z", ino(9), 12),
        completed(rid(9)),
    ];
    apply_rows(&meta, 1, 2, 2, &[1, 2, 3], &named);
    assert_eq!(kept(&meta), [1]);
}

/// The level rule by the applied position of the copy's own epoch: a copy
/// put after the epoch's segments passed it (nothing said so at put time) is
/// dropped by the next segment, whatever it carries.
#[test]
fn a_copy_the_own_epochs_log_passed_is_dropped_by_the_next_segment() {
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 1, 3, &[3], &[create("x", ino(8), 13)]);
    put(
        &meta,
        &[mtx(
            3,
            3,
            RowCommit::ROOT_GROUP,
            vec![create("c", ino(3), 12), completed(rid(3))],
        )],
    );
    assert_eq!(kept(&meta), [3]);
    apply_rows(&meta, 2, 1, 0, &[], &[]);
    assert_eq!(meta.member_copy(1).unwrap(), None);
}

/// F1 with an installed-ahead marker: the rules that read a marker run for
/// it too (a row past `through` goes).
#[test]
fn an_installed_ahead_marker_still_runs_the_marker_rules() {
    let meta = Meta::open_in_memory().unwrap();
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 1,
    }];
    streamed(&meta, 2, 1, 1, &marker);
    put(
        &meta,
        &[
            mtx(
                1,
                1,
                RowCommit::ROOT_GROUP,
                vec![create("a", ino(1), 10), completed(rid(1))],
            ),
            mtx(
                2,
                2,
                RowCommit::ROOT_GROUP,
                vec![create("b", ino(2), 11), completed(rid(2))],
            ),
        ],
    );
    apply_rows(&meta, 1, 2, 1, &[1], &marker);
    assert_eq!(kept(&meta), [1], "the row past through is dropped");
}

/// An epoch the segment abandons keeps the abandon rules even for a row the
/// log decided in that same segment: not queued (its rid is the log's), and
/// not counted as carried by a re-ship.
#[test]
fn an_abandoned_epochs_decided_row_is_not_counted_as_carried() {
    let meta = Meta::open_in_memory().unwrap();
    put(
        &meta,
        &[mtx(
            1,
            1,
            RowCommit::ROOT_GROUP,
            vec![create("a", ino(1), 10), completed(rid(1))],
        )],
    );
    let seg = vec![
        LogRecord::GroupAbandoned {
            epoch: 1,
            gen: 0,
            through_known: 0,
        },
        completed(rid(1)),
    ];
    let applied = apply_seg(&meta, 1, 2, 0, &[], &seg);
    assert_eq!(applied.member.retired, 0);
    assert_eq!(applied.member.abandoned, 0);
    assert_eq!(meta.member_copy(1).unwrap(), None);
    assert!(meta.pending_replays().unwrap().is_empty());
}

fn apply_seg(
    meta: &Meta,
    seq: u64,
    epoch: u64,
    through: u64,
    rows: &[u64],
    recs: &[LogRecord],
) -> constellation_meta::SegmentApplied {
    meta.apply_segment_rows(seq, epoch, through, rows, &[], recs, &TouchSet::default())
        .unwrap()
}

/// MUST-1 (Opus): a hole at or below the highest identity the log named stays
/// while a row with records stays above it, at put time and at a rebuild, so
/// the copy is contiguous and `backup_acked` reaches the acknowledged rows
/// past it; one with no such row above it is refused. (Fails before: the
/// holes were refused and the copy was {2, 4}.)
#[test]
fn a_hole_below_a_row_that_stays_is_kept_at_put_and_at_rebuild() {
    let (a, b, _, _) = out_of_order_rows();
    let named_5 = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 5,
            last: 5,
        },
        create("z", ino(9), 12),
        completed(rid(9)),
    ];
    let rows = |a: &[LogRecord], b: &[LogRecord]| {
        vec![
            mtx(1, 1, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(2, 2, RowCommit::ROOT_GROUP, a.to_vec()),
            mtx(3, 3, RowCommit::ROOT_GROUP, Vec::new()),
            mtx(4, 4, RowCommit::ROOT_GROUP, b.to_vec()),
            mtx(5, 5, RowCommit::ROOT_GROUP, Vec::new()),
        ]
    };
    let want = [(1, 1, false), (2, 2, true), (3, 3, false), (4, 4, true)];
    // put time
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 3, &[3, 4, 5], &named_5);
    put(&meta, &rows(&a, &b));
    assert_eq!(shape(&meta, 1), want, "put");
    // rebuild
    let meta = Meta::open_in_memory().unwrap();
    put(&meta, &rows(&a, &b));
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 2, 3, &[3, 4, 5], &named_5);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(shape(&meta, 1), want, "rebuild");
}

/// S1 (Opus): an adopted transaction decides one rid. A second outcome, or
/// one of another rid, would stay at position 0 ("the log's") with no log
/// behind it, so it is refused before anything is journaled.
#[test]
fn an_adopted_transaction_with_a_stray_outcome_is_refused() {
    let meta = Meta::open_in_memory().unwrap();
    let two = [
        create("a", ino(1), 10),
        completed(rid(1)),
        completed(rid(2)),
    ];
    assert!(meta.apply_adopted_records(&two, Some(rid(1))).is_err());
    let other = [create("b", ino(2), 11), completed(rid(3))];
    assert!(meta.apply_adopted_records(&other, Some(rid(1))).is_err());
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
    assert!(!meta.outcome_from_log(rid(2)).unwrap());
    let ok = [create("c", ino(3), 12), completed(rid(4))];
    meta.apply_adopted_records(&ok, Some(rid(4))).unwrap();
    assert!(
        !meta.outcome_from_log(rid(4)).unwrap(),
        "stamped at its own seq"
    );
}

/// S2a (Opus): the F1 note side. A marker installed ahead of the log, then
/// applied: its `TailFollowsThrough` is noted from the unfiltered records, so
/// a copy made afterwards past `through` is refused at put time.
#[test]
fn an_installed_ahead_markers_through_is_noted_for_a_later_copy() {
    let meta = Meta::open_in_memory().unwrap();
    let marker = vec![LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 1,
    }];
    streamed(&meta, 2, 1, 1, &marker);
    apply_rows(&meta, 1, 2, 1, &[1], &marker);
    let row = |n: u64| {
        mtx(
            n,
            n,
            RowCommit::ROOT_GROUP,
            vec![create(&format!("f{n}"), ino(n), 10), completed(rid(n))],
        )
    };
    put(&meta, &[row(1), row(2)]);
    assert_eq!(kept(&meta), [1], "row 2 is past through");
}

/// S2b (Opus): a re-ship with no outcome record, installed ahead and then
/// applied, is named for a copy made afterwards.
#[test]
fn an_installed_ahead_reship_without_an_outcome_is_named_for_a_later_copy() {
    let meta = Meta::open_in_memory().unwrap();
    let reship = vec![
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        create("c", ino(3), 12),
    ];
    streamed(&meta, 2, 1, 2, &reship);
    apply_rows(&meta, 1, 2, 2, &[1, 2], &reship);
    put(
        &meta,
        &[mtx(
            3,
            3,
            RowCommit::ROOT_GROUP,
            vec![create("c", ino(3), 12)],
        )],
    );
    assert!(kept(&meta).is_empty(), "{:?}", kept(&meta));
}

/// S6c (Opus): an installed-ahead `TailFollows` is seen by rule 4 (an archive
/// row of the named epoch stays for its re-ship), and an installed-ahead
/// `GroupAbandoned` queues the copy exactly once, also when the segment is
/// applied again.
#[test]
fn installed_ahead_markers_run_rules_four_and_the_abandon() {
    let meta = Meta::open_in_memory().unwrap();
    let body = vec![create("a", ino(1), 10), completed(rid(1))];
    let marker = vec![LogRecord::TailFollows { prev_epoch: 1 }];
    streamed(&meta, 2, 1, 1, &marker);
    put(&meta, &[mtx(1, 1, RowCommit::ARCHIVE, body.clone())]);
    apply_rows(&meta, 1, 2, 1, &[1], &marker);
    assert_eq!(kept(&meta), [1], "a named tail keeps the archive row");

    let meta = Meta::open_in_memory().unwrap();
    let mut row = mtx(1, 1, RowCommit::ROOT_GROUP, body);
    row.rid = Some(rid(1));
    row.op = Some(create_op("a", ino(1)));
    put(&meta, &[row]);
    let abandon = vec![LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known: 0,
    }];
    streamed(&meta, 2, 1, 1, &abandon);
    let applied = apply_seg(&meta, 1, 2, 1, &[1], &abandon);
    assert_eq!(applied.member.abandoned, 1);
    apply_seg(&meta, 1, 2, 1, &[1], &abandon);
    assert_eq!(meta.pending_replays().unwrap().len(), 1);
}

/// S6e (Opus): across a restart the fact is present if and only if the copy
/// is gone (one transaction).
#[test]
fn the_fact_and_the_dropped_copy_survive_a_restart_together() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    let body = vec![create("a", ino(1), 10)];
    let named = {
        let mut v = vec![LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        }];
        v.extend(body.iter().cloned());
        v
    };
    {
        let meta = Meta::open(&db).unwrap();
        put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, body.clone())]);
        apply_rows(&meta, 1, 2, 2, &[1, 2], &named);
        assert!(kept(&meta).is_empty());
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(kept(&meta).is_empty());
    put(&meta, &[mtx(1, 1, RowCommit::ROOT_GROUP, body)]);
    assert!(kept(&meta).is_empty(), "the fact is still there");
}

/// R-MUST-1 (Opus): a single row in the middle of the copy that the log
/// carries by its identity, or by its rid's outcome, is a span, not a gap: the
/// copy stays {1 rec, 2 hole, 3 rec}, contiguous for `backup_acked`, at put
/// time and at a rebuild. (Fails before: the copy was {1, 3}.)
#[test]
fn a_carried_row_in_the_middle_of_the_copy_stays_a_span() {
    let body = |n: u64| vec![create(&format!("f{n}"), ino(n), 10), completed(rid(n))];
    let rows = || -> Vec<_> {
        (1..=3)
            .map(|n| mtx(n, n, RowCommit::ROOT_GROUP, body(n)))
            .collect()
    };
    let want = [(1, 1, true), (2, 2, false), (3, 3, true)];
    let mut named = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 2,
        last: 2,
    }];
    named.extend(body(2));
    // by identity: put after the segment
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 3, &[4, 5, 6], &named);
    put(&meta, &rows());
    assert_eq!(shape(&meta, 1), want, "identity, put");
    // by identity: rebuild
    let meta = Meta::open_in_memory().unwrap();
    put(&meta, &rows());
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 2, 3, &[4, 5, 6], &named);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(shape(&meta, 1), want, "identity, rebuild");
    // by the log's outcome for its rid (no identity named)
    let decided = vec![completed(rid(2))];
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 1, &[4], &decided);
    put(&meta, &rows());
    assert_eq!(shape(&meta, 1), want, "outcome, put");
    let meta = Meta::open_in_memory().unwrap();
    put(&meta, &rows());
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 2, 1, &[4], &decided);
    meta.replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();
    assert_eq!(shape(&meta, 1), want, "outcome, rebuild");
    // with no row with records above it, the span goes
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 3, &[4, 5, 6], &named);
    put(&meta, &rows()[..2]);
    assert_eq!(shape(&meta, 1), [(1, 1, true)], "nothing above");
    // ... also when only the log's outcome carried the row (no identity
    // named, so the highest identity passed nothing)
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 2, 1, &[4], &decided);
    put(&meta, &rows()[..2]);
    assert_eq!(shape(&meta, 1), [(1, 1, true)], "nothing above, by outcome");
}

// ------------------------------------------- b677: a deposition seals its tenure

/// The copy's spans are contiguous from its oldest row to its tip (what a
/// claim that takes the copy as its tail needs).
fn assert_contiguous(meta: &Meta, epoch: u64) -> Vec<BackupTx> {
    let (_, txs) = meta.member_copy(epoch).unwrap().expect("a member copy");
    assert!(!txs.is_empty());
    let mut prev: Option<u64> = None;
    for t in &txs {
        if let Some(p) = prev {
            assert_eq!(t.first, p + 1, "a gap in the copy: {txs:?}");
        }
        prev = Some(t.last);
    }
    txs
}

/// b677: the deposition strand that kept committed rows of epoch 1 as the
/// member copy seals epoch 1 in the same transaction: the tenure is never
/// revived over a journal that no longer holds its rows.
#[test]
fn a_deposition_strand_seals_the_epoch_of_the_rows_it_copies() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    assert_eq!(meta.backup_sealed_epoch().unwrap(), 0);
    let syncs = meta.sync_count();
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(stranded.member_copied, 1);
    assert_eq!(stranded.member_copied_epoch, 1);
    assert_eq!(meta.backup_sealed_epoch().unwrap(), 1);
    assert!(
        meta.sync_count() > syncs,
        "the seal is on stable storage before the strand returns"
    );
}

/// A lone row is replayed by rid, kept nowhere: nothing ends the tenure.
#[test]
fn a_deposition_strand_of_lone_rows_seals_nothing() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::LONE, "a", 1, 1);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(stranded.locals, 1);
    assert_eq!(stranded.member_copied_epoch, 0);
    assert_eq!(meta.backup_sealed_epoch().unwrap(), 0);
    assert!(meta.member_copy(1).unwrap().is_none());
}

/// The seal never goes down: a node that sealed a higher epoch (a hold
/// transferee's, a refused stream's) keeps it.
#[test]
fn a_deposition_strand_never_lowers_the_seal() {
    let meta = Meta::open_in_memory().unwrap();
    meta.backup_seal(5).unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    meta.strand_deposed(2).unwrap();
    assert_eq!(meta.backup_sealed_epoch().unwrap(), 5);
}

/// The seal is the highest epoch of the rows kept, not the floor below the
/// new epoch (`lost_floor` can exceed the tenure's epoch + 1).
#[test]
fn the_seal_is_the_epoch_of_the_rows_not_the_floor() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_deposed(4).unwrap();
    assert_eq!(stranded.member_copied_epoch, 1);
    assert_eq!(meta.backup_sealed_epoch().unwrap(), 1);
}

/// Review M1: GROUP, LONE, GROUP: the lone row is queued for replay and
/// leaves a record-less span, so the copy has no gap.
#[test]
fn a_copy_with_a_lone_row_between_group_rows_is_contiguous() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    holder_create(&meta, RowCommit::LONE, "b", 2, 2);
    holder_create(&meta, RowCommit::ROOT_GROUP, "c", 3, 3);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!((stranded.member_copied, stranded.locals), (2, 1));
    let txs = assert_contiguous(&meta, 1);
    assert_eq!(txs.len(), 3);
    assert!(
        txs[1].records.is_empty(),
        "the lone row's span holds no records"
    );
    assert_eq!(
        meta.pending_replays()
            .unwrap()
            .iter()
            .map(|q| q.rid)
            .collect::<Vec<_>>(),
        vec![rid(2)]
    );
    // And a claim can adopt it as a tail in one append.
    let adopter = Meta::open_in_memory().unwrap();
    assert!(matches!(
        adopter.backup_adopt(1, &txs).unwrap(),
        constellation_meta::TailAppend::Held
    ));
}

/// Review M1: GROUP, a delegate's appended row (kept in its generation's
/// copy), GROUP: the epoch's copy has no gap where it stood.
#[test]
fn a_copy_with_a_delegates_appended_row_between_group_rows_is_contiguous() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
    meta.apply_delegate_tx(
        &[create("d", ino(9), 11), completed(rid(9))],
        Some(rid(9)),
        5,
        1,
        Position::ZERO,
    )
    .unwrap();
    holder_create(&meta, RowCommit::ROOT_GROUP, "c", 3, 3);
    meta.set_holder_epoch(0);
    let stranded = meta.strand_deposed(2).unwrap();
    assert_eq!(
        (stranded.member_copied, stranded.deleg_member_copied),
        (2, 1)
    );
    let txs = assert_contiguous(&meta, 1);
    assert_eq!(txs.len(), 3);
}

/// Review S3 / crash safety: the strand fails after its commit (before the
/// sync): the copy and the seal stand together, never the copy alone.
#[test]
fn a_strand_that_fails_after_its_commit_leaves_the_copy_and_the_seal_together() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    {
        let meta = Meta::open(&db).unwrap();
        meta.set_holder_epoch(1);
        holder_create(&meta, RowCommit::ROOT_GROUP, "a", 1, 1);
        meta.set_holder_epoch(0);
        constellation_meta::fail_next_strand_after_commit_on_this_thread_for_tests();
        assert!(meta.strand_deposed(2).is_err());
        assert!(meta.member_copy(1).unwrap().is_some());
        assert_eq!(
            meta.backup_sealed_epoch().unwrap(),
            1,
            "sealed with the copy"
        );
        meta.close().unwrap();
    }
    let meta = Meta::open(&db).unwrap();
    assert!(meta.member_copy(1).unwrap().is_some());
    assert_eq!(
        meta.backup_sealed_epoch().unwrap(),
        1,
        "loaded after a restart"
    );
}

/// b677 sibling S7 (delegation, no fix): a deposed root's append of a
/// delegate's row is kept as the member copy of its generation and the
/// generation's index retracts below it; the root that holds the lease again
/// appends the delegate's re-stream of the same index exactly once, under the
/// new epoch, and the row is in the namespace. (The own-epoch seal of the
/// deposition strand is not involved: the copy of the generation is read by
/// the next root's `DelegSeal`, not by a claim of epoch 1.)
#[test]
fn a_deposed_roots_generation_copy_is_appended_again_by_exact_index() {
    let meta = Meta::open_in_memory().unwrap();
    deposed_with_a_delegate_row(&meta);
    assert_eq!(
        meta.log_stream_idx(5).unwrap(),
        0,
        "retracted below the row"
    );
    assert_eq!(
        meta.backup_sealed_epoch().unwrap(),
        0,
        "no own gated row: no seal"
    );
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_none());
    meta.set_holder_epoch(2);
    meta.apply_delegate_tx(
        &[create("a", ino(2), 11), completed(rid(2))],
        Some(rid(2)),
        5,
        1,
        Position::ZERO,
    )
    .unwrap();
    assert_eq!(meta.log_stream_idx(5).unwrap(), 1);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    let appended = meta
        .journal_txs_from(1, usize::MAX)
        .unwrap()
        .iter()
        .flat_map(|t| t.records.iter())
        .filter(|r| matches!(r, LogRecord::Create { name, .. } if name == "a"))
        .count();
    assert_eq!(appended, 1, "appended once");
}

/// What this node knows of an epoch it is a member of, and what it queued.
fn judged(meta: &Meta) -> (Vec<(u64, u64)>, Vec<Rid>) {
    let rows = meta.member_copy_rows(1).unwrap().map_or(vec![], |c| c.1);
    let queued = meta.pending_replays().unwrap();
    let kept = rows.iter().map(|r| (r.tx.first, r.tx.last)).collect();
    (kept, queued.iter().map(|q| q.rid).collect())
}

/// The position a marker of `epoch` brings the log to.
fn pos(epoch: u64) -> constellation_meta::JournalPos {
    constellation_meta::JournalPos { epoch, jseq: 0 }
}

/// The claimant of epoch 2 ended after its marker landed and before its gate
/// (`restarts`: its process too). Whoever claims next, another node or itself
/// (`own` claims in a row, only the last with a gate), it has done to its member
/// copies, its committed entries and its queue what a node that applied the
/// markers did.
#[test]
fn a_claimant_is_judged_by_its_own_marker_as_every_replica() {
    let follows = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let abandoned = |through_known| LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known,
    };
    let cases = [
        (vec![follows(1, 0)], 0, 0),
        (vec![follows(1, 2)], 2, 0),
        (vec![abandoned(0)], 0, 4),
        (vec![abandoned(2)], 2, 2),
        (vec![], 3, 0),
    ];
    for (marker, kept, replays) in cases {
        for (restarts, own) in [(false, 0), (true, 0), (false, 1), (true, 1), (true, 2)] {
            let at = format!("{marker:?}, restarts {restarts}, own claims {own}");
            let dir = tempfile::tempdir().unwrap();
            let db = dir.path().join("m.db");
            let mut claimant = Meta::open(&db).unwrap();
            let replica = Meta::open_in_memory().unwrap();
            for meta in [&claimant, &replica] {
                let row = |n: u64, class| {
                    let records = vec![create(&format!("f{n}"), ino(n), 10), completed(rid(n))];
                    mtx(n, n, class, records)
                };
                let group = RowCommit::ROOT_GROUP;
                let archive = row(4, RowCommit::ARCHIVE);
                put(
                    meta,
                    &[row(1, group), row(2, group), row(3, group), archive],
                );
            }
            claimant.ack_own_marker(1, pos(2), &marker).unwrap();
            apply_rows(&replica, 1, 2, 0, &[], &marker);
            for epoch in 3..3 + own.max(1) {
                if restarts {
                    claimant.close().unwrap();
                    drop(claimant);
                    claimant = Meta::open(&db).unwrap();
                }
                // (It names a tail, so it settles no older epoch.)
                let next = [follows(epoch - 1, 1)];
                apply_rows(&replica, epoch - 1, epoch, 0, &[], &next);
                if own == 0 {
                    apply_rows(&claimant, epoch - 1, epoch, 0, &[], &next);
                    continue;
                }
                let landed = claimant.ack_own_marker(epoch - 1, pos(epoch), &next);
                landed.unwrap();
                if epoch == 2 + own {
                    takeover_with_marker(&claimant, epoch, &next);
                }
            }
            let (rows, queued) = judged(&replica);
            assert_eq!((rows.len(), queued.len()), (kept, replays), "premise, {at}");
            assert_eq!(judged(&claimant), (rows, queued), "{at}");
            for seq in 1..=1 + own {
                let key = format!("own_marker:{seq:020}");
                assert_eq!(claimant.kv_get(&key).unwrap(), None, "judged once, {at}");
            }
        }
    }
}

/// A gate that ran leaves no marker behind to be judged by again, also if there
/// was nothing to strand. A marker below the applied epoch is fenced.
#[test]
fn a_gate_that_ran_leaves_no_marker_of_its_own() {
    let meta = Meta::open_in_memory().unwrap();
    let kept = |seq: u64| {
        let r = meta.kv_get(&format!("own_marker:{seq:020}"));
        !matches!(r, Ok(None))
    };
    let marker = [LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 0,
    }];
    meta.ack_own_marker(1, pos(2), &marker).unwrap();
    assert!(kept(1));
    takeover_with_marker(&meta, 2, &marker);
    assert!(!kept(1));
    apply_rows(&meta, 2, 4, 0, &[], &[]);
    meta.ack_own_marker(3, pos(3), &marker).unwrap();
    assert!(!kept(3));
}

/// Rows of the claimant's own journal, answered to their clients: those past
/// what the tail of epoch 1 is said to reach were committed all the same, and an
/// operator's abandon queues them for replay. None may be taken for settled by
/// the marker before the abandon was judged, whoever judges: the gate, another
/// node's or its own next claim, a rebuild before that.
#[test]
fn rows_of_the_journal_an_own_marker_abandons_are_queued_whoever_judges() {
    let follows = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let abandoned = |through_known| LogRecord::GroupAbandoned {
        epoch: 1,
        gen: 0,
        through_known,
    };
    // (The rows are at 1, 3 and 5 of the journal.)
    let markers = [
        (vec![follows(1, 2), abandoned(2)], vec![rid(2), rid(3)]),
        (vec![abandoned(0)], vec![rid(1), rid(2), rid(3)]),
    ];
    for (marker, lost) in &markers {
        for who in ["gate", "another node", "own claim", "rebuild"] {
            let at = format!("{marker:?}, {who}");
            let meta = Meta::open_in_memory().unwrap();
            meta.set_holder_epoch(1);
            for n in 1..=3 {
                holder_create(&meta, RowCommit::ROOT_GROUP, &format!("f{n}"), n, n);
            }
            meta.set_holder_epoch(0);
            meta.ack_own_marker(1, pos(2), marker).unwrap();
            let next = [follows(2, 1)];
            match who {
                "gate" => takeover_with_marker(&meta, 2, marker),
                "own claim" => {
                    meta.ack_own_marker(2, pos(3), &next).unwrap();
                    takeover_with_marker(&meta, 3, &next);
                }
                _ => {
                    if who == "rebuild" {
                        let side = Meta::open_in_memory().unwrap();
                        apply_rows(&side, 1, 2, 0, &[], marker);
                        meta.replace_ns_from_rebuilt(&side, &Default::default())
                            .unwrap();
                    }
                    apply_rows(&meta, 2, 3, 0, &[], &next);
                }
            }
            let (kept, queued) = judged(&meta);
            assert_eq!(&queued, lost, "queued, {at}");
            assert_eq!(kept.len(), 3 - lost.len(), "kept as copies, {at}");
        }
    }
}

// ------------------------------------------------ a row that shipped ahead of a held one

/// Epoch 1's holder held back its row 1-2 and shipped the rows 3-4 and 7-8 ahead of it. The
/// outcomes of both are trimmed since.
fn shipped_ahead_and_trimmed(meta: &Meta) {
    apply_rows(meta, 1, 1, 0, &[3, 4], &created("b", 2));
    apply_rows(meta, 2, 1, 0, &[7, 8], &created("d", 4));
    outcomes_trimmed(meta, 3);
}

/// Epoch 2 says that the requester is done with its requests, and the outcomes go.
fn outcomes_trimmed(meta: &Meta, seq: u64) {
    let floor = LogRecord::RequesterFloor {
        node: 2,
        incarnation: 1,
        floor: 9,
        pins: Vec::new(),
    };
    apply_rows(meta, seq, 2, 0, &[], &[floor]);
    meta.prune_completed(i64::MAX / 2, 0).unwrap();
    for n in [2, 4] {
        assert!(meta.completed_outcome(rid(n)).unwrap().is_none());
    }
}

fn created(name: &str, n: u64) -> Vec<LogRecord> {
    vec![create(name, ino(n), 10), completed(rid(n))]
}

/// The copy of `row` in `epoch`, after the log said what [`shipped_ahead_and_trimmed`] has, and
/// a restart if `restart`: whether it is kept with its records.
fn copy_kept(epoch: u64, first: u64, row: Vec<LogRecord>, restart: bool) -> bool {
    let last = first + row.len() as u64 - 1;
    copy_at_kept(epoch, (first, last), row, restart)
}

fn copy_at_kept(epoch: u64, place: (u64, u64), row: Vec<LogRecord>, restart: bool) -> bool {
    let (first, last) = place;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("meta.db");
    let mut meta = Meta::open(&path).unwrap();
    shipped_ahead_and_trimmed(&meta);
    if restart {
        meta.sync().unwrap();
        drop(meta);
        meta = Meta::open(&path).unwrap();
    }
    let row = mtx(first, last, RowCommit::ROOT_GROUP, row);
    meta.member_copy_put_rows(epoch, 1, &[row]).unwrap();
    // (A copy of a row that this node never ran holds no read of its names.)
    assert!(!meta.member_copy_touches(&[ReadKey::Dentry(ROOT_INO, "b".into())]));
    has_records_at(&meta, epoch, first)
}

fn has_records_at(meta: &Meta, epoch: u64, first: u64) -> bool {
    let copy = meta.member_copy_rows(epoch).unwrap();
    copy.is_some_and(|(_, rows)| {
        rows.iter()
            .any(|r| r.tx.first == first && !r.tx.records.is_empty())
    })
}

/// Fails before: the copy stayed for good, as nothing of epoch 1 reaches the row any more, and
/// the node could not leave the cluster ("holders of lease epochs 1 ...").
#[test]
fn a_row_that_shipped_ahead_needs_no_copy_once_its_outcome_is_trimmed() {
    for restart in [false, true] {
        assert!(
            !copy_kept(1, 3, created("b", 2), restart),
            "restart {restart}"
        );
        assert!(
            !copy_kept(1, 7, created("d", 4), restart),
            "restart {restart}"
        );
        // The next holder had taken it over, and its copy names the row's first place.
        let mut again = vec![LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 4,
        }];
        again.extend(created("b", 2));
        assert!(!copy_kept(2, 5, again, restart), "restart {restart}");
    }
}

/// A holder that lost the end of its journal gives numbers out again: the log has another row
/// under these.
#[test]
fn the_copy_of_another_row_with_the_numbers_of_one_shipped_ahead_stays() {
    for restart in [false, true] {
        let others = [
            // Another request; the same one with another change; a row that answers nobody.
            created("b", 3),
            created("c", 2),
            vec![create("b", ino(2), 10), create("c", ino(3), 10)],
        ];
        for other in others {
            assert!(copy_kept(1, 3, other.clone(), restart), "{other:?}");
        }
    }
}

/// A node made its copy from the answer to its own request: that lacks the outcome. It is the
/// same row all the same, and another change without an outcome is not.
#[test]
fn a_copy_without_the_outcome_goes_with_the_row_that_shipped_ahead() {
    for restart in [false, true] {
        for (copy, kept) in [
            (vec![create("b", ino(2), 10)], false),
            (vec![create("b", ino(3), 10)], true),
            (vec![completed(rid(3))], true),
            (
                vec![LogRecord::InboxAck {
                    epoch: 1,
                    node: 2,
                    n: 1,
                    i: 0,
                }],
                true,
            ),
        ] {
            let is = copy_at_kept(1, (3, 4), copy.clone(), restart);
            assert_eq!(is, kept, "{copy:?}, restart {restart}");
        }
    }
}

/// Only what the log has: not the held row, not one between two that shipped ahead, and not one
/// of which it has a part.
#[test]
fn the_copy_of_a_row_that_did_not_ship_ahead_stays() {
    for restart in [false, true] {
        let mut longer = created("b", 2);
        longer.extend(created("c", 3));
        for (first, row) in [
            (1, created("a", 1)),
            (3, longer),
            (5, created("c", 3)),
            (9, created("e", 5)),
        ] {
            assert!(copy_kept(1, first, row, restart), "row {first}");
        }
    }
}

/// The log does not tell where one row ends and the next begins: whatever a copy takes for the
/// row goes if the log has just that under its numbers. A row with nothing but an `InboxAck`, and
/// a refusal with another row's `InboxAck` behind it, stayed before.
#[test]
fn the_copy_of_any_part_of_what_shipped_ahead_goes() {
    let ack = LogRecord::InboxAck {
        epoch: 1,
        node: 2,
        n: 1,
        i: 0,
    };
    let mut all = created("b", 2);
    all.push(ack.clone());
    for (first, copy) in [(3, created("b", 2)), (3, all.clone()), (5, vec![ack])] {
        let meta = Meta::open_in_memory().unwrap();
        apply_rows(&meta, 1, 1, 0, &[3, 4, 5], &all);
        outcomes_trimmed(&meta, 2);
        let last = first + copy.len() as u64 - 1;
        let copy = mtx(first, last, RowCommit::ROOT_GROUP, copy);
        meta.member_copy_put_rows(1, 1, &[copy]).unwrap();
        assert!(!has_records_at(&meta, 1, first));
    }
}

/// What a row was is known as long as its number is: until the position passes it, at a replica
/// and at the node that shipped it, after a restart or not.
#[test]
fn a_row_shipped_ahead_is_forgotten_when_the_position_passes_it() {
    for (shipper, restart) in [(false, false), (false, true), (true, false), (true, true)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("meta.db");
        // The holder's rows 1-2, 3-4 and 5-6. A replica gets them by segments only.
        let holder = match shipper {
            true => Meta::open(&path).unwrap(),
            false => Meta::open_in_memory().unwrap(),
        };
        holder.set_holder_epoch(1);
        for (n, name) in [(1, "a"), (2, "b"), (3, "c")] {
            holder_create(&holder, RowCommit::ROOT_GROUP, name, n, n);
        }
        let of_holder = holder.journal_txs_from(1, 10).unwrap();
        drop(holder);
        let ship = |meta: &Meta, seq: u64, tx: usize, through: u64| {
            let tx = &of_holder[tx];
            let rows: Vec<u64> = (tx.first..=tx.last).collect();
            if shipper {
                let at = JournalPos {
                    epoch: 1,
                    jseq: through,
                };
                meta.ack_shipped(&rows, seq, Some((at, &tx.records)))
                    .unwrap();
            } else {
                apply_rows(meta, seq, 1, through, &rows, &tx.records);
            }
        };
        let noted = |meta: &Meta| {
            let rows = of_holder.iter().flat_map(|tx| &tx.records);
            let has = |(n, rec): &(u64, &LogRecord)| {
                let hash = blake3::hash(&rec.to_postcard().unwrap()).to_hex();
                let key = format!("member_ahead_row:1:{n:020}:{hash}");
                meta.kv_get(&key).unwrap().is_some()
            };
            let noted = (1..).zip(rows).filter(has).map(|(n, _)| n);
            noted.collect::<Vec<u64>>()
        };
        let mut meta = Meta::open(&path).unwrap();
        ship(&meta, 1, 1, 0);
        ship(&meta, 2, 2, 0);
        assert_eq!(noted(&meta), [3, 4, 5, 6], "shipper {shipper}");
        if restart {
            meta.sync().unwrap();
            drop(meta);
            meta = Meta::open(&path).unwrap();
        }
        ship(&meta, 3, 0, 6);
        assert!(
            noted(&meta).is_empty(),
            "shipper {shipper}, restart {restart}"
        );
    }
}

/// The node that ships the rows itself knows them too, and one whose store was rebuilt from the
/// log. Fails before, as above.
#[test]
fn a_shipper_and_a_rebuilt_store_know_what_shipped_ahead() {
    let shipper = Meta::open_in_memory().unwrap();
    shipper.set_holder_epoch(1);
    holder_create(&shipper, RowCommit::ROOT_GROUP, "a", 1, 1);
    holder_create(&shipper, RowCommit::ROOT_GROUP, "b", 2, 2);
    let row = shipper.journal_txs_from(1, 10).unwrap().remove(1);
    let numbers: Vec<u64> = (row.first..=row.last).collect();
    let at = JournalPos { epoch: 1, jseq: 0 };
    shipper
        .ack_shipped(&numbers, 1, Some((at, &row.records)))
        .unwrap();

    let rebuilt = Meta::open_in_memory().unwrap();
    let side = Meta::open_in_memory().unwrap();
    apply_rows(&side, 1, 1, 0, &numbers, &row.records);
    rebuilt
        .replace_ns_from_rebuilt(&side, &Default::default())
        .unwrap();

    for meta in [shipper, rebuilt] {
        outcomes_trimmed(&meta, 2);
        for (records, kept) in [(&row.records, false), (&created("c", 3), true)] {
            let copy = mtx(row.first, row.last, RowCommit::ROOT_GROUP, records.clone());
            meta.member_copy_put_rows(1, 1, &[copy]).unwrap();
            assert_eq!(has_records_at(&meta, 1, row.first), kept);
        }
    }
}

/// A holder that lost the end of its journal gives the numbers of a row that shipped ahead out
/// again. The takeover re-ships the row that has them now, and what the store keeps of the first
/// one does not mix with it: once the outcomes are trimmed, no later takeover ships it again.
#[test]
fn a_re_shipped_row_is_known_although_another_with_its_number_shipped_ahead() {
    let meta = Meta::open_in_memory().unwrap();
    apply_rows(&meta, 1, 1, 0, &[3, 4], &created("b", 2));
    let longer = vec![
        create("d", ino(4), 10),
        create("e", ino(5), 10),
        completed(rid(4)),
    ];
    let mut again = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 3,
        last: 5,
    }];
    again.extend(longer.clone());
    apply_rows(&meta, 2, 2, 4, &[1, 2, 3, 4], &again);
    let known = meta.kv_get("member_reshipped:1:3").unwrap();
    let alone = Meta::open_in_memory().unwrap();
    apply_rows(&alone, 1, 2, 4, &[1, 2, 3, 4], &again);
    assert!(known.is_some());
    assert_eq!(known, alone.kv_get("member_reshipped:1:3").unwrap());
}

/// The node that shipped a row ahead knows it by the segment that it uploaded, and needs no row of
/// its journal for that.
#[test]
fn a_shipper_knows_a_row_ahead_by_the_segment_that_it_uploaded() {
    let meta = Meta::open_in_memory().unwrap();
    let at = JournalPos { epoch: 1, jseq: 0 };
    let row = created("b", 2);
    meta.ack_shipped(&[3, 4], 1, Some((at, &row))).unwrap();
    outcomes_trimmed(&meta, 2);
    let copy = mtx(3, 4, RowCommit::ROOT_GROUP, row);
    meta.member_copy_put_rows(1, 1, &[copy]).unwrap();
    assert!(!has_records_at(&meta, 1, 3));
}

/// Two rows had the same numbers, and the log has both ahead of a held one: the copy of either
/// goes, and that of a third one stays.
#[test]
fn two_rows_with_the_same_numbers_that_both_shipped_ahead_need_no_copy() {
    for (row, kept) in [
        (created("b", 2), false),
        (created("d", 4), false),
        (created("c", 3), true),
    ] {
        let meta = Meta::open_in_memory().unwrap();
        apply_rows(&meta, 1, 1, 0, &[3, 4], &created("b", 2));
        apply_rows(&meta, 2, 1, 0, &[3, 4], &created("d", 4));
        outcomes_trimmed(&meta, 3);
        let copy = mtx(3, 4, RowCommit::ROOT_GROUP, row);
        meta.member_copy_put_rows(1, 1, &[copy]).unwrap();
        assert_eq!(has_records_at(&meta, 1, 3), kept);
    }
}

/// An `Atime` that rides along behind the rows has no number, and one among them has. If the
/// numbers and the rows of a segment do not match, it is applied and acknowledged all the same,
/// and the copy stays.
#[test]
fn a_row_ahead_is_known_whatever_access_times_its_segment_has() {
    let atime = LogRecord::Atime {
        ino: ino(2),
        atime_ns: 11,
        time_ns: 11,
    };
    let at = JournalPos { epoch: 1, jseq: 0 };
    let row = created("b", 2);
    let among = vec![row[0].clone(), atime.clone(), row[1].clone()];
    let mut behind = row.clone();
    behind.push(atime);
    for (last, segment, copy, kept) in [
        (4, &behind, &row, false),
        (5, &among, &among, false),
        (5, &row, &among, true),
    ] {
        for shipper in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            let rows: Vec<u64> = (3..=last).collect();
            if shipper {
                meta.ack_shipped(&rows, 1, Some((at, segment))).unwrap();
            } else {
                apply_rows(&meta, 1, 1, 0, &rows, segment);
            }
            outcomes_trimmed(&meta, 2);
            let copy = mtx(3, last, RowCommit::ROOT_GROUP, copy.clone());
            meta.member_copy_put_rows(1, 1, &[copy]).unwrap();
            assert_eq!(has_records_at(&meta, 1, 3), kept, "{segment:?} {shipper}");
        }
    }
}
