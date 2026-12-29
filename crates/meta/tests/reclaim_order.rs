//! A node that takes the lease back twice before anything ships keeps the
//! order of the rows it re-journaled: the log, a replica and the node itself
//! end with the files as they were confirmed.

use std::collections::HashMap;

use constellation_fs_core::types::{InodeKind, ROOT_INO};
use constellation_meta::session::Position;
use constellation_meta::{
    BackupTx, JournalPos, LogRecord, Meta, MetaError, MetaStore, PendingClass, Rid, RowCommit,
    SubtreeKind,
};
use constellation_types::Code;

const GEN: u64 = (1 << 32) | 1;
const B: u64 = 3;
const OWN: (u64, u64) = (0, 0);

/// A row: its origin (`OWN`: the root's; else the delegate's stream position),
/// its record, and whether it is an op with an outcome.
type Row = ((u64, u64), LogRecord, bool);

fn ino(n: u64) -> u64 {
    (1 << 40) | n
}

fn mkdir(parent: u64, name: &str, ino: u64) -> LogRecord {
    LogRecord::Mkdir {
        parent,
        name: name.into(),
        ino,
        mode: 0o755,
        uid: 0,
        gid: 0,
        time_ns: 1,
    }
}

fn create(parent: u64, name: &str, ino: u64, time_ns: i64) -> LogRecord {
    LogRecord::Create {
        parent,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns,
    }
}

fn chmod(ino: u64, mode: u32, time_ns: i64) -> LogRecord {
    LogRecord::Setattr {
        ino,
        mode: Some(mode),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns,
    }
}

fn grant() -> LogRecord {
    LogRecord::delegate_one(B, GEN, ino(1), SubtreeKind::Placed)
}

fn release() -> LogRecord {
    LogRecord::SubtreeReleased {
        node: B,
        gen: GEN,
        dir: ino(1),
        at: 1,
    }
}

/// The tail of `epoch`, whole, re-journaled by this node's gate at `epoch + 1`.
fn gate(meta: &Meta, epoch: u64, tail: &[BackupTx]) -> constellation_meta::ReshipReport {
    meta.backup_append(epoch, tail).unwrap();
    gate_over(meta, &[(epoch, tail.last().unwrap().last)])
}

/// The tails of the epochs in `held` (each with its last seq), re-journaled in one
/// gate, by the holder of the epoch after them.
fn gate_over(meta: &Meta, held: &[(u64, u64)]) -> constellation_meta::ReshipReport {
    gate_result(meta, held).unwrap()
}

fn gate_result(
    meta: &Meta,
    held: &[(u64, u64)],
) -> Result<constellation_meta::ReshipReport, MetaError> {
    gate_marked(meta, held, &[])
}

/// What a claim that carries the tails `held` says of them in the log.
fn marker(held: &[(u64, u64)]) -> Vec<LogRecord> {
    let of = |&(prev_epoch, through): &(u64, u64)| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    held.iter().map(of).collect()
}

fn gate_marked(
    meta: &Meta,
    held: &[(u64, u64)],
    marker: &[LogRecord],
) -> Result<constellation_meta::ReshipReport, MetaError> {
    let epoch = held.last().unwrap().0;
    let proof = constellation_meta::OrphanProof::of(marker);
    let carried = Default::default();
    let strand = constellation_meta::StrandArgs {
        epoch: epoch + 1,
        own_gens: &[],
        abandoned: None,
        carried: &carried,
        proof: &proof,
        marker,
        own_lost_from: &Default::default(),
        reappend_version: 0,
    };
    let tails: Vec<_> = (held.iter())
        .map(|&(epoch, through)| constellation_meta::TailArgs {
            epoch,
            through,
            config_version: 3,
            class: None,
        })
        .collect();
    meta.set_holder_epoch(epoch + 1);
    meta.reship_epochs_at_takeover(Some(strand), &tails)
}

fn store(base: &[LogRecord]) -> Meta {
    let meta = Meta::open_in_memory().unwrap();
    fill(&meta, base);
    meta
}

fn fill(meta: &Meta, base: &[LogRecord]) {
    for (seq, rec) in (1..).zip(base) {
        meta.apply_segment(seq, 1, std::slice::from_ref(rec), &Default::default())
            .unwrap();
    }
}

fn rid_of(records: &[LogRecord]) -> Option<Rid> {
    records.iter().find_map(|r| match r {
        LogRecord::Completed { rid } => Some(*rid),
        _ => None,
    })
}

/// Journals the root's own change, committed under `class`.
fn run_own(meta: &Meta, class: RowCommit, records: &[LogRecord]) {
    let _class = PendingClass::set(class);
    let rid = rid_of(records);
    let done = |r: &&LogRecord| !matches!(r, LogRecord::Completed { .. });
    let rows: Vec<_> = records.iter().filter(done).cloned().collect();
    match rid {
        Some(_) => meta.apply_records_journaled_completing(&rows, rid).unwrap(),
        None => meta.apply_adopted_records(&rows, None).unwrap(),
    }
}

/// `rows` as the tail of epoch 1.
fn tail(rows: &[Row]) -> Vec<BackupTx> {
    let mut at = 1;
    let mut out = Vec::new();
    for (origin, rec, op) in rows {
        let mut records = vec![rec.clone()];
        if *op {
            let rid = Rid {
                node: if *origin == OWN { 2 } else { B },
                incarnation: 1,
                seq: at,
            };
            records.push(LogRecord::Completed { rid });
        }
        let last = at + records.len() as u64 - 1;
        out.push(BackupTx {
            first: at,
            last,
            records,
            origin: *origin,
        });
        at = last + 1;
    }
    out
}

/// What a user sees: the names in the root and in `d`, with inode and mode, and
/// who holds `d`.
fn seen(meta: &Meta) -> String {
    let mut out = String::new();
    for (dir, at) in [(ROOT_INO, "/"), (ino(1), "/d/")] {
        for name in ["d", "a", "b"] {
            if let Some(attr) = meta.lookup(dir, name).unwrap() {
                out += &format!("{at}{name}=ino{}:{:o} ", attr.ino & 0xff, attr.mode & 0o777);
            }
        }
    }
    let table = meta.delegation_table();
    let held = table.iter().any(|d| (d.gen, d.dir) == (GEN, ino(1)));
    out + &format!("held={held} cut={}", !table.cut_dirs(B, GEN).is_empty())
}

/// Applies the journal of `from` as the log to `to`, whose log is at `seq`.
fn follow(to: &Meta, from: &Meta, seq: u64) {
    for (seq, tx) in (seq + 1..).zip(from.journal_txs_from(1, 1000).unwrap()) {
        segment(to, seq, (9, tx.last), &tx);
    }
}

/// Applies `tx`, shipped by the holder of `epoch`, as the log's segment `seq`.
fn segment(to: &Meta, seq: u64, (epoch, through): (u64, u64), tx: &BackupTx) {
    let rows: Vec<u64> = (tx.first..=tx.last).collect();
    let origins = vec![tx.origin; rows.len()];
    let none = Default::default();
    to.apply_segment_rows(seq, epoch, through, &rows, &origins, &tx.records, &none)
        .unwrap();
    // (As the daemon does it after the segment.)
    let pos = JournalPos {
        epoch,
        jseq: through,
    };
    to.session().advance_rows(seq, Some(pos), &rows);
}

/// `rows`, confirmed in this order at epoch 1. Two gates of one node with
/// nothing shipped between them: what it, and a node that follows its log, end
/// with, against the rows applied in order.
fn check(base: &[LogRecord], rows: &[Row]) {
    let rows = tail(rows);
    let mut whole = base.to_vec();
    whole.extend(rows.iter().flat_map(|t| t.records.clone()));
    let want = seen(&store(&whole));
    let log = |meta: &Meta| {
        let replica = store(base);
        follow(&replica, meta, base.len() as u64);
        seen(&replica)
    };

    let meta = store(base);
    gate(&meta, 1, &rows);
    assert_eq!(
        (seen(&meta), log(&meta)),
        (want.clone(), want.clone()),
        "one gate"
    );

    let again = meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!(again.len(), rows.len());
    let report = gate(&meta, 2, &again);
    let moved = report.tail_applied + report.tail_same_row;
    assert_eq!(moved, rows.len(), "both rows were read back: {report:?}");
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    let order: Vec<_> = journal.iter().map(|t| &t.records).collect();
    assert!(
        seen(&meta) == want && log(&meta) == want,
        "after the second gate:\n want {want}\n node {}\n log  {}\n{order:?}\n{report:?}",
        seen(&meta),
        log(&meta)
    );
}

/// The root makes a file, the delegate changes its mode.
#[test]
fn a_delegates_change_stays_behind_the_roots_create() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let rows = [
        (OWN, create(ino(1), "a", ino(2), 10), true),
        ((GEN, 1), chmod(ino(2), 0o600, 20), true),
    ];
    check(&base, &rows);
}

/// Both change the mode of one file: the later one stands.
#[test]
fn the_later_of_two_changes_of_one_file_stands() {
    let base = [
        mkdir(ROOT_INO, "d", ino(1)),
        create(ino(1), "a", ino(2), 5),
        grant(),
    ];
    let rows = [
        (OWN, chmod(ino(2), 0o640, 10), true),
        ((GEN, 1), chmod(ino(2), 0o600, 20), true),
    ];
    check(&base, &rows);
}

/// The root renames a file away, the delegate creates one on the old name.
#[test]
fn a_delegates_create_stays_behind_the_roots_rename_of_that_name() {
    let base = [
        mkdir(ROOT_INO, "d", ino(1)),
        create(ino(1), "a", ino(2), 5),
        grant(),
    ];
    let rename = LogRecord::Rename {
        parent: ino(1),
        name: "a".into(),
        new_parent: ino(1),
        new_name: "b".into(),
        time_ns: 10,
    };
    let rows = [
        (OWN, rename, true),
        ((GEN, 1), create(ino(1), "a", ino(3), 20), true),
    ];
    check(&base, &rows);
}

/// The root makes a folder and grants it, the delegate creates a file in it.
#[test]
fn a_delegates_create_stays_behind_the_folder_and_its_grant() {
    let rows = [
        (OWN, mkdir(ROOT_INO, "d", ino(1)), true),
        (OWN, grant(), false),
        ((GEN, 1), create(ino(1), "a", ino(3), 20), true),
    ];
    check(&[], &rows);
}

/// A grant, then the delegate's release of it: nobody holds the folder.
#[test]
fn a_release_stays_behind_the_grant_it_ends() {
    let base = [mkdir(ROOT_INO, "d", ino(1))];
    let rows = [(OWN, grant(), false), ((GEN, 1), release(), false)];
    check(&base, &rows);
}

/// A release, then a new grant to the same stream: the delegate holds it.
#[test]
fn a_new_grant_stays_behind_the_release_before_it() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let rows = [((GEN, 1), release(), false), (OWN, grant(), false)];
    check(&base, &rows);
}

/// The same release and new grant in the node's own first tenure (journaled by
/// it, not by a gate): the node, a replica and the delegate itself agree that
/// the delegate holds the folder.
#[test]
fn a_reclaimed_tenure_leaves_the_folder_with_the_delegate_that_got_it_again() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    assert!(meta
        .apply_delegate_tx(&[release()], None, GEN, 1, Default::default())
        .unwrap());
    meta.apply_records_journaled(&[grant()]).unwrap();
    let want = seen(&meta);
    assert!(want.contains("held=true"), "{want}");
    let own = meta.journal_txs_from(1, 1000).unwrap();
    let report = gate(&meta, 1, &own);
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    let order: Vec<_> = journal.iter().map(|t| &t.records).collect();
    let replica = store(&base);
    follow(&replica, &meta, 2);
    let delegate = store(&base);
    delegate
        .delegate_release(&[release()], GEN, Default::default())
        .unwrap();
    follow(&delegate, &meta, 2);
    assert_eq!(
        (seen(&meta), seen(&replica), seen(&delegate)),
        (want.clone(), want.clone(), want),
        "node, replica, delegate\n{order:?}\n{report:?}"
    );
}

/// The node's own tenure: it renames `a` away and appends the delegate's create of a
/// new `a`. It then loses the lease and takes it again `times` times, nothing
/// shipped. With `whole` each gate reads the tails of all its epochs, else the last.
fn own_tenure(times: u64, whole: bool) {
    let base = [
        mkdir(ROOT_INO, "d", ino(1)),
        create(ino(1), "a", ino(2), 5),
        grant(),
    ];
    let rename = LogRecord::Rename {
        parent: ino(1),
        name: "a".into(),
        new_parent: ino(1),
        new_name: "b".into(),
        time_ns: 10,
    };
    let rid = |node| Rid {
        node,
        incarnation: 1,
        seq: 1,
    };
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let done = LogRecord::Completed { rid: rid(2) };
    run_own(&meta, RowCommit::ROOT_GROUP, &[rename, done]);
    let row = [
        create(ino(1), "a", ino(3), 20),
        LogRecord::Completed { rid: rid(B) },
    ];
    assert!(meta
        .apply_delegate_tx(&row, Some(rid(B)), GEN, 1, Default::default())
        .unwrap());
    let want = seen(&meta);
    let mut held = Vec::new();
    for epoch in 1..=times {
        let mut rows = meta.journal_txs_from(1, 1000).unwrap();
        rows.retain(|t| !t.records.is_empty());
        assert_eq!(rows.len(), 2, "{rows:?}");
        meta.backup_append(epoch, &rows).unwrap();
        if !whole {
            held.clear();
        }
        held.push((epoch, rows[1].last));
        let report = gate_over(&meta, &held);
        let replica = store(&base);
        follow(&replica, &meta, base.len() as u64);
        assert_eq!(
            (seen(&meta), seen(&replica)),
            (want.clone(), want.clone()),
            "node and log after gate {epoch}: {report:?}"
        );
    }
}

#[test]
fn a_node_that_takes_its_own_lease_back_once_keeps_the_order() {
    own_tenure(1, false);
}

#[test]
fn a_node_that_takes_its_own_lease_back_twice_keeps_the_order() {
    own_tenure(2, false);
}

/// Every gate reads all tails, so the delegate's row is in the journal under
/// another epoch than the one of the tail that places it.
#[test]
fn a_node_that_reads_all_its_tails_keeps_the_order() {
    own_tenure(3, true);
}

/// A delegate's create in a folder that this disk alone had: the gate queues the
/// folder's row for replay, so the create cannot stand in the journal. Nobody
/// confirmed it: the takeover opens, and the stream has it to send again.
#[test]
fn an_unconfirmed_change_whose_folder_is_gone_goes_back_to_its_stream() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let rid = |node, seq| Rid {
        node,
        incarnation: 1,
        seq,
    };
    let own = |class, rec, seq| {
        let done = LogRecord::Completed { rid: rid(2, seq) };
        run_own(&meta, class, &[rec, done]);
    };
    own(RowCommit::ROOT_GROUP, create(ino(1), "a", ino(2), 5), 1);
    own(RowCommit::LONE, mkdir(ino(1), "sub", ino(5)), 2);
    let rows = |seq, parent, name: &str, n| {
        let done = LogRecord::Completed { rid: rid(B, seq) };
        vec![create(parent, name, ino(n), 7), done]
    };
    let gone = rows(1, ino(5), "x", 6);
    let next = rows(2, ino(1), "b", 7);
    for (idx, row) in [(1, &gone), (2, &next)] {
        assert!(meta
            .apply_delegate_tx(row, Some(rid(B, idx)), GEN, idx, Default::default())
            .unwrap());
    }
    let tail = meta.journal_txs_from(1, 1000).unwrap();
    meta.backup_append(1, &tail).unwrap();
    let report = gate_over(&meta, &[(1, tail[0].last)]);
    assert_eq!(
        (report.own_returned, report.own_moved),
        (2, 0),
        "{report:?}"
    );
    // (The stream's order: what follows the lost one waits for it.)
    assert_eq!(meta.log_stream_idx(GEN).unwrap(), 0);
    let held = meta.deleg_backup_tail(GEN).unwrap();
    assert_eq!(held.len(), 2, "{held:?}");
    let left: Vec<_> = (meta.journal_txs_from(1, 1000).unwrap().into_iter())
        .filter(|t| t.origin.0 != 0 && !t.records.is_empty())
        .collect();
    assert!(left.is_empty(), "{left:?}");
}

/// What a confirmed change stood on is gone: the takeover stays shut and names it.
#[test]
fn a_confirmed_change_that_does_not_apply_keeps_the_takeover_shut() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    let rows = [
        (OWN, create(ino(1), "a", ino(2), 5), true),
        ((GEN, 1), create(ino(5), "x", ino(6), 7), true),
    ];
    let rows = tail(&rows);
    meta.backup_append(1, &rows).unwrap();
    let before = meta.journal_txs_from(1, 1000).unwrap();
    let error = gate_result(&meta, &[(1, rows[1].last)]).unwrap_err();
    assert!(error.to_string().contains('x'), "{error}");
    assert_eq!(meta.journal_txs_from(1, 1000).unwrap(), before);
}

/// The same for an append of this node's own that the copy has only as a hole, as a
/// member's copy keeps a delegate's row: a hole within the hold is as good as the row.
#[test]
fn a_confirmed_append_that_the_copy_has_as_a_hole_does_not_go_back() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let rid = |node, seq| Rid {
        node,
        incarnation: 1,
        seq,
    };
    let rows = [create(ino(1), "b", ino(2), 5), mkdir(ino(1), "a", ino(3))];
    for (seq, row) in (1..).zip(rows) {
        let done = LogRecord::Completed { rid: rid(2, seq) };
        run_own(&meta, RowCommit::ROOT_GROUP, &[row, done]);
    }
    let change = [
        create(ino(3), "x", ino(4), 7),
        LogRecord::Completed { rid: rid(B, 1) },
    ];
    assert!(meta
        .apply_delegate_tx(&change, Some(rid(B, 1)), GEN, 1, Default::default())
        .unwrap());
    let before = journal(&meta);
    let mut copy = before.clone();
    // (What it stands on is missing: it does not apply.)
    copy[1].records.clear();
    copy[2].records.clear();
    meta.backup_append(1, &copy).unwrap();
    gate_result(&meta, &[(1, copy[2].last)]).unwrap_err();
    assert_eq!(journal(&meta), before);
}

/// The stream of `GEN`, appended behind a confirmed change of the root: a change in
/// `parent`, a drop at index 2 that also stands for index 3, a change at index 4.
fn stream_with_a_drop(parent: u64) -> (Meta, Vec<BackupTx>) {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let rid = |node, seq| Rid {
        node,
        incarnation: 1,
        seq,
    };
    let own = |class, rec, seq| {
        let done = LogRecord::Completed { rid: rid(2, seq) };
        run_own(&meta, class, &[rec, done]);
    };
    own(RowCommit::ROOT_GROUP, create(ino(1), "a", ino(2), 5), 1);
    own(RowCommit::LONE, mkdir(ino(1), "sub", ino(5)), 2);
    let op = |seq, name: &str, parent| {
        let done = LogRecord::Completed { rid: rid(B, seq) };
        vec![create(parent, name, ino(10 + seq), 7), done]
    };
    let drop = LogRecord::DropHeld {
        ino: ino(99),
        chunks: Vec::new(),
        rolled_back: vec![((1_000, 3), None)],
        fills: vec![(GEN, 3)],
        queued: Vec::new(),
    };
    let stream = [
        (1, op(1, "x", parent)),
        (2, vec![drop]),
        (4, op(4, "y", ino(1))),
    ];
    for (idx, row) in &stream {
        let deps = Default::default();
        let appended = meta.apply_delegate_tx(row, rid_of(row), GEN, *idx, deps);
        assert!(appended.unwrap());
    }
    assert_eq!(meta.log_stream_idx(GEN).unwrap(), 4);
    let tail = journal(&meta);
    assert_eq!(tail.len(), 5);
    meta.backup_append(1, &tail).unwrap();
    (meta, tail)
}

/// The stream's positions in the journal, in its order.
fn stream_places(meta: &Meta) -> Vec<u64> {
    let of = |t: &BackupTx| (t.origin.0 == GEN).then_some(t.origin.1);
    journal(meta).iter().filter_map(of).collect()
}

#[test]
fn a_drop_moves_with_its_stream() {
    for confirmed in [false, true] {
        let (meta, tail) = stream_with_a_drop(ino(1));
        let through = if confirmed {
            tail[4].last
        } else {
            tail[0].last
        };
        let report = gate_over(&meta, &[(1, through)]);
        assert_eq!((report.own_moved, report.own_returned), (3, 0));
        assert_eq!(stream_places(&meta), [1, 2, 4], "{confirmed}");
        assert_eq!(meta.log_stream_idx(GEN).unwrap(), 4);
        // (A second one from the journal it left.)
        let again = gate(&meta, 2, &journal(&meta));
        assert_eq!((again.own_moved, again.own_returned), (3, 0));
        assert_eq!(stream_places(&meta), [1, 2, 4], "{confirmed}");
    }
}

/// A drop has no rid either: with nothing ahead of it, it is journaled again all the
/// same, under the name by which the members know their copies of it. It does not count
/// among those that never happened.
#[test]
fn a_drop_ahead_of_all_is_journaled_once_under_its_name() {
    let meta = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
    meta.set_holder_epoch(1);
    let drop = LogRecord::DropHeld {
        ino: ino(99),
        chunks: Vec::new(),
        rolled_back: vec![((1_000, 1), None)],
        fills: Vec::new(),
        queued: Vec::new(),
    };
    let row = std::slice::from_ref(&drop);
    let appended = meta.apply_delegate_tx(row, None, GEN, 1, Default::default());
    assert!(appended.unwrap());
    let rows = journal(&meta);
    let report = gate(&meta, 1, &rows);
    assert_eq!((report.tail_drop_fenced, report.own_moved), (0, 1));
    let name = LogRecord::TailOf {
        epoch: 1,
        jseq: rows[0].first,
        last: rows[0].last,
    };
    let after: Vec<_> = journal(&meta).into_iter().map(|t| t.records).collect();
    assert_eq!(after, [vec![name, drop]]);
}

/// The delegate sends the drop again with the change that stood ahead of it: until
/// then the index does not pass either, nor the place the drop stands for.
#[test]
fn a_drop_goes_back_with_its_stream() {
    let (meta, tail) = stream_with_a_drop(ino(5));
    let report = gate_over(&meta, &[(1, tail[0].last)]);
    assert_eq!((report.own_moved, report.own_returned), (0, 3));
    assert_eq!(stream_places(&meta), [0; 0]);
    assert_eq!(meta.log_stream_idx(GEN).unwrap(), 0);
    run_own(
        &meta,
        RowCommit::ROOT_GROUP,
        &[mkdir(ino(1), "sub", ino(5))],
    );
    for t in tail.iter().filter(|t| t.origin.0 == GEN) {
        let (rid, deps) = (rid_of(&t.records), Default::default());
        let appended = meta.apply_delegate_tx(&t.records, rid, GEN, t.origin.1, deps);
        assert!(appended.unwrap(), "{t:?}");
    }
    assert_eq!(stream_places(&meta), [1, 2, 4]);
    assert_eq!(meta.log_stream_idx(GEN).unwrap(), 4);
}

/// A change that no group had confirmed is confirmed by the next tenure's. The claim
/// says that its old name was never committed, so it does not go by that any more: the
/// backup would drop its copy, and a second takeover from that would lose the change.
#[test]
fn a_change_that_the_new_tenure_confirmed_is_not_lost_under_its_old_name() {
    let (meta, tail) = stream_with_a_drop(ino(1));
    let held = [(1, tail[0].last)];
    gate_marked(&meta, &held, &marker(&held)).unwrap();
    let rows = journal(&meta);
    assert_eq!(stream_places(&meta), [1, 2, 4]);
    let copy = copy_of_a_member(&[(2, marker(&held))], 2, &rows);
    assert_eq!(copy.len(), rows.len());
}

/// The rows of `rows`, confirmed in `epoch`, that a member keeps with their records once
/// it has applied the claims' markers.
fn copy_of_a_member(
    claims: &[(u64, Vec<LogRecord>)],
    epoch: u64,
    rows: &[BackupTx],
) -> Vec<BackupTx> {
    let member = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
    member.member_copy_put(epoch, 3, rows).unwrap();
    for (seq, (epoch, records)) in (3..).zip(claims) {
        let marker = BackupTx {
            first: 1,
            last: 0,
            records: records.clone(),
            origin: OWN,
        };
        segment(&member, seq, (*epoch, 0), &marker);
    }
    let mut copy = member.member_copy(epoch).unwrap().expect("a copy").1;
    copy.retain(|t| !t.records.is_empty());
    copy
}

/// A claim may say of an epoch that it carries nothing of it, though an earlier claim
/// carried some: the members go by the last one.
#[test]
fn a_name_that_the_last_claim_ends_is_not_used_again() {
    let (meta, tail) = stream_with_a_drop(ino(1));
    let first = [(1, tail[4].last)];
    gate_marked(&meta, &first, &marker(&first)).unwrap();
    let named = |t: &BackupTx| matches!(t.records[0], LogRecord::TailOf { epoch: 1, .. });
    let rows = journal(&meta);
    assert!(rows.iter().all(named), "premise: {rows:?}");
    meta.backup_append(2, &rows).unwrap();
    let held = [(2, rows.last().unwrap().last)];
    let said = marker(&[(1, 0), held[0]]);
    gate_marked(&meta, &held, &said).unwrap();
    let rows = journal(&meta);
    assert_eq!(stream_places(&meta), [1, 2, 4]);
    let copy = copy_of_a_member(&[(2, marker(&first)), (3, said)], 3, &rows);
    let kept = copy.iter().filter(|t| t.origin.0 == GEN);
    assert_eq!(kept.count(), 3, "{copy:?} of {rows:?}");
}

/// The same with nothing in the journal but a stream's release, which only its name
/// tells the members about.
#[test]
fn a_release_alone_does_not_keep_a_name_that_the_last_claim_ends() {
    let meta = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
    meta.set_holder_epoch(1);
    let appended = meta.apply_delegate_tx(&[release()], None, GEN, 1, Default::default());
    assert!(appended.unwrap());
    let rows = journal(&meta);
    meta.backup_append(1, &rows).unwrap();
    let first = [(1, rows[0].last)];
    gate_marked(&meta, &first, &marker(&first)).unwrap();
    let rows = journal(&meta);
    let name = &rows[0].records[0];
    assert!(
        matches!(name, LogRecord::TailOf { epoch: 1, .. }),
        "premise: {rows:?}"
    );
    meta.backup_append(2, &rows).unwrap();
    let held = [(2, rows[0].last)];
    let said = marker(&[(1, 0), held[0]]);
    gate_marked(&meta, &held, &said).unwrap();
    let rows = journal(&meta);
    assert_eq!(stream_places(&meta), [1], "{rows:?}");
    let copy = copy_of_a_member(&[(2, marker(&first)), (3, said)], 3, &rows);
    assert_eq!(copy.len(), 1, "{copy:?} of {rows:?}");
    assert!(copy[0].records.contains(&release()), "{copy:?}");
}

/// A release that stayed in the journal over a takeover without a tail, whose marker ends
/// its first name. The next tenure's group confirms it under that tenure's epoch, and the
/// next takeover ships it under the name that these copies have.
#[test]
fn a_release_that_waited_in_the_journal_takes_the_name_of_its_copies() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let appended = meta.apply_delegate_tx(&[release()], None, GEN, 1, Default::default());
    assert!(appended.unwrap());
    let first = marker(&[(1, 0)]);
    gate_marked(&meta, &[(1, 0)], &first).unwrap();
    let two = journal(&meta);
    assert_eq!(two[0].records, [release()], "premise: it kept its place");
    meta.backup_append(2, &two).unwrap();
    let held = [(2, two[0].last)];
    let said = marker(&[(1, 0), held[0]]);
    gate_marked(&meta, &held, &said).unwrap();
    let three = journal(&meta);
    let member = store(&base);
    member.member_copy_put(2, 3, &two).unwrap();
    member.member_copy_put(3, 3, &three).unwrap();
    read_marker(&member, 3, &(2, first));
    read_marker(&member, 4, &(3, said));
    assert_eq!(member.member_copy_epochs().unwrap(), [2, 3], "{three:?}");
    segment(&member, 5, (3, three[0].last), &three[0]);
    let left = member.held_for_others().unwrap();
    assert_eq!(left.total(), 0, "{three:?}");
}

/// A create of the root, and a delegate's change and release (which answers no request), of
/// epoch 1. Two claims of one node carry them. The second one's marker says that nothing of
/// epoch 1 comes under its own name, and carries epoch 2 whole. The node, the markers of
/// epochs 2 and 3, and the journals of both.
#[allow(clippy::type_complexity)] // of one fixture
fn name_ended_but_place_carried() -> (Meta, [(u64, Vec<LogRecord>); 2], [Vec<BackupTx>; 2]) {
    let meta = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
    meta.set_holder_epoch(1);
    let done = |node, seq| LogRecord::Completed {
        rid: Rid {
            node,
            incarnation: 1,
            seq,
        },
    };
    let own = [create(ino(1), "a", ino(2), 5), done(2, 1)];
    run_own(&meta, RowCommit::ROOT_GROUP, &own);
    let stream = [vec![chmod(ino(2), 0o600, 20), done(B, 1)], vec![release()]];
    for (idx, row) in (1..).zip(&stream) {
        let deps = Default::default();
        let appended = meta.apply_delegate_tx(row, rid_of(row), GEN, idx, deps);
        assert!(appended.unwrap());
    }
    let one = journal(&meta);
    meta.backup_append(1, &one).unwrap();
    let held = [(1, one.last().unwrap().last)];
    let first = marker(&held);
    gate_marked(&meta, &held, &first).unwrap();
    let two = journal(&meta);
    let named = |t: &BackupTx| matches!(t.records[0], LogRecord::TailOf { epoch: 1, .. });
    assert!(two.len() == 3 && two.iter().all(named), "premise: {two:?}");
    meta.backup_append(2, &two).unwrap();
    let held = [(2, two.last().unwrap().last)];
    let said = marker(&[(1, 0), held[0]]);
    gate_marked(&meta, &held, &said).unwrap();
    let three = journal(&meta);
    assert_eq!(three.len(), 3);
    (meta, [(2, first), (3, said)], [two, three])
}

/// A segment with a claim's marker, and no row of the journal.
fn read_marker(meta: &Meta, seq: u64, (epoch, records): &(u64, Vec<LogRecord>)) {
    let marker = BackupTx {
        first: 1,
        last: 0,
        records: records.clone(),
        origin: OWN,
    };
    segment(meta, seq, (*epoch, 0), &marker);
}

/// A member has the journals of both tenures. It keeps every row until the log has it, and
/// none longer, whether it gets the copies ahead of the markers or behind them.
#[test]
fn copies_of_a_change_whose_name_ended_stay_until_it_ships() {
    let (_meta, markers, [two, three]) = name_ended_but_place_carried();
    for behind in [false, true] {
        let member = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
        let put = || {
            member.member_copy_put(2, 3, &two).unwrap();
            member.member_copy_put(3, 3, &three).unwrap();
        };
        if !behind {
            put();
        }
        for (seq, marker) in (3..).zip(&markers) {
            read_marker(&member, seq, marker);
        }
        if behind {
            put();
        }
        let live = |epoch| {
            let copy = member.member_copy(epoch).unwrap();
            let rows = copy.map_or(Vec::new(), |(_, rows)| rows);
            rows.iter().filter(|t| !t.records.is_empty()).count()
        };
        assert_eq!((live(2), live(3)), (3, 3), "behind: {behind}");
        for (n, tx) in (1..).zip(&three) {
            segment(&member, 4 + n, (3, tx.last), tx);
            let left = three.len() - n as usize;
            assert_eq!((live(2), live(3)), (left, left), "behind: {behind}");
        }
        let left = member.member_copy_epochs().unwrap();
        assert_eq!(left, Vec::<u64>::new(), "behind: {behind}");
        // (No later claim came: the node may leave.)
        let held = member.held_for_others().unwrap();
        assert_eq!(held.total(), 0, "behind: {behind}");
    }
}

/// The next claims say how far they carry epoch 3, and die ahead of their uploads. What they
/// carry of it stays until the log has it: at the marker, in a copy made after it, and at a
/// rebuild. The rest goes at the marker. A copy that is judged later keeps it too: of an
/// epoch the store knows the farthest end that any claim named, and the first claim had
/// carried all of epoch 1.
#[test]
fn a_later_marker_judges_such_a_copy_by_its_place() {
    let (_meta, markers, [_, three]) = name_ended_but_place_carried();
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    for (carried, claims) in [(3, 1), (3, 2), (1, 1), (1, 2)] {
        let through = three[carried - 1].last;
        let mut log = markers.to_vec();
        log.push((4, marker(&[(1, 0), (3, through)])));
        if claims == 2 {
            log.push((5, marker(&[(1, 0), (3, through), (4, 0)])));
        }
        for how in ["marker", "put", "rebuild"] {
            let member = store(&base);
            let read = |meta: &Meta| {
                for (seq, marker) in (3..).zip(&log) {
                    read_marker(meta, seq, marker);
                }
            };
            if how != "put" {
                member.member_copy_put(3, 3, &three).unwrap();
            }
            if how == "rebuild" {
                let side = store(&base);
                read(&side);
                member
                    .replace_ns_from_rebuilt(&side, &Default::default())
                    .unwrap();
            } else {
                read(&member);
            }
            if how == "put" {
                member.member_copy_put(3, 3, &three).unwrap();
            }
            let live = || {
                let copy = member.member_copy(3).unwrap();
                let rows = copy.map_or(Vec::new(), |(_, rows)| rows);
                let live = rows.iter().filter(|t| !t.records.is_empty());
                live.map(|t| t.first).collect::<Vec<_>>()
            };
            let what = format!("{carried} carried, {claims} claims, {how}");
            let kept = if how == "marker" { carried } else { 3 };
            let want: Vec<_> = three[..kept].iter().map(|t| t.first).collect();
            assert_eq!(live(), want, "{what}");
            let at = 3 + log.len() as u64;
            let epoch = log.last().unwrap().0;
            for (seq, tx) in (at..).zip(&three[..kept]) {
                segment(&member, seq, (epoch, tx.last), tx);
            }
            let left = member.member_copy_epochs().unwrap();
            assert_eq!(left, Vec::<u64>::new(), "{what}");
        }
    }
}

/// A claim carried epoch 3 whole and died ahead of its upload. The next one's marker names
/// that epoch with less. The rows it had taken over from epoch 1 stay until the log has them,
/// as long as the marker does not name epoch 1 itself: the farther word about epoch 3 stands.
#[test]
fn a_marker_that_names_less_of_an_epoch_drops_no_older_row_that_was_carried() {
    let (_meta, markers, [_, three]) = name_ended_but_place_carried();
    for less in [0, three[0].last] {
        let member = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
        member.member_copy_put(3, 3, &three).unwrap();
        // (Without the first claim's marker, which carried all of epoch 1: the store knows
        // the farthest end that any claim named.)
        let log = [
            markers[1].clone(),
            (4, marker(&[(1, 0), (3, three[2].last)])),
            (5, marker(&[(3, less), (4, 0)])),
        ];
        for (seq, marker) in (3..).zip(&log) {
            read_marker(&member, seq, marker);
        }
        let (_, copy) = member.member_copy(3).unwrap().expect("the copy");
        let live = copy.iter().filter(|t| !t.records.is_empty());
        assert_eq!(live.count(), 3, "less: {less}, {copy:?}");
        for (seq, tx) in (7..).zip(&three) {
            segment(&member, seq, (5, tx.last), tx);
        }
        let left = member.member_copy_epochs().unwrap();
        assert_eq!(left, Vec::<u64>::new(), "less: {less}");
    }
}

/// A claim without a tail names only the epoch before its own. It ends the ones below too:
/// their copies go, those made later as well, also if no marker ever named their epoch.
#[test]
fn a_claim_without_a_tail_ends_an_epoch_that_no_marker_names() {
    let (_meta, markers, [_, three]) = name_ended_but_place_carried();
    let (_, said) = &markers[1];
    for before in [None, Some((3, said.clone()))] {
        for behind in [false, true] {
            let member = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
            let put = || member.member_copy_put(3, 3, &three).unwrap();
            if let Some(before) = &before {
                read_marker(&member, 4, before);
            }
            if !behind {
                put();
                assert_eq!(member.member_copy_epochs().unwrap(), [3]);
            }
            read_marker(&member, 5, &(5, marker(&[(4, 0)])));
            if behind {
                put();
            }
            let left = member.held_for_others().unwrap();
            assert_eq!(left.total(), 0, "{before:?}, behind: {behind}");
        }
    }
}

/// Another node's claim carried the place of a delegate's release and uploaded nothing. This
/// node still has the row in its journal, and takes the lease with a marker that ends the
/// name of epoch 1 and says nothing of epoch 2. It ships the release under that name all the
/// same: a member kept its copy for the first claim, and knows the row by nothing else.
#[test]
fn a_release_keeps_the_name_that_an_earlier_claim_kept_in_the_copies() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let appended = meta.apply_delegate_tx(&[release()], None, GEN, 1, Default::default());
    assert!(appended.unwrap());
    let rows = journal(&meta);
    meta.backup_append(1, &rows).unwrap();
    let first = [(1, rows[0].last)];
    gate_marked(&meta, &first, &marker(&first)).unwrap();
    let two = journal(&meta);
    let name = &two[0].records[0];
    assert!(
        matches!(name, LogRecord::TailOf { epoch: 1, .. }),
        "premise: {two:?}"
    );
    let member = store(&base);
    member.member_copy_put(2, 3, &two).unwrap();
    let theirs = (3, marker(&[(1, 0), (2, two[0].last)]));
    let ours = (4, marker(&[(1, 0), (3, 0)]));
    read_marker(&meta, 3, &theirs);
    read_marker(&member, 3, &theirs);
    gate_marked(&meta, &[(3, 0)], &ours.1).unwrap();
    let four = journal(&meta);
    assert_eq!(four.len(), 1, "premise: {four:?}");
    read_marker(&member, 4, &ours);
    assert_eq!(member.member_copy_epochs().unwrap(), [2], "{four:?}");
    segment(&member, 5, (4, four[0].last), &four[0]);
    let left = member.held_for_others().unwrap();
    assert_eq!(left.total(), 0, "{four:?}");
}

/// The same if the row does not stay where it is: the tail of epoch 3 has another change,
/// and lacks the release. This node's journal gets both anew. No ordinary run gets here: the
/// claim of epoch 3 journals the release ahead of its own rows, so its tail lacks it only if
/// copies were lost.
#[test]
fn a_release_that_is_journaled_again_keeps_that_name_too() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let appended = meta.apply_delegate_tx(&[release()], None, GEN, 1, Default::default());
    assert!(appended.unwrap());
    let rows = journal(&meta);
    meta.backup_append(1, &rows).unwrap();
    let first = [(1, rows[0].last)];
    gate_marked(&meta, &first, &marker(&first)).unwrap();
    let two = journal(&meta);
    let name = &two[0].records[0];
    let named = |r: &LogRecord| matches!(r, LogRecord::TailOf { epoch: 1, .. });
    assert!(named(name), "premise: {two:?}");
    let rid = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    let other = BackupTx {
        first: 1,
        last: 2,
        records: vec![chmod(ino(1), 0o700, 30), LogRecord::Completed { rid }],
        origin: OWN,
    };
    let member = store(&base);
    member.member_copy_put(2, 3, &two).unwrap();
    let theirs = (3, marker(&[(1, 0), (2, two[0].last)]));
    let ours = (4, marker(&[(1, 0), (3, other.last)]));
    read_marker(&meta, 3, &theirs);
    read_marker(&member, 3, &theirs);
    meta.backup_append(3, std::slice::from_ref(&other)).unwrap();
    gate_marked(&meta, &[(3, other.last)], &ours.1).unwrap();
    let four = journal(&meta);
    assert_eq!(four.len(), 2, "premise: {four:?}");
    let again = four.iter().find(|t| t.records.contains(&release()));
    let again = again.expect("the release");
    assert_eq!(again.records[0], *name, "{four:?}");
    read_marker(&member, 4, &ours);
    assert_eq!(member.member_copy_epochs().unwrap(), [2], "{four:?}");
    for (seq, tx) in (5..).zip(&four) {
        segment(&member, seq, (4, tx.last), tx);
    }
    let left = member.held_for_others().unwrap();
    assert_eq!(left.total(), 0, "{four:?}");
}

/// The claimant dies, ahead of its upload or behind it. The next claim has the copies of
/// both tenures: the log gets each change once, also the release.
#[test]
fn a_release_whose_name_ended_is_shipped_once() {
    let (_meta, markers, [two, three]) = name_ended_but_place_carried();
    for shipped in 0..=three.len() {
        let next = store(&[mkdir(ROOT_INO, "d", ino(1)), grant()]);
        for (seq, marker) in (3..).zip(&markers) {
            read_marker(&next, seq, marker);
        }
        for (seq, tx) in (5..).zip(&three[..shipped]) {
            segment(&next, seq, (3, tx.last), tx);
        }
        next.backup_append(2, &two).unwrap();
        next.backup_append(3, &three).unwrap();
        let held = [2, 3].map(|e| (e, [&two, &three][e as usize - 2].last().unwrap().last));
        gate_marked(&next, &held, &marker(&held)).unwrap();
        let again = journal(&next);
        let left: Vec<_> = again.iter().map(|t| t.origin).collect();
        let want: Vec<_> = three[shipped..].iter().map(|t| t.origin).collect();
        assert_eq!(left, want, "{shipped} shipped: {again:?}");
    }
}

/// The kernel hears of a delegate's change that the gate took out and journals again in its
/// place, as of the root's rows around it.
#[test]
fn a_moved_append_is_reported_like_a_carried_row() {
    let (meta, tail) = stream_with_a_drop(ino(1));
    let told = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let hook = told.clone();
    meta.set_foreign_apply_hook(Box::new(move |records| {
        hook.lock().unwrap().extend(records.to_vec());
    }));
    let report = gate_over(&meta, &[(1, tail.last().unwrap().last)]);
    assert_eq!(report.own_moved, 3, "{report:?}");
    let created = |records: &[LogRecord]| -> Vec<u64> {
        let of = |r: &LogRecord| match r {
            LogRecord::Create { ino, .. } => Some(*ino),
            _ => None,
        };
        records.iter().filter_map(of).collect()
    };
    let rows: Vec<_> = journal(&meta).into_iter().flat_map(|t| t.records).collect();
    assert_eq!(created(&rows), [ino(2), ino(11), ino(14)]);
    let told = told.lock().unwrap();
    assert_eq!(created(&told), created(&rows));
}

/// Two delegates refuse one request: each refusal has its place in its stream, though
/// the first has the outcome.
#[test]
fn a_second_refusal_of_a_request_keeps_its_place() {
    let base = [mkdir(ROOT_INO, "d", ino(1)), grant()];
    let meta = store(&base);
    meta.set_holder_epoch(1);
    let own = create(ino(1), "a", ino(2), 5);
    run_own(&meta, RowCommit::ROOT_GROUP, &[own]);
    let rid = Rid {
        node: 9,
        incarnation: 1,
        seq: 1,
    };
    let refused = [LogRecord::Refused {
        rid,
        code: Code::NotFound,
    }];
    for (gen, _) in STREAMS {
        let appended = meta.apply_delegate_tx(&refused, Some(rid), gen, 1, Default::default());
        assert!(appended.unwrap());
    }
    let rows = journal(&meta);
    assert_eq!(rows.len(), 3);
    let report = gate(&meta, 1, &rows);
    assert_eq!(report.own_moved, 2, "{report:?}");
    let origins: Vec<_> = journal(&meta).iter().map(|t| t.origin).collect();
    assert_eq!(origins, [OWN, (GEN, 1), (GEN + 1, 1)]);
}

/// SplitMix64.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

/// The delegate streams of the random test, with their holders.
const STREAMS: [(u64, u64); 2] = [(GEN, B), (GEN + 1, 4)];

/// A change as it was first run.
#[derive(Clone, Debug)]
struct Change {
    /// The position in a delegate's stream; `None`: the root's own.
    by: Option<(u64, u64)>,
    records: Vec<LogRecord>,
    /// The names it touches; `e` stands for that folder's delegation.
    keys: Vec<&'static str>,
    /// What it rests on in the other stream.
    deps: Position,
}

impl Change {
    /// Whether `later` keeps its place behind this one: a name or the stream is the
    /// same, or it rests on this one.
    fn binds(&self, later: &Change) -> bool {
        self.keys.iter().any(|k| later.keys.contains(k))
            || self.by.is_some_and(|(gen, idx)| {
                later.by.is_some_and(|(of, _)| of == gen)
                    || later.deps.streams.get(gen).is_some_and(|to| idx <= to)
            })
    }
}

/// Changes by the root and two delegates, in the order in which they ran, on the names
/// `a` to `c` of `d` and on the delegation of `e`.
struct History {
    truth: Meta,
    all: Vec<Change>,
    next_idx: [u64; 2],
    held: bool,
    /// A delegate may drop a held change: such a record is no copy's to ship, so only
    /// one node claims.
    drops: bool,
}

impl History {
    /// Runs the next change on `meta`, by the root or a delegate, on what is there.
    fn run(&mut self, dice: &mut Dice, meta: &Meta) {
        let at = self.all.len() as u64;
        let time_ns = 100 + at as i64;
        let new = ino(100 + at);
        let names = ["a", "b", "c"];
        let name = names[dice.roll(3) as usize];
        let to = names[dice.roll(3) as usize];
        let there = |n: &str| self.truth.lookup(ino(1), n).unwrap();
        let (mut stream, mut keys) = (dice.roll(4).checked_sub(2), vec![name]);
        let record = match (there(name), dice.roll(8)) {
            _ if self.drops && stream.is_some() && dice.roll(6) == 0 => {
                keys = Vec::new();
                LogRecord::DropHeld {
                    ino: ino(99),
                    chunks: Vec::new(),
                    rolled_back: vec![((1_000 + at, 1), None)],
                    fills: Vec::new(),
                    queued: Vec::new(),
                }
            }
            (_, 0) => {
                keys = vec!["e"];
                stream = self.held.then_some(0);
                self.held = !self.held;
                if self.held {
                    LogRecord::delegate_one(B, GEN, ino(9), SubtreeKind::Placed)
                } else {
                    LogRecord::SubtreeReleased {
                        node: B,
                        gen: GEN,
                        dir: ino(9),
                        at: 1,
                    }
                }
            }
            (None, 1 | 2) => mkdir(ino(1), name, new),
            (None, _) => create(ino(1), name, new, time_ns),
            (Some(attr), 1 | 2 | 5) if attr.kind == InodeKind::Dir => {
                create(attr.ino, &format!("in{at}"), new, time_ns)
            }
            (Some(_), 1 | 2) => LogRecord::Unlink {
                parent: ino(1),
                name: name.into(),
                time_ns,
            },
            (Some(_), 3 | 4) if to != name && there(to).is_none() => {
                keys.push(to);
                LogRecord::Rename {
                    parent: ino(1),
                    name: name.into(),
                    new_parent: ino(1),
                    new_name: to.into(),
                    time_ns,
                }
            }
            (Some(attr), _) => chmod(attr.ino, 0o600 + dice.roll(64) as u32, time_ns),
        };
        let rid = Rid {
            node: stream.map_or(2, |s| STREAMS[s as usize].1),
            incarnation: 1,
            seq: at + 1,
        };
        let mut change = Change {
            by: None,
            records: vec![record],
            keys,
            deps: Position::ZERO,
        };
        if !change.keys.is_empty() && change.keys != ["e"] {
            change.records.push(LogRecord::Completed { rid });
        }
        if let Some(stream) = stream.map(|s| s as usize) {
            self.next_idx[stream] += 1;
            change.by = Some((STREAMS[stream].0, self.next_idx[stream]));
            let (other, _) = STREAMS[1 - stream];
            // (What it read there: a change of the same name, or any other.)
            let any = dice.roll(3) == 0;
            let read = |c: &&Change| {
                c.by.is_some_and(|(gen, _)| gen == other)
                    && (any || c.keys.iter().any(|k| change.keys.contains(k)))
            };
            if let Some((gen, idx)) = self.all.iter().rev().find(read).and_then(|c| c.by) {
                change.deps.streams.raise(gen, idx);
            }
            append(meta, &change);
        } else {
            run_own(meta, RowCommit::ROOT_GROUP, &change.records);
        }
        // (Numbers above all of the journal's: a drop comes after what it names.)
        let rows: Vec<u64> = (1_000_000 * at..).take(change.records.len()).collect();
        self.truth
            .apply_segment_rows(
                1_000 + at,
                1,
                0,
                &rows,
                &[],
                &change.records,
                &Default::default(),
            )
            .unwrap();
        self.all.push(change);
    }

    /// Which change the journal row `tx` is.
    fn find(&self, tx: &BackupTx) -> usize {
        let row = |r: &&LogRecord| !matches!(r, LogRecord::TailOf { .. });
        let by = (tx.origin.0 != 0).then_some(tx.origin);
        let same = |c: &Change| c.by == by && c.records.iter().eq(tx.records.iter().filter(row));
        let found = self.all.iter().position(same);
        found.unwrap_or_else(|| panic!("{tx:?} is none of {:#?}", self.all))
    }
}

/// Appends the delegates' rows that `meta` lacks, as their streams do.
fn stream(meta: &Meta, history: &History) {
    let from = STREAMS.map(|(gen, _)| (gen, meta.log_stream_idx(gen).unwrap()));
    for change in &history.all {
        if from
            .iter()
            .any(|(gen, from)| change.by.is_some_and(|(of, idx)| of == *gen && idx > *from))
        {
            append(meta, change);
        }
    }
}

fn append(meta: &Meta, change: &Change) {
    let rid = rid_of(&change.records);
    let (gen, idx) = change.by.unwrap();
    meta.apply_delegate_tx(&change.records, rid, gen, idx, change.deps)
        .unwrap();
}

/// The rows of `meta`'s journal, without holes.
fn journal(meta: &Meta) -> Vec<BackupTx> {
    let mut rows = meta.journal_txs_from(1, 10_000).unwrap();
    rows.retain(|t| !t.records.is_empty());
    rows
}

/// What each delegate's row in `meta`'s journal rests on.
fn deps(meta: &Meta) -> HashMap<(u64, u64), Position> {
    let mut out = HashMap::new();
    for (gen, _) in STREAMS {
        let rows = meta.delegate_deps_from(gen, 0).unwrap();
        out.extend(rows.into_iter().map(|(idx, deps)| ((gen, idx), deps)));
    }
    out
}

/// The log: each segment with its position, and what of it each node has.
struct Log {
    segments: Vec<((u64, u64), BackupTx)>,
    /// The base's segments, ahead of these.
    base: u64,
    has: [usize; 2],
}

impl Log {
    /// Uploads `tx` of the journal of `meta`, node `by`, which has the whole log.
    fn ship(&mut self, meta: &Meta, by: usize, (epoch, through): (u64, u64), tx: &BackupTx) {
        self.segments.push(((epoch, through), tx.clone()));
        self.has[by] = self.segments.len();
        let seq = self.base + self.segments.len() as u64;
        let rows: Vec<u64> = (tx.first..=tx.last).collect();
        let pos = JournalPos {
            epoch,
            jseq: through,
        };
        if rows.is_empty() {
            meta.ack_own_marker(seq, pos, &tx.records).unwrap();
        } else {
            meta.ack_shipped(&rows, seq, Some((pos, &tx.records)))
                .unwrap();
        }
        meta.session().advance_rows(seq, Some(pos), &rows);
    }

    /// Node `by`, not the root, reads the log to its end, and so learns what it lost.
    fn read(&mut self, meta: &Meta, by: usize) {
        for (n, (pos, tx)) in self.segments.iter().enumerate().skip(self.has[by]) {
            segment(meta, self.base + n as u64 + 1, *pos, tx);
            meta.strand_deposed(pos.0).unwrap();
        }
        self.has[by] = self.segments.len();
    }
}

/// One history of changes under two to four tenures of two nodes, each claim with its
/// marker in the log. In between: uploads of any length, with a change that waits for
/// its file's data; a restart of the claimant; a cut of the backup's copy anywhere
/// behind the last change of the root; delegates' rows that the copy has only as holes.
/// The node that is not the root keeps a copy of what was confirmed, by the log's
/// rules, and has every such change until the log has it. In the last round a confirmed
/// change of the root may be missing in the copy: then the gate may stay shut, but
/// loses no confirmed append without a word. Returns how many rows moved, and whether a
/// gate stayed shut.
fn random_takeovers(seed: u64) -> (usize, bool) {
    let dice = &mut Dice(seed);
    let base = [
        mkdir(ROOT_INO, "d", ino(1)),
        mkdir(ROOT_INO, "e", ino(9)),
        grant(),
        create(ino(1), "a", ino(2), 5),
        LogRecord::delegate_one(B, GEN, ino(9), SubtreeKind::Placed),
        mkdir(ROOT_INO, "f", ino(8)),
        LogRecord::delegate_one(STREAMS[1].1, STREAMS[1].0, ino(8), SubtreeKind::Placed),
    ];
    let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
    let open = |node: usize| Meta::open(dirs[node].path().join("m")).unwrap();
    let mut nodes = vec![open(0), open(1)];
    nodes.iter().for_each(|m| fill(m, &base));
    let drops = dice.roll(3) == 0;
    let mut history = History {
        truth: store(&base),
        all: Vec::new(),
        next_idx: [0; 2],
        held: true,
        drops,
    };
    let mut tails: Vec<(u64, u64, Vec<BackupTx>)> = Vec::new();
    // (Of its own, so that a seed keeps its history.) The epochs that the lease names no
    // node for any more.
    let (words, mut unnamed) = (&mut Dice(!seed), Vec::new());
    let mut holes = false;
    // The backup of the round before, its epoch, and what it confirmed then.
    let mut before = (0, 0, Vec::new());
    let mut log = Log {
        segments: Vec::new(),
        base: base.len() as u64,
        has: [0; 2],
    };
    let (mut root, mut moved, mut trail) = (0, 0, String::new());
    nodes[0].set_holder_epoch(1);
    let rounds = 2 + dice.roll(3);
    for epoch in 1..=rounds {
        let meta = &nodes[root];
        for _ in 0..dice.roll(5) {
            history.run(dice, meta);
        }
        let mut rows = journal(meta);
        if dice.roll(3) == 0 {
            // (The copy is from before the upload, or from after it.)
            // One change may wait for its file's data, and what stands on it waits
            // too; the rest goes ahead.
            let upto = dice.roll(rows.len() as u64 + 1) as usize;
            let waits = (dice.roll(2) == 0).then(|| dice.roll(rows.len() as u64 + 1) as usize);
            let mut waiting: Vec<&Change> = Vec::new();
            let (mut through, mut shipped) = (0, Vec::new());
            for (i, tx) in rows[..upto].iter().enumerate() {
                let at = history.find(tx);
                let change = &history.all[at];
                if Some(i) == waits || waiting.iter().any(|w| w.binds(change)) {
                    waiting.push(change);
                    continue;
                }
                if waiting.is_empty() {
                    through = tx.last;
                }
                log.ship(meta, root, (epoch, through), tx);
                shipped.push(at);
            }
            trail += &format!("\nepoch {epoch} ships {shipped:?}");
            if dice.roll(2) == 0 {
                rows = journal(meta);
            }
        }
        let next = if drops { root } else { dice.roll(2) as usize };
        let change = |t: &BackupTx| &history.all[history.find(t)];
        // What the backup confirmed: all of the root's own changes at least.
        let own = |t: &BackupTx| t.origin.0 == 0;
        let own = rows.iter().rposition(own).map_or(0, |i| i + 1);
        let cut = own + dice.roll((rows.len() - own) as u64 + 1) as usize;
        let named = cut + dice.roll((rows.len() - cut) as u64 + 1) as usize;
        let through = cut.checked_sub(1).map_or(0, |i| rows[i].last);
        let backup = &nodes[1 - root];
        if dice.roll(2) == 0 {
            log.read(backup, 1 - root);
        }
        backup.member_copy_put(epoch, 3, &rows[..cut]).unwrap();
        log.read(backup, 1 - root);
        let kept = backup
            .member_copy(epoch)
            .unwrap()
            .map_or(Vec::new(), |c| c.1);
        for tx in &rows[..cut] {
            let there = (kept.iter()).any(|t| t.first == tx.first && !t.records.is_empty());
            let mut shipped = log.segments.iter().filter(|(_, t)| t.first <= t.last);
            assert!(
                there || shipped.any(|(_, t)| history.find(t) == history.find(tx)),
                "the backup lost the confirmed change {}: seed {seed} epoch {epoch}{trail}\n{tx:?}",
                history.find(tx)
            );
        }
        // Its copy of the epoch before has what that one confirmed, too: the last claim
        // carries it, and may have uploaded a part of it since.
        // (Not an undecided drop: no claim ships one, the marker that names its epoch ends it
        // in every copy, and the delegate sends it again.)
        let earlier = std::mem::replace(&mut before, (1 - root, epoch, rows[..cut].to_vec()));
        if (earlier.0, earlier.1 + 1) == (1 - root, epoch) && !holes {
            let kept = backup.member_copy(earlier.1).unwrap();
            let kept = kept.map_or(Vec::new(), |c| c.1);
            let drop = |t: &&BackupTx| matches!(t.records.last(), Some(LogRecord::DropHeld { .. }));
            for tx in earlier.2.iter().filter(|t| !drop(t)) {
                let there = (kept.iter()).any(|t| t.first == tx.first && !t.records.is_empty());
                let mut shipped = log.segments.iter().filter(|(_, t)| t.first <= t.last);
                assert!(
                    there || shipped.any(|(_, t)| history.find(t) == history.find(tx)),
                    "the backup's copy of epoch {} lost the change {}: seed {seed} epoch \
                     {epoch}{trail}\n{tx:?}",
                    earlier.1,
                    history.find(tx)
                );
            }
        }
        if rows.is_empty() {
            meta.set_holder_epoch(epoch + 1);
            continue;
        }
        let mut copy = rows[..named].to_vec();
        if dice.roll(3) == 0 {
            // (A member copy keeps none of the delegates' rows, but has them as holes.
            // Not those that a later change of the root stands on: such a claim
            // cannot do without them.)
            let needed = (0..named).rev().find(|i| {
                let keys = &change(&rows[*i]).keys;
                let on_it = |t: &BackupTx| {
                    let later = change(t);
                    later.by.is_none() && later.keys.iter().any(|k| keys.contains(k))
                };
                rows[*i].origin.0 != 0 && rows[*i..named].iter().any(on_it)
            });
            let from = needed.map_or(0, |i| i + 1);
            for tx in copy[from..].iter_mut().filter(|t| t.origin.0 != 0) {
                tx.records.clear();
                holes = true;
            }
        }
        let mut lost = false;
        if epoch == rounds && dice.roll(4) == 0 {
            let of_root = |i: &usize| rows[*i].origin.0 == 0;
            let of_root: Vec<usize> = (0..cut).filter(of_root).collect();
            if !of_root.is_empty() {
                let i = of_root[dice.roll(of_root.len() as u64) as usize];
                trail += &format!("\nthe copy lacks {}", history.find(&rows[i]));
                copy[i].records.clear();
                lost = true;
            }
        }
        if dice.roll(2) == 0 {
            unnamed.extend(tails.drain(..).map(|(epoch, ..)| (epoch, 0)));
        }
        let copied = |t: &BackupTx| match t.records.is_empty() {
            true => "-".to_string(),
            false => history.find(t).to_string(),
        };
        let confirmed: Vec<_> = rows[..cut].iter().map(|t| t.origin).collect();
        tails.push((epoch, through, copy));
        trail += &format!("\nepoch {epoch} by node {root}, tails");
        for (epoch, through, rows) in &tails {
            let rows: Vec<_> = rows
                .iter()
                .map(|t| (t.last <= *through, copied(t)))
                .collect();
            trail += &format!(" {epoch}:{rows:?}");
        }
        root = next;
        if dice.roll(3) == 0 {
            trail += &format!("\nnode {root} restarts");
            drop(nodes.remove(root));
            nodes.insert(root, open(root));
        }
        let meta = &nodes[root];
        let held: Vec<_> = tails.iter().map(|(e, through, _)| (*e, *through)).collect();
        // (The marker may name an epoch of which nothing comes under its own name.)
        let mut said = held.clone();
        if words.roll(2) == 0 {
            said.extend(&unnamed);
            said.sort_unstable();
        }
        trail += &format!("\nmarker {said:?}");
        let marker = marker(&said);
        // (No row of the journal, and so no span.)
        let segment = BackupTx {
            first: 1,
            last: 0,
            records: marker.clone(),
            origin: OWN,
        };
        log.ship(meta, root, (epoch + 1, 0), &segment);
        for (epoch, _, rows) in &tails {
            meta.backup_append(*epoch, rows).unwrap();
        }
        let had = deps(meta);
        let told = |what: String| {
            let all = (0..).zip(&history.all);
            let all: String = all.map(|(i, c)| format!("\n{i}: {c:?}")).collect();
            format!("{what}: seed {seed} epoch {epoch}{trail}{all}")
        };
        let report = match gate_marked(meta, &held, &marker) {
            Ok(report) => report,
            Err(_) if lost => return (moved, true),
            Err(e) => panic!("{}", told(format!("shut: {e}"))),
        };
        assert_eq!(
            (report.other_content, report.left_ahead),
            (0, 0),
            "seed {seed}"
        );
        moved += report.own_moved;
        let has = deps(meta);
        for (at, deps) in &has {
            let kept = had.get(at).is_none_or(|had| had == deps);
            assert!(kept, "{}", told(format!("{at:?} lost what it rests on")));
            let change = history.all.iter().find(|c| c.by == Some(*at)).unwrap();
            for (gen, idx) in change.deps.streams.iter() {
                let there = meta.log_stream_idx(gen).unwrap() >= idx;
                assert!(there, "{}", told(format!("{at:?} without its {idx}")));
            }
        }
        let mut last = HashMap::new();
        for tx in journal(meta).iter().filter(|t| t.origin.0 != 0) {
            let before = last.insert(tx.origin.0, tx.origin.1).unwrap_or(0);
            let text = || told(format!("{:?} is behind {before}", tx.origin));
            assert!(before < tx.origin.1, "{}", text());
        }
        if lost {
            for at in confirmed {
                let gone = had.contains_key(&at) && !has.contains_key(&at);
                let in_log = log.segments.iter().any(|(_, tx)| tx.origin == at);
                assert!(
                    !gone || in_log,
                    "{}",
                    told(format!("confirmed {at:?} is gone"))
                );
            }
            return (moved, false);
        }
        assert_eq!(report.own_returned, 0, "{}", told("returned".into()));
        stream(meta, &history);
    }

    let meta = &nodes[root];
    stream(meta, &history);
    for tx in journal(meta) {
        log.segments.push(((rounds + 1, tx.last), tx));
    }
    // The backup keeps no row that the log has. (Not judged where a claim had a hole for a
    // delegate's row: the delegate sends it again, and it ships under no name. The backup
    // then keeps its copy of a release for good, with or without the names.)
    let backup = &nodes[1 - root];
    log.read(backup, 1 - root);
    let kept = backup.member_copy_epochs().unwrap().into_iter().map(|e| {
        let rows = backup.member_copy(e).unwrap().map_or(Vec::new(), |c| c.1);
        (e, rows)
    });
    let kept: Vec<_> = kept
        .filter(|(_, rows)| rows.iter().any(|t| !t.records.is_empty()))
        .collect();
    assert!(
        holes || kept.is_empty(),
        "copies for good: seed {seed}{trail}\n{kept:?}\nlog: {:#?}",
        log.segments
    );
    let changes = log.segments.iter().filter(|(_, tx)| tx.first <= tx.last);
    let mut order: Vec<usize> = Vec::new();
    for (_, tx) in changes {
        let mut at = history.find(tx);
        if tx.origin.0 == 0 {
            // (The grants look alike: the next one of them.)
            let alike = |i: &usize| history.all[*i].records == history.all[at].records;
            let nth = order.iter().filter(|i| alike(i)).count();
            at = (0..history.all.len()).filter(alike).nth(nth).unwrap_or(at);
        }
        order.push(at);
    }
    let name = |i: usize| {
        let c = &history.all[i];
        let kind = format!("{:?}", c.records[0]);
        let kind = kind
            .split_whitespace()
            .next()
            .unwrap_or_default()
            .to_string();
        let by = match c.by {
            Some((gen, idx)) => format!("{}#{idx}", gen - GEN),
            None => "root".into(),
        };
        format!("{i}:{by} {kind} {}", c.keys.join(" "))
    };
    let shown = || {
        let mut out = format!("seed {seed}\nran:");
        (0..history.all.len()).for_each(|i| out += &format!(" [{}]", name(i)));
        out += "\nlog:";
        order
            .iter()
            .for_each(|i| out += &format!(" [{}]", name(*i)));
        out + &trail
    };
    let mut once = order.clone();
    once.sort_unstable();
    let all: Vec<usize> = (0..history.all.len()).collect();
    assert_eq!(once, all, "each change once: {}", shown());
    for (n, i) in order.iter().enumerate() {
        for j in &order[..n] {
            let (a, b) = (&history.all[*j], &history.all[*i]);
            assert!(!a.binds(b) || j < i, "{j} is ahead of {i}: {}", shown());
        }
    }
    let replica = store(&base);
    for (seq, (pos, tx)) in (base.len() as u64 + 1..).zip(&log.segments) {
        segment(&replica, seq, *pos, tx);
    }
    let state = |m: &Meta| {
        let table = m.delegation_table();
        let e = table.iter().any(|d| (d.gen, d.dir) == (GEN, ino(9)));
        let c = m.lookup(ino(1), "c").unwrap().map(|a| (a.ino, a.mode));
        (seen(m), c, e)
    };
    let want = state(&history.truth);
    assert_eq!(state(&replica), want, "a replica: {}", shown());
    assert_eq!(state(meta), want, "the node: {}", shown());
    (moved, false)
}

/// `RECLAIM_ORDER_SEEDS`: how many.
#[test]
fn whatever_the_takeovers_the_log_has_each_change_once_and_in_order() {
    let seeds = std::env::var("RECLAIM_ORDER_SEEDS").map_or(100, |v| v.parse().unwrap());
    let (mut moved, mut shut) = (0, 0);
    for seed in 0..seeds {
        let (rows, stayed_shut) = random_takeovers(seed);
        moved += rows;
        shut += usize::from(stayed_shut);
    }
    assert!(moved > 0 && shut > 0, "vacuous: {moved} moved, {shut} shut");
}

/// Prints each seed's result (a measurement, not a check).
#[test]
#[ignore]
fn each_seed() {
    std::panic::set_hook(Box::new(|_| {}));
    let seeds = std::env::var("RECLAIM_ORDER_SEEDS").map_or(100, |v| v.parse().unwrap());
    for seed in 0..seeds {
        match std::panic::catch_unwind(|| random_takeovers(seed)) {
            Ok(_) => println!("SEED {seed} right"),
            Err(e) => {
                let text = e.downcast_ref::<String>().cloned().unwrap_or_default();
                println!("SEED {seed} WRONG {}", text.replace('\n', " ~ "));
            }
        }
    }
}
