//! A row that the previous holder shipped ahead of one it held back, in a copy that a node still
//! has after a restart: a takeover must not put it into the log a second time.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{BackupTx, JournalPos, LogRecord, Meta, MetaStore, Rid, SubtreeKind};

const ALL: [(By, bool); 4] = [
    (By::Holder, false),
    (By::Holder, true),
    (By::Successor, false),
    (By::Successor, true),
];
const GEN: u64 = (1 << 32) | 1;

fn rid(seq: u64) -> Rid {
    Rid {
        node: 2,
        incarnation: 1,
        seq,
    }
}

fn ino(n: u64) -> u64 {
    (1 << 40) | n
}

fn create(name: &str, n: u64) -> Vec<LogRecord> {
    vec![
        LogRecord::Create {
            parent: ROOT_INO,
            name: name.into(),
            ino: ino(n),
            mode: 0o644,
            uid: 0,
            gid: 0,
            time_ns: 10,
        },
        LogRecord::Completed { rid: rid(n) },
    ]
}

fn mode(n: u64, mode: u32, by: u64) -> Vec<LogRecord> {
    vec![
        LogRecord::Setattr {
            ino: ino(n),
            mode: Some(mode),
            uid: None,
            gid: None,
            size: None,
            atime_ns: None,
            mtime_ns: None,
            time_ns: 20,
        },
        LogRecord::Completed { rid: rid(by) },
    ]
}

fn tx(first: u64, records: Vec<LogRecord>) -> BackupTx {
    BackupTx {
        first,
        last: first + records.len() as u64 - 1,
        records,
        origin: (0, 0),
    }
}

/// The rows of this node's journal.
fn journal(meta: &Meta) -> Vec<Vec<LogRecord>> {
    let rows = meta.journal_txs_from(1, 1000).unwrap();
    rows.into_iter().map(|t| t.records).collect()
}

/// A segment of epoch 1 with `row` alone, while the holder's first row stays behind.
fn ships_ahead(meta: &Meta, seq: u64, row: &BackupTx) {
    let rows: Vec<u64> = (row.first..=row.last).collect();
    let origins = vec![(0, 0); rows.len()];
    let none = Default::default();
    meta.apply_segment_rows(seq, 1, 0, &rows, &origins, &row.records, &none)
        .unwrap();
    let at = JournalPos { epoch: 1, jseq: 0 };
    meta.session().advance_rows(seq, Some(at), &rows);
}

/// Who put the rows into the log.
#[derive(Clone, Copy, Debug)]
enum By {
    /// The holder that made them, ahead of one that it held back.
    Holder,
    /// A node that took over from it and carried the first one over.
    Successor,
}

/// The log has `first` and `later`, and not the row before them. This node has a copy of the
/// held row and of `first`. It takes over, after a restart or not: what the journal has then
/// besides the held row, and the store.
fn taken_over(
    before: &[LogRecord],
    first: &[LogRecord],
    later: &[LogRecord],
    by: By,
    restart: bool,
) -> (tempfile::TempDir, Meta, Vec<Vec<LogRecord>>) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("meta.db");
    let mut meta = Meta::open(&db).unwrap();
    if !before.is_empty() {
        meta.apply_segment(1, 1, before, &Default::default())
            .unwrap();
    }
    let held = tx(1, create("held", 1));
    let first = tx(3, first.to_vec());
    let later = tx(first.last + 1, later.to_vec());
    let epoch = match by {
        By::Holder => {
            ships_ahead(&meta, 2, &first);
            ships_ahead(&meta, 3, &later);
            1
        }
        By::Successor => {
            let mut carried = vec![LogRecord::TailOf {
                epoch: 1,
                jseq: first.first,
                last: first.last,
            }];
            carried.extend(first.records.iter().cloned());
            for (seq, records) in [(2, &carried), (3, &later.records)] {
                meta.apply_segment(seq, 2, records, &Default::default())
                    .unwrap();
            }
            2
        }
    };
    if restart {
        meta.sync().unwrap();
        drop(meta);
        meta = Meta::open(&db).unwrap();
    }
    let through = first.last;
    assert!(meta.backup_append(1, &[held, first]).is_ok());
    let (proof, carried) = (Default::default(), Default::default());
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch: epoch + 1,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(constellation_meta::TailArgs {
            epoch: 1,
            through,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap();
    let rows = journal(&meta);
    let is_held = |r: &Vec<LogRecord>| r.contains(&LogRecord::Completed { rid: rid(1) });
    assert!(rows.iter().any(is_held), "the held row is carried");
    let again = rows.into_iter().filter(|r| !is_held(r)).collect();
    // (The folder first: a caller that binds the tuple drops it last.)
    (dir, meta, again)
}

#[test]
fn a_client_operation_does_not_land_twice() {
    for (by, restart) in ALL {
        // Created, then unlinked: the name must not come back.
        let unlink = [
            LogRecord::Unlink {
                parent: ROOT_INO,
                name: "f".into(),
                time_ns: 30,
            },
            LogRecord::Completed { rid: rid(9) },
        ];
        let (_dir, meta, again) = taken_over(&[], &create("f", 2), &unlink, by, restart);
        let back = meta.lookup(ROOT_INO, "f").unwrap().is_some();
        assert!(
            again.is_empty() && !back,
            "{by:?}, restart {restart}: {again:?}"
        );
        // Mode set twice: the first must not win.
        let (_dir, meta, again) = taken_over(
            &create("g", 3),
            &mode(3, 0o600, 7),
            &mode(3, 0o640, 8),
            by,
            restart,
        );
        let now = meta.getattr(ino(3)).unwrap().unwrap().mode & 0o777;
        assert!(
            again.is_empty() && now == 0o640,
            "{by:?}, restart {restart}: {now:o} {again:?}"
        );
    }
}

#[test]
fn an_ended_grant_does_not_come_back() {
    for (by, restart) in ALL {
        let grant = LogRecord::delegate_one(4, GEN, ROOT_INO, SubtreeKind::Placed);
        let end = LogRecord::DelegateNodeEnded {
            node: 4,
            gen: GEN,
            through: 0,
        };
        let (_dir, meta, again) = taken_over(&[], &[grant], &[end], by, restart);
        let live = meta.delegation_table().iter().next().is_some();
        assert!(
            !live && again.is_empty(),
            "{by:?}, restart {restart}: live {live}, {again:?}"
        );
    }
}

#[test]
fn a_leave_that_was_taken_back_does_not_come_back() {
    for (by, restart) in ALL {
        let leave = |req, leaving| LogRecord::NodeLeaving {
            node: 4,
            req,
            leaving,
        };
        let (_dir, _meta, again) =
            taken_over(&[], &[leave(1, true)], &[leave(1, false)], by, restart);
        assert!(again.is_empty(), "{by:?}, restart {restart}: {again:?}");
    }
}
/// Who holds the root folder in the table: node and generation.
fn holder(meta: &Meta) -> Option<(u64, u64)> {
    let table = meta.delegation_table();
    let d = table.iter().find(|d| d.dir == ROOT_INO)?;
    Some((d.node, d.gen))
}

/// The folder went from node 4 to node 5: the older grant must not take it back.
#[test]
fn an_older_grant_does_not_take_a_folder_from_its_later_owner() {
    let grant = |node, gen| LogRecord::delegate_one(node, gen, ROOT_INO, SubtreeKind::Sticky);
    let end = LogRecord::DelegateNodeEnded {
        node: 4,
        gen: GEN,
        through: 0,
    };
    for (by, restart) in ALL {
        let later = [end.clone(), grant(5, GEN + 1)];
        let (_dir, meta, again) = taken_over(&[], &[grant(4, GEN)], &later, by, restart);
        let owner = holder(&meta);
        assert!(
            again.is_empty() && owner == Some((5, GEN + 1)),
            "{by:?}, restart {restart}: owner {owner:?}, {again:?}"
        );
    }
}

/// Released, then granted to the same stream again: the older release must not end the new hold.
#[test]
fn an_older_release_does_not_end_a_later_grant_to_the_same_stream() {
    let grant = |dir| LogRecord::delegate_one(4, GEN, dir, SubtreeKind::Sticky);
    let release = LogRecord::SubtreeReleased {
        node: 4,
        gen: GEN,
        dir: ROOT_INO,
        at: 0,
    };
    for (by, restart) in ALL {
        let first = [release.clone()];
        let (_dir, meta, again) =
            taken_over(&[grant(ROOT_INO)], &first, &[grant(ROOT_INO)], by, restart);
        let owner = holder(&meta);
        assert!(
            again.is_empty() && owner == Some((4, GEN)),
            "{by:?}, restart {restart}: owner {owner:?}, {again:?}"
        );
    }
}

/// An abandon names one generation: said twice, it leaves the node's later one alone.
#[test]
fn an_abandon_said_twice_leaves_a_later_generation_alone() {
    let grant = |gen| LogRecord::delegate_one(4, gen, ROOT_INO, SubtreeKind::Sticky);
    let abandon = [
        LogRecord::GroupAbandoned {
            epoch: 1,
            gen: GEN,
            through_known: 0,
        },
        LogRecord::DelegateNodeEnded {
            node: 4,
            gen: GEN,
            through: 0,
        },
    ];
    for (by, restart) in ALL {
        let (_dir, meta, _) = taken_over(&[grant(GEN)], &abandon, &[grant(GEN + 1)], by, restart);
        let owner = holder(&meta);
        assert!(
            owner == Some((4, GEN + 1)),
            "{by:?}, restart {restart}: owner {owner:?}"
        );
    }
}

/// A second copy of a control row that gets into the log all the same is applied, as at every other
/// node, and counted. (In a test it stops the test, unless that is allowed.)
#[test]
fn a_control_row_in_the_log_twice_is_counted() {
    constellation_meta::allow_control_rows_again_on_this_thread_for_tests();
    let grant = tx(
        3,
        vec![LogRecord::delegate_one(
            4,
            GEN,
            ROOT_INO,
            SubtreeKind::Sticky,
        )],
    );
    let mut again = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 3,
        last: 3,
    }];
    again.extend(grant.records.iter().cloned());
    let meta = Meta::open_in_memory().unwrap();
    ships_ahead(&meta, 1, &grant);
    let end = LogRecord::DelegateNodeEnded {
        node: 4,
        gen: GEN,
        through: 0,
    };
    let none = Default::default();
    meta.apply_segment(2, 1, &[end], &none).unwrap();
    assert_eq!(meta.control_rows_again(), 0);
    meta.apply_segment(3, 2, &again, &none).unwrap();
    assert_eq!(meta.control_rows_again(), 1);
    assert_eq!(holder(&meta), Some((4, GEN)));
    // Carried over once is no second time, nor is an operation of a client.
    let other = Meta::open_in_memory().unwrap();
    other.apply_segment(1, 2, &again, &none).unwrap();
    let mut op = vec![LogRecord::TailOf {
        epoch: 1,
        jseq: 5,
        last: 6,
    }];
    op.extend(create("f", 5));
    other.apply_segment(2, 2, &op, &none).unwrap();
    assert_eq!(other.control_rows_again(), 0);
}

/// A root of epoch 2 that was replaced with a release of node 4's stream still in its journal, as it
/// had carried it over from epoch 1: how often it says that the log has the release again, once the
/// segments of the next root carry it. For each of them: how often it does, and whether it says
/// which row of the stream it is (only then the journal lets go of its own). 0 times: it has the
/// row, but does not say that it is a re-ship.
fn told_by_a_replaced_root(segments: &[(usize, bool)]) -> u64 {
    constellation_meta::allow_control_rows_again_on_this_thread_for_tests();
    let meta = Meta::open_in_memory().unwrap();
    let none = Default::default();
    let grant = LogRecord::delegate_one(4, GEN, ROOT_INO, SubtreeKind::Sticky);
    meta.apply_segment(1, 1, &[grant], &none).unwrap();
    let (node, gen) = (4, GEN);
    let mut release = tx(
        3,
        vec![LogRecord::StreamReleased {
            node,
            gen,
            through: 0,
        }],
    );
    release.origin = (GEN, 1);
    let held = tx(1, create("held", 1));
    assert!(meta.backup_append(1, &[held, release.clone()]).is_ok());
    let (proof, carried) = (Default::default(), Default::default());
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch: 2,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(constellation_meta::TailArgs {
            epoch: 1,
            through: 3,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap();
    let again = [
        LogRecord::TailOf {
            epoch: 1,
            jseq: 3,
            last: 3,
        },
        release.records[0].clone(),
    ];
    let has_it = |meta: &Meta| journal(meta).iter().any(|r| r.contains(&again[1]));
    assert!(has_it(&meta), "premise: {:?}", journal(&meta));
    for (seq, (times, says)) in (2..).zip(segments) {
        let records = match times {
            0 => release.records.clone(),
            _ => vec![&again[..]; *times].concat(),
        };
        let rows: Vec<u64> = (seq * 10..).take(records.len()).collect();
        let origin = if *says { release.origin } else { (0, 0) };
        let origins = vec![origin; rows.len()];
        meta.apply_segment_rows(seq, 3, 0, &rows, &origins, &records, &none)
            .unwrap();
        assert_eq!(has_it(&meta), !says);
    }
    meta.control_rows_again()
}

/// The segment that takes the row from its journal is the first that has it.
#[test]
fn a_replaced_root_finds_its_own_row_once() {
    assert_eq!(told_by_a_replaced_root(&[(1, true)]), 0);
    assert_eq!(told_by_a_replaced_root(&[(0, true)]), 0);
}

/// A real second copy is told: in the segment that takes the row from the journal, in a later one,
/// or in the same one as the first.
#[test]
fn a_replaced_root_tells_a_second_copy() {
    assert_eq!(told_by_a_replaced_root(&[(1, false), (1, true)]), 1);
    assert_eq!(told_by_a_replaced_root(&[(1, true), (1, true)]), 1);
    assert_eq!(told_by_a_replaced_root(&[(2, true)]), 1);
}

/// Only its own row tells it that the second copy is one.
#[test]
fn a_replaced_root_tells_a_second_copy_that_does_not_say_so() {
    assert_eq!(told_by_a_replaced_root(&[(1, false), (0, true)]), 1);
}

/// What the log has cannot be read: the takeover fails and changes nothing. Tried again, it goes on.
#[test]
fn a_takeover_that_cannot_read_what_the_log_has_fails() {
    let dir = tempfile::tempdir().unwrap();
    let meta = Meta::open(dir.path().join("meta.db")).unwrap();
    let held = tx(1, create("held", 1));
    let grant = tx(
        3,
        vec![LogRecord::delegate_one(
            4,
            GEN,
            ROOT_INO,
            SubtreeKind::Sticky,
        )],
    );
    ships_ahead(&meta, 1, &grant);
    meta.sync().unwrap();
    drop(meta);
    let meta = Meta::open(dir.path().join("meta.db")).unwrap();
    assert!(meta.backup_append(1, &[held, grant]).is_ok());
    let take_over = || {
        let (proof, carried) = (Default::default(), Default::default());
        meta.reship_at_takeover(
            Some(constellation_meta::StrandArgs {
                epoch: 2,
                own_gens: &[],
                abandoned: None,
                carried: &carried,
                proof: &proof,
                marker: &[],
                own_lost_from: &Default::default(),
                reappend_version: 0,
            }),
            Some(constellation_meta::TailArgs {
                epoch: 1,
                through: 3,
                config_version: 3,
                class: None,
            }),
        )
    };
    for skip in 0..2 {
        constellation_meta::fail_reads_on_this_thread_for_tests("log_has_row", skip, 1);
        assert!(take_over().is_err(), "skip {skip}");
        assert!(journal(&meta).is_empty(), "skip {skip}");
        assert_eq!(meta.backup_tail(1).unwrap().len(), 2, "skip {skip}");
    }
    take_over().unwrap();
    assert_eq!(journal(&meta).len(), 1);
}

fn takes_over(
    meta: &Meta,
    epoch: u64,
    rows: &[BackupTx],
) -> Result<constellation_meta::ReshipReport, constellation_meta::MetaError> {
    assert!(meta.backup_append(1, rows).is_ok());
    let (proof, carried) = (Default::default(), Default::default());
    meta.set_holder_epoch(epoch);
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(constellation_meta::TailArgs {
            epoch: 1,
            through: rows.last().unwrap().last,
            config_version: 3,
            class: None,
        }),
    )
}

/// The transactions in the journal, without the numbers of rows that have left it.
fn journal_without_holes(meta: &Meta) -> Vec<Vec<LogRecord>> {
    let mut rows = journal(meta);
    rows.retain(|r| !r.is_empty());
    rows
}

/// A root appended a delegate's release and did not ship it. It takes over from itself and reads
/// its own rows back: the journal has the release once.
#[test]
fn a_release_that_the_root_appended_itself_stays_in_the_journal_once() {
    let release = LogRecord::SubtreeReleased {
        node: 4,
        gen: GEN,
        dir: ROOT_INO,
        at: 0,
    };
    let meta = Meta::open_in_memory().unwrap();
    let grant = LogRecord::delegate_one(4, GEN, ROOT_INO, SubtreeKind::Sticky);
    meta.apply_segment(1, 1, &[grant], &Default::default())
        .unwrap();
    meta.set_holder_epoch(1);
    let at = constellation_meta::Position::ZERO;
    meta.apply_delegate_tx(std::slice::from_ref(&release), None, GEN, 1, at)
        .unwrap();
    let rows = meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!((rows.len(), rows[0].origin), (1, (GEN, 1)));
    takes_over(&meta, 2, &rows).unwrap();
    let journal = journal_without_holes(&meta);
    assert_eq!(journal.len(), 1, "{journal:?}");
    assert!(journal[0].ends_with(&[release]), "{journal:?}");
}

/// The tail of the tests below: an operation, a stream's release and a grant of the
/// folder, in the given order.
fn control_tail(release_first: bool) -> Vec<BackupTx> {
    let grant = LogRecord::delegate_one(4, GEN, ROOT_INO, SubtreeKind::Sticky);
    let release = LogRecord::SubtreeReleased {
        node: 5,
        gen: GEN + 1,
        dir: ROOT_INO,
        at: 0,
    };
    let op = tx(1, create("x", 1));
    let first = op.last + 1;
    let (mut release_row, mut grant_row) = (tx(first, vec![release]), tx(first, vec![grant]));
    release_row.origin = (GEN + 1, 1);
    let (a, b) = if release_first {
        (&mut release_row, &mut grant_row)
    } else {
        (&mut grant_row, &mut release_row)
    };
    (b.first, b.last) = (first + 1, first + 1);
    vec![op, a.clone(), b.clone()]
}

/// A node that carried a tail over reads it again in the same tenure, with a part of it
/// in the log and new rows of its own in the journal: nothing changes. The next tenure
/// carries it over, each row once and in order.
#[test]
fn a_tenure_carries_a_tail_over_once() {
    for release_first in [false, true] {
        let tail = control_tail(release_first);
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let meta = Meta::open(&db).unwrap();
        let first = takes_over(&meta, 2, &tail).unwrap();
        assert_eq!((first.tail_applied, first.carried_before), (3, false));
        let shipped = &meta.journal_txs_from(1, 1000).unwrap()[0];
        assert_eq!(shipped.records.last(), tail[0].records.last());
        let rows: Vec<u64> = (shipped.first..=shipped.last).collect();
        meta.ack_journal_rows_at(&rows, 1).unwrap();
        let grant = LogRecord::delegate_one(6, GEN + 2, ino(7), SubtreeKind::Sticky);
        meta.apply_adopted_records(&[grant], None).unwrap();
        meta.sync().unwrap();
        drop(meta);

        let meta = Meta::open(&db).unwrap();
        let before = journal_without_holes(&meta);
        assert_eq!(before.len(), 3, "{before:?}");
        let again = takes_over(&meta, 2, &tail).unwrap();
        assert!(again.carried_before);
        assert_eq!(journal_without_holes(&meta), before);
        assert!(meta.backup_tail(1).unwrap().is_empty());

        let other = takes_over(&meta, 2, &tail[..2]);
        assert!(
            matches!(
                other,
                Err(constellation_meta::MetaError::TailDiverged { .. })
            ),
            "{other:?}"
        );
        assert_eq!(journal_without_holes(&meta), before);
        assert_eq!(meta.backup_tail(1).unwrap().len(), 2);

        let next = takes_over(&meta, 3, &tail).unwrap();
        assert!(!next.carried_before);
        let journal = journal_without_holes(&meta);
        let control: Vec<_> = (journal.iter().flatten())
            .filter(|r| tail[1..].iter().any(|t| t.records.contains(r)))
            .collect();
        assert_eq!(
            control,
            [&tail[1].records[0], &tail[2].records[0]],
            "{journal:?}"
        );
    }
}
