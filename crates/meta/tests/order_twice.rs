//! A node takes over, restarts before it ships what it carried, and takes over again: the rows
//! keep the order that they had.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{BackupTx, LogRecord, Meta, Rid, RowCommit, SubtreeKind};

const GEN: u64 = (1 << 32) | 1;
const FILE: u64 = (1 << 40) | 1;

fn tx(first: u64, records: Vec<LogRecord>, origin: (u64, u64)) -> BackupTx {
    BackupTx {
        first,
        last: first + records.len() as u64 - 1,
        records,
        origin,
    }
}

fn done(seq: u64) -> LogRecord {
    let (node, incarnation) = (2, 1);
    LogRecord::Completed {
        rid: Rid {
            node,
            incarnation,
            seq,
        },
    }
}

fn journal(meta: &Meta) -> Vec<BackupTx> {
    let rows = meta.journal_txs_from(1, 1000).unwrap();
    rows.into_iter().filter(|t| !t.records.is_empty()).collect()
}

fn takes_over(meta: &Meta, epoch: u64, from: u64, rows: &[BackupTx]) -> String {
    assert!(meta.backup_append(from, rows).is_ok());
    let (proof, carried) = (Default::default(), Default::default());
    meta.set_holder_epoch(epoch);
    let report = meta.reship_at_takeover(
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
            epoch: from,
            through: rows.last().unwrap().last,
            config_version: 3,
            class: Some(RowCommit::ROOT_GROUP),
        }),
    );
    format!("{report:?}")
}

/// `root`, a row of the root, then `stream`, a delegate's row that builds on it.
fn order_after_two_takeovers(root: Vec<LogRecord>, stream: Vec<LogRecord>) {
    let mut wrong = Vec::new();
    for own_tail in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("meta.db");
        let second = 1 + root.len() as u64;
        let rows = [
            tx(1, root.clone(), (0, 0)),
            tx(second, stream.clone(), (GEN, 1)),
        ];
        let meta = Meta::open(&db).unwrap();
        takes_over(&meta, 2, 1, &rows);
        assert_eq!(journal(&meta).len(), 2);
        meta.sync().unwrap();
        drop(meta);
        let meta = Meta::open(&db).unwrap();
        let report = if own_tail {
            takes_over(&meta, 3, 2, &journal(&meta))
        } else {
            takes_over(&meta, 3, 1, &rows)
        };
        let after: Vec<_> = journal(&meta).into_iter().map(|t| t.records).collect();
        let at = |row: &[LogRecord]| -> Vec<usize> {
            let named = |r: &Vec<LogRecord>| r.ends_with(row);
            (0..after.len()).filter(|i| named(&after[*i])).collect()
        };
        if (at(&root), at(&stream)) != (vec![0], vec![1]) {
            wrong.push(format!(
                "own tail {own_tail}: root's at {:?}, stream's at {:?}\n{after:#?}\n{report}",
                at(&root),
                at(&stream)
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

#[test]
fn a_streams_operation_stays_behind_the_roots_that_it_builds_on() {
    let create = LogRecord::Create {
        parent: ROOT_INO,
        name: "f".into(),
        ino: FILE,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 10,
    };
    let mode = LogRecord::Setattr {
        ino: FILE,
        mode: Some(0o600),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
        time_ns: 20,
    };
    order_after_two_takeovers(vec![create, done(1)], vec![mode, done(2)]);
}

#[test]
fn a_release_stays_behind_the_grant_that_it_ends() {
    let grant = LogRecord::delegate_one(4, GEN, ROOT_INO, SubtreeKind::Sticky);
    let release = LogRecord::SubtreeReleased {
        node: 4,
        gen: GEN,
        dir: ROOT_INO,
        at: 0,
    };
    order_after_two_takeovers(vec![grant], vec![release]);
}
