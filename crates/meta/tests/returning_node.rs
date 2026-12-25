//! A node that comes back with changes it was told had succeeded, after a claim
//! that knew nothing of them: each is in a copy the node keeps, or set aside.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    BackupTx, JournalPos, LogRecord, Meta, MetaError, PendingClass, Rid, RowCommit,
};

const OWN: (u64, u64) = (0, 0);

/// A row: its origin, its record, and whether it is an op with an outcome.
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
                node: 2,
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

fn journal(meta: &Meta) -> Vec<BackupTx> {
    let mut rows = meta.journal_txs_from(1, 10_000).unwrap();
    rows.retain(|t| !t.records.is_empty());
    rows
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

/// A node that comes back with the changes in its own journal: node 2 (epoch 2) or node 3
/// (epoch 3), after node 4's claim, which knew nothing of "a" and "b".
#[test]
fn a_returning_node_keeps_every_change_it_was_told_of() {
    let base = [mkdir(ROOT_INO, "d", ino(1))];
    let one = tail(&[
        (OWN, create(ino(1), "a", ino(2), 5), true),
        (OWN, create(ino(1), "b", ino(3), 6), true),
    ]);
    for node in [2u64, 3] {
        for zero in [true, false] {
            for (what, strand_first) in [
                ("reads the log, then steps down", false),
                ("steps down, then reads the log", true),
            ] {
                let m = store(&base);
                gate(&m, 1, &one);
                run_own(
                    &m,
                    RowCommit::ROOT_GROUP,
                    &[
                        create(ino(1), "c", ino(4), 7),
                        LogRecord::Completed {
                            rid: Rid {
                                node: 2,
                                incarnation: 1,
                                seq: 77,
                            },
                        },
                    ],
                );
                let two = journal(&m);
                let mut mine = m;
                let mut held = vec![(2, two.last().unwrap().last)];
                if node == 3 {
                    let y = store(&base);
                    y.backup_append(2, &two).unwrap();
                    gate_marked(&y, &held, &marker(&[(1, 0), held[0]])).unwrap();
                    held.push((3, journal(&y).last().unwrap().last));
                    mine = y;
                }
                if zero {
                    held.insert(0, (1, 0));
                }
                let said = marker(&held);
                let strand = |mine: &Meta| {
                    let s = mine.strand_deposed(4).unwrap();
                    format!("queued {}, moved to the copy {}", s.locals, s.member_copied)
                };
                let mut did = String::new();
                if strand_first {
                    did = strand(&mine);
                }
                read_marker(&mine, 2, &(4, said));
                if !strand_first {
                    did = strand(&mine);
                }
                let kept = mine.kept_aside().unwrap();
                let copied: Vec<BackupTx> = (1..=3)
                    .filter_map(|e| mine.member_copy(e).unwrap())
                    .flat_map(|(_, rows)| rows)
                    .collect();
                for name in ["a", "b", "c"] {
                    let in_copy = copied
                        .iter()
                        .flat_map(|t| &t.records)
                        .any(|r| matches!(r, LogRecord::Create { name: n, .. } if n == name));
                    let aside = (kept.iter().flat_map(|e| &e.changes))
                        .any(|p| p.ends_with(&format!("/{name}")));
                    let queued = (mine.pending_replays().unwrap().iter())
                        .any(|p| format!("{p:?}").contains(&format!("\"{name}\"")));
                    assert!(
                        in_copy || aside || queued,
                        "node {node}, zero {zero}, {what}: {name} is nowhere ({did}; {kept:?})"
                    );
                }
            }
        }
    }
}
