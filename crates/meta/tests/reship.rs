//! Plan 46 M1.2 step 5 (c3-spec D3): a successor re-ships its predecessor's
//! sealed tail verbatim, in one store transaction with the strand
//! (`Meta::reship_at_takeover`). A record that does not apply is
//! `TailDiverged` and nothing changes.

use constellation_fs_core::types::ROOT_INO;
use constellation_meta::{
    execute_mutate, BackupTx, LogRecord, Meta, MetaStore, MutateOp, PendingClass, Rid, RowCommit,
};
use constellation_types::Code;

const EPOCH_PREV: u64 = 1;

fn rid(node: u64, seq: u64) -> Rid {
    Rid {
        node,
        incarnation: 1,
        seq,
    }
}

fn ino(n: u64) -> u64 {
    (1 << 40) | n
}

fn create(parent: u64, name: &str, ino: u64) -> LogRecord {
    LogRecord::Create {
        parent,
        name: name.into(),
        ino,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 10,
    }
}

fn tx(first: u64, last: u64, records: Vec<LogRecord>) -> BackupTx {
    BackupTx {
        first,
        last,
        records,
        origin: (0, 0),
    }
}

fn raw_ns(meta: &Meta) -> Vec<(Vec<u8>, Vec<u8>)> {
    meta.read_consistent(|snap| meta.ns_dump_at(snap)).unwrap()
}

/// The takeover's re-ship of `txs` (the sealed tail of epoch 1, contiguous
/// through its last row) under epoch 2.
fn reship(
    meta: &Meta,
    txs: &[BackupTx],
) -> Result<constellation_meta::ReshipReport, constellation_meta::MetaError> {
    assert!(meta.backup_append(EPOCH_PREV, txs).is_ok());
    let through = txs.iter().map(|t| t.last).max().unwrap_or(0);
    let proof = Default::default();
    let carried = Default::default();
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
            epoch: EPOCH_PREV,
            through,
            config_version: 3,
            class: None,
        }),
    )
}

/// A tail transaction with an `Atime` and a `Refused` is journaled exactly,
/// in its order: the records as the sealer holds them, behind the identity
/// the re-ship gives it. (Before: `Atime` dropped, `Refused` moved behind
/// the rows.)
#[test]
fn a_sealed_tail_is_applied_verbatim() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![
        create(ROOT_INO, "a", ino(1)),
        LogRecord::Atime {
            ino: ino(1),
            atime_ns: 20,
            time_ns: 21,
        },
        LogRecord::Refused {
            rid: rid(2, 2),
            code: Code::Exists,
        },
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let report = reship(&meta, &[tx(1, 4, recs.clone())]).unwrap();
    assert_eq!(report.tail_applied, 1);
    assert!(meta.lookup(ROOT_INO, "a").unwrap().is_some());
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!(journal.len(), 1, "{journal:?}");
    let mut want = vec![LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq: 1,
        last: 4,
    }];
    want.extend(recs);
    assert_eq!(journal[0].records, want);
    assert!(meta.completed_position(rid(2, 1)).unwrap().is_some());
    assert!(meta.completed_outcome(rid(2, 2)).unwrap().is_some());
    // Kept as the member copy of its epoch, and the tail is cleared.
    assert!(meta.member_copy(EPOCH_PREV).unwrap().is_some());
    assert!(meta.backup_tail(EPOCH_PREV).unwrap().is_empty());
}

/// A tail record whose parent is missing does not apply: `TailDiverged`,
/// the journal and the namespace unchanged, the tail still held.
#[test]
fn a_diverging_tail_applies_nothing() {
    let meta = Meta::open_in_memory().unwrap();
    let before = raw_ns(&meta);
    let good = tx(
        1,
        2,
        vec![
            create(ROOT_INO, "a", ino(1)),
            LogRecord::Completed { rid: rid(2, 1) },
        ],
    );
    // Its parent (an inode no one created) is missing.
    let bad = tx(
        3,
        4,
        vec![
            create(ino(99), "b", ino(2)),
            LogRecord::Completed { rid: rid(2, 2) },
        ],
    );
    let err = reship(&meta, &[good.clone(), bad.clone()]).unwrap_err();
    assert!(
        matches!(
            err,
            constellation_meta::MetaError::TailDiverged {
                prev: EPOCH_PREV,
                first: 3,
                last: 4,
                ..
            }
        ),
        "{err}"
    );
    assert_eq!(raw_ns(&meta), before, "not even the first row stayed");
    assert_eq!(meta.journal_len().unwrap(), 0);
    assert!(meta.completed_position(rid(2, 1)).unwrap().is_none());
    assert_eq!(meta.backup_tail(EPOCH_PREV).unwrap(), vec![good, bad]);
    assert!(meta.member_copy(EPOCH_PREV).unwrap().is_none());
}

/// Strict under the tail: a durable create of an inode this replica already
/// holds is not "the same record applied again" (the tolerant apply's
/// reading, a silent `Done`) but a divergence: the rid is not done here, so
/// the row is not one already re-shipped. Nothing changes. (Before: the
/// create was swallowed and the tail applied.)
#[test]
fn a_create_of_an_existing_inode_diverges() {
    let meta = Meta::open_in_memory().unwrap();
    execute_mutate(
        &meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino: ino(7),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(9, 1)),
    )
    .unwrap();
    let before = raw_ns(&meta);
    let journal = meta.journal_len().unwrap();
    let bad = tx(
        1,
        2,
        vec![
            create(ROOT_INO, "y", ino(7)),
            LogRecord::Completed { rid: rid(2, 1) },
        ],
    );
    let err = reship(&meta, std::slice::from_ref(&bad)).unwrap_err();
    assert!(
        matches!(err, constellation_meta::MetaError::TailDiverged { .. }),
        "{err}"
    );
    assert_eq!(raw_ns(&meta), before);
    assert_eq!(meta.journal_len().unwrap(), journal);
    assert_eq!(meta.backup_tail(EPOCH_PREV).unwrap(), vec![bad]);
}

/// The one way a row of the tail may already be here is its rid done (the
/// log carried it): it is skipped and counted (`tail_done`, which the core
/// exports as `reship.tail_rid_done` and the sim fails a seed for), not
/// re-created and not a divergence.
#[test]
fn a_row_whose_rid_is_done_is_skipped_and_counted() {
    let meta = Meta::open_in_memory().unwrap();
    execute_mutate(
        &meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino: ino(7),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(2, 1)),
    )
    .unwrap();
    let journal = meta.journal_len().unwrap();
    let same = tx(
        1,
        2,
        vec![
            create(ROOT_INO, "x", ino(7)),
            LogRecord::Completed { rid: rid(2, 1) },
        ],
    );
    let report = reship(&meta, &[same]).unwrap();
    assert_eq!((report.tail_done, report.tail_applied), (1, 0));
    assert_eq!(meta.journal_len().unwrap(), journal);
}

/// ADR-51: a later epoch's tail may carry the re-ship of an earlier epoch's
/// row (its holder took the row over, then died holding it). The takeover
/// journals the row once, under the first epoch, and the second copy is a
/// dedup by identity: a normal sight, counted as `tail_dedup` and never as
/// `tail_done` (an outcome of the rid the log carried under another
/// identity, which the sim fails a seed for).
#[test]
fn a_row_two_epochs_tails_carry_is_a_dedup_not_a_done_rid() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let mut again = vec![LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq: 1,
        last: 2,
    }];
    again.extend(recs.clone());
    assert!(meta.backup_append(EPOCH_PREV, &[tx(1, 2, recs)]).is_ok());
    assert!(meta.backup_append(2, &[tx(1, 3, again)]).is_ok());
    let report = meta
        .reship_epochs_at_takeover(
            None,
            &[
                constellation_meta::TailArgs {
                    epoch: EPOCH_PREV,
                    through: 2,
                    config_version: 3,
                    class: None,
                },
                constellation_meta::TailArgs {
                    epoch: 2,
                    through: 3,
                    config_version: 3,
                    class: None,
                },
            ],
        )
        .unwrap();
    assert_eq!(
        (report.tail_applied, report.tail_dedup, report.tail_done),
        (1, 1, 0),
        "{report:?}"
    );
    assert_eq!(txs_in_journal(&meta), 1);
}

/// Successors re-shipped transactions of epoch 1 and the log carries their
/// segments, `segments`, each of epoch 2 and on; then a later claim reads
/// epoch 1's tail again and holds epoch 1's row 1-2, `local`, itself.
fn reshipped_and_read_again(segments: &[&[LogRecord]], local: Vec<LogRecord>) -> Meta {
    let meta = Meta::open_in_memory().unwrap();
    for (i, segment) in (1u64..).zip(segments) {
        meta.apply_segment_rows(i, EPOCH_PREV + i, 0, &[], &[], segment, &Default::default())
            .unwrap();
    }
    assert!(meta.backup_append(EPOCH_PREV, &[tx(1, 2, local)]).is_ok());
    meta
}

/// The gate over epoch 1's tail alone, through row 2.
fn reship_stored(meta: &Meta) -> constellation_meta::ReshipReport {
    meta.reship_at_takeover(
        None,
        Some(constellation_meta::TailArgs {
            epoch: EPOCH_PREV,
            through: 2,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap()
}

fn tail_of(jseq: u64) -> LogRecord {
    LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq,
        last: jseq + 1,
    }
}

/// Epoch 1's row 1-2: a create and the rid's outcome.
fn row(ino_n: u64) -> Vec<LogRecord> {
    vec![
        create(ROOT_INO, "x", ino(ino_n)),
        LogRecord::Completed { rid: rid(2, 1) },
    ]
}

fn inbox_ack() -> LogRecord {
    LogRecord::InboxAck {
        epoch: EPOCH_PREV,
        node: 2,
        n: 1,
        i: 0,
    }
}

/// A re-ship of identity `jseq` carrying `body`, one journal seq per record.
fn reshipped(jseq: u64, body: Vec<LogRecord>) -> Vec<LogRecord> {
    let mut r = vec![LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq,
        last: jseq + body.len() as u64 - 1,
    }];
    r.extend(body);
    r
}

/// What the gate made of the row: `(tail_in_log, tail_done, tail_applied)`.
type Verdict = (usize, usize, usize);

fn judged(report: &constellation_meta::ReshipReport) -> Verdict {
    (report.tail_in_log, report.tail_done, report.tail_applied)
}

const IN_LOG: Verdict = (1, 0, 0);
const DONE: Verdict = (0, 1, 0);

/// The row's rid is done here by the re-ship the log carried, and that
/// re-ship names the row's identity with its whole transaction: the row is in
/// the log (`tail_in_log`), not a done rid under another identity
/// (`tail_done`, which the sim fails a seed for: `drop-held-chain-backed`
/// seed 1529). Fail before: `tail_done` 1.
#[test]
fn a_tail_row_the_log_carries_as_its_reship_is_in_the_log_not_a_done_rid() {
    let meta = reshipped_and_read_again(&[&reshipped(1, row(7))], row(7));
    let journal = meta.journal_len().unwrap();
    assert_eq!(judged(&reship_stored(&meta)), IN_LOG);
    assert_eq!(meta.journal_len().unwrap(), journal);
}

/// What the gate makes of the row against the log's re-ships: each case is
/// the segments the log carried, the local row, and the verdict. Only the
/// re-ship of the row's own identity with the row's whole transaction (its
/// records through the outcome and the inbox acknowledgements behind it)
/// makes it `tail_in_log`; anything else stays the done rid it was.
#[test]
fn only_a_reship_of_the_rows_identity_and_whole_transaction_carries_it() {
    let ack_row = |n| {
        let mut r = row(n);
        r.push(inbox_ack());
        r
    };
    let mut then_other = reshipped(1, row(7));
    then_other.extend([
        create(ROOT_INO, "y", ino(8)),
        LogRecord::Completed { rid: rid(3, 1) },
    ]);
    let mut then_ack = reshipped(1, row(7));
    then_ack.push(inbox_ack());
    let mut own_then_ack = reshipped(1, ack_row(7));
    own_then_ack.push(inbox_ack());
    let mut two = reshipped(1, row(7));
    two.extend(reshipped(
        3,
        vec![
            create(ROOT_INO, "y", ino(8)),
            LogRecord::Completed { rid: rid(2, 2) },
        ],
    ));
    let other = reshipped(
        1,
        vec![
            create(ROOT_INO, "z", ino(9)),
            LogRecord::Completed { rid: rid(2, 1) },
        ],
    );
    // (What the case is, the log's segments, the local row, the verdict.)
    type Case = (&'static str, Vec<Vec<LogRecord>>, Vec<LogRecord>, Verdict);
    let cases: Vec<Case> = vec![
        (
            "the re-ship of a later identity, at the epoch's mark, above the row",
            vec![reshipped(3, row(7))],
            row(7),
            DONE,
        ),
        (
            "this identity with other records",
            vec![reshipped(1, row(8))],
            row(7),
            DONE,
        ),
        (
            "the log's transaction goes on with an inbox acknowledgement the row lacks",
            vec![reshipped(1, ack_row(7))],
            row(7),
            DONE,
        ),
        (
            "the row goes on with an inbox acknowledgement the log's lacks",
            vec![reshipped(1, row(7))],
            ack_row(7),
            DONE,
        ),
        (
            "both with the inbox acknowledgement",
            vec![reshipped(1, ack_row(7))],
            ack_row(7),
            IN_LOG,
        ),
        (
            "the re-ship followed by the successor's own transaction",
            vec![then_other],
            row(7),
            IN_LOG,
        ),
        (
            "the re-ship followed by the acknowledgement of a transaction that wrote nothing",
            vec![then_ack],
            row(7),
            IN_LOG,
        ),
        (
            "the same behind a row with an acknowledgement of its own",
            vec![own_then_ack],
            ack_row(7),
            IN_LOG,
        ),
        ("two re-ships in one segment", vec![two], row(7), IN_LOG),
        (
            "two re-ships of the identity with different records: poisoned",
            vec![reshipped(1, row(7)), other],
            row(7),
            DONE,
        ),
    ];
    for (what, segments, local, verdict) in cases {
        let segments: Vec<&[LogRecord]> = segments.iter().map(Vec::as_slice).collect();
        let meta = reshipped_and_read_again(&segments, local);
        let report = reship_stored(&meta);
        assert_eq!(judged(&report), verdict, "{what}: {report:?}");
    }
}

/// What a re-ship the gate does not recognise costs: a count, no row. A row whose
/// rid has an outcome is not journaled either way, before or past `through`, and
/// one whose rid has none is, whatever the log's re-ships look like.
#[test]
fn a_re_ship_that_is_not_recognised_moves_a_count_and_no_row() {
    let other = reshipped(1, row(8));
    let recognised: &[&[LogRecord]] = &[&reshipped(1, row(7))];
    // (Two re-ships of the identity that differ: neither is recognised.)
    let missed: &[&[LogRecord]] = &[&reshipped(1, row(7)), &other];
    for (segments, verdict, done_past) in [(recognised, IN_LOG, 0), (missed, DONE, 1)] {
        let meta = reshipped_and_read_again(segments, row(7));
        let journal = meta.journal_len().unwrap();
        assert_eq!(judged(&reship_stored(&meta)), verdict);
        assert_eq!(meta.journal_len().unwrap(), journal);

        let meta = reshipped_and_read_again(segments, row(7));
        let report = reship_stored_through(&meta, 0);
        assert_eq!(report.tail_beyond_gap, 1, "{report:?}");
        assert_eq!(report.tail_beyond_gap_done, done_past, "{report:?}");
        assert_eq!(report.tail_beyond_gap_in_log, 1 - done_past, "{report:?}");
        assert!(report.beyond_gap_live.is_empty(), "{report:?}");
        assert!(report.beyond_gap_replayed.is_empty(), "{report:?}");
        assert_eq!(txs_in_journal(&meta), 0);
    }

    // The log carried another row's re-ship and an acknowledgement behind it.
    let next = vec![
        create(ROOT_INO, "y", ino(8)),
        LogRecord::Completed { rid: rid(2, 2) },
    ];
    let mut segment = reshipped(3, next);
    segment.push(inbox_ack());
    let meta = reshipped_and_read_again(&[&segment], row(7));
    assert_eq!(judged(&reship_stored(&meta)), (0, 0, 1));
    assert_eq!(txs_in_journal(&meta), 1);
    let meta = reshipped_and_read_again(&[&segment], row(7));
    let report = reship_stored_through(&meta, 0);
    assert_eq!(report.beyond_gap_live.len(), 1, "{report:?}");
    assert_eq!(txs_in_journal(&meta), 0);
}

/// The requester is done with its op 2:1, and the outcome is old enough to go.
fn outcome_trimmed(meta: &Meta, seq: u64) {
    let floor = LogRecord::RequesterFloor {
        node: 2,
        incarnation: 1,
        floor: 1,
        pins: Vec::new(),
    };
    meta.apply_segment_rows(
        seq,
        EPOCH_PREV + seq,
        0,
        &[],
        &[],
        &[floor],
        &Default::default(),
    )
    .unwrap();
    meta.prune_completed(i64::MAX / 2, 0).unwrap();
    assert!(meta.completed_outcome(rid(2, 1)).unwrap().is_none());
}

/// A rename of `a`, by the requester's op `r`.
fn renamed(to: &str, r: Rid) -> Vec<LogRecord> {
    let rename = LogRecord::Rename {
        parent: ROOT_INO,
        name: "a".into(),
        new_parent: ROOT_INO,
        new_name: to.into(),
        time_ns: 20,
    };
    vec![rename, LogRecord::Completed { rid: r }]
}

/// The log carries the re-ship of the row, and the row's outcome was trimmed since: the row
/// does not take effect a second time, whether it lies within the sealed hold or past it.
fn trimmed_and_read_again(newer: bool) {
    for through in [2, 0] {
        let mut segment = vec![create(ROOT_INO, "a", ino(1))];
        segment.extend(reshipped(1, renamed("b", rid(2, 1))));
        if newer {
            segment.push(create(ROOT_INO, "a", ino(2)));
        }
        let meta = reshipped_and_read_again(&[&segment], renamed("b", rid(2, 1)));
        outcome_trimmed(&meta, 2);
        let before = raw_ns(&meta);
        let report = reship_stored_through(&meta, through);
        let case = format!("newer {newer}, through {through}: {report:?}");
        assert!(raw_ns(&meta) == before, "it took effect again: {case}");
        assert_eq!(txs_in_journal(&meta), 0, "{case}");
        let in_log = (report.tail_in_log, report.tail_beyond_gap_in_log);
        assert_eq!(in_log, if through == 2 { (1, 0) } else { (0, 1) }, "{case}");
    }
}

/// Fails before: the gate journaled the row once more.
#[test]
fn a_row_that_the_log_has_is_not_journaled_again_once_its_outcome_is_trimmed() {
    trimmed_and_read_again(false);
}

/// Fails before: the old rename ran again, and the newer `a` took the place of the first.
#[test]
fn a_row_that_the_log_has_does_not_undo_what_came_after_it() {
    trimmed_and_read_again(true);
}

/// The log has the row's name with another change: a holder that lost the end of its journal
/// gave the number out again. The row is journaled once, as nothing of it was trimmed.
#[test]
fn a_row_whose_number_was_given_out_twice_is_not_taken_for_the_other() {
    let mut segment = vec![create(ROOT_INO, "a", ino(1))];
    let other = vec![
        create(ROOT_INO, "other", ino(3)),
        LogRecord::Completed { rid: rid(3, 1) },
    ];
    segment.extend(reshipped(1, other));
    let meta = reshipped_and_read_again(&[&segment], renamed("b", rid(2, 1)));
    assert_eq!(judged(&reship_stored(&meta)), (0, 0, 1));
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_some());
    assert_eq!(txs_in_journal(&meta), 1);
}

/// The same, but an outcome of the row may have been trimmed: written, it could take effect
/// twice, left out, it could be lost. The gate refuses and changes nothing. Fails before: the
/// row was journaled.
#[test]
fn a_row_whose_number_was_given_out_twice_waits_if_its_outcome_may_be_trimmed() {
    let mut segment = vec![create(ROOT_INO, "a", ino(1))];
    segment.extend(reshipped(1, renamed("c", rid(2, 1))));
    segment.push(create(ROOT_INO, "a", ino(2)));
    let meta = reshipped_and_read_again(&[&segment], renamed("b", rid(2, 1)));
    outcome_trimmed(&meta, 2);
    let before = raw_ns(&meta);
    let gate = constellation_meta::TailArgs {
        epoch: EPOCH_PREV,
        through: 2,
        config_version: 3,
        class: None,
    };
    let refused = meta.reship_at_takeover(None, Some(gate)).unwrap_err();
    let refused = refused.to_string();
    assert!(
        refused.contains("change of epoch 1, journal rows 1..=2"),
        "{refused}"
    );
    assert!(raw_ns(&meta) == before);
    assert_eq!(txs_in_journal(&meta), 0);
}

/// A chain (A to B to C): B's tail holds A's row as B re-shipped it, its
/// `TailOf` first, and C's re-ship keeps A's identity. The gate over B's tail
/// meets the row with A's identity and finds C's re-ship of it.
#[test]
fn a_chained_reship_keeps_the_first_identity_and_is_in_the_log() {
    let meta = Meta::open_in_memory().unwrap();
    meta.apply_segment_rows(
        1,
        EPOCH_PREV + 2,
        0,
        &[],
        &[],
        &reshipped(1, row(7)),
        &Default::default(),
    )
    .unwrap();
    assert!(meta
        .backup_append(EPOCH_PREV + 1, &[tx(1, 3, reshipped(1, row(7)))])
        .is_ok());
    let report = meta
        .reship_at_takeover(
            None,
            Some(constellation_meta::TailArgs {
                epoch: EPOCH_PREV + 1,
                through: 3,
                config_version: 3,
                class: None,
            }),
        )
        .unwrap();
    assert_eq!(judged(&report), IN_LOG, "{report:?}");
}

/// A node that takes the lease again after its own tenure (a claimant asked
/// for its tail, the claim failed, it won the lease itself) reads its own
/// sealed tail back while its own journal still holds the very rows (a root's
/// append of a delegate's row stays through a takeover). A tail row that is
/// that journal row, the same epoch and journal seq, is not an outcome "from
/// the log under another identity": it stays where it is, to ship as the
/// node's own, and is counted as itself (`tail_same_row`), never as
/// `tail_done` (`far-placement` seeds 352 and 772).
#[test]
fn a_tail_row_that_is_the_nodes_own_journal_row_is_not_a_done_rid() {
    let meta = successor_with_an_own_row();
    let journal = meta.journal_len().unwrap();
    // The tail row is the journal's own row, record for record.
    let own = meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!(own.len(), 1);
    let same = tx(own[0].first, own[0].last, own[0].records.clone());
    assert!(meta
        .backup_append(EPOCH_PREV, std::slice::from_ref(&same))
        .is_ok());
    let report = meta
        .reship_at_takeover(
            None,
            Some(constellation_meta::TailArgs {
                epoch: EPOCH_PREV,
                through: 2,
                config_version: 3,
                class: None,
            }),
        )
        .unwrap();
    assert_eq!(report.tail_done, 0, "{report:?}");
    assert_eq!((report.tail_same_row, report.tail_applied), (1, 0));
    assert_eq!(meta.journal_len().unwrap(), journal);
    assert_eq!(txs_in_journal(&meta), 1);
}

/// The same (epoch, journal seq) as the node's own row but other content is
/// not the node's own row: the successor's takeover fails with a diverged
/// tail instead of leaving it in place as itself.
#[test]
fn a_tail_row_that_only_shares_the_name_of_the_own_row_diverges() {
    let meta = successor_with_an_own_row();
    let own = meta.journal_txs_from(1, 1000).unwrap();
    let mut records = own[0].records.clone();
    // Same rid (so it is a "done" rid), another name.
    for r in records.iter_mut() {
        if let LogRecord::Create { name, .. } = r {
            *name = "other".into();
        }
    }
    assert_ne!(records, own[0].records, "the test did not change a record");
    let other = tx(own[0].first, own[0].last, records);
    assert!(meta
        .backup_append(EPOCH_PREV, std::slice::from_ref(&other))
        .is_ok());
    let journal = meta.journal_len().unwrap();
    let err = meta
        .reship_at_takeover(
            None,
            Some(constellation_meta::TailArgs {
                epoch: EPOCH_PREV,
                through: own[0].last,
                config_version: 3,
                class: None,
            }),
        )
        .expect_err("a tail of another content was taken for the own row");
    assert!(
        matches!(err, constellation_meta::MetaError::TailDiverged { .. }),
        "{err:?}"
    );
    assert_eq!(meta.journal_len().unwrap(), journal);
}

/// This node's own unshipped row of the old tenure, journaled as the holder
/// of epoch 1 (an ungated row: the strand rolls it back and queues its
/// replay).
fn successor_with_an_own_row() -> Meta {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    {
        let _c = PendingClass::set(RowCommit::LONE);
        execute_mutate(
            &meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: "own".into(),
                ino: ino(7),
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(rid(3, 1)),
        )
        .unwrap();
    }
    meta.set_holder_epoch(0);
    assert_eq!(txs_in_journal(&meta), 1);
    meta
}

fn txs_in_journal(meta: &Meta) -> usize {
    // (A rolled-back row leaves a hole: its seqs, no records.)
    meta.journal_txs_from(1, 1000)
        .unwrap()
        .iter()
        .filter(|t| !t.records.is_empty())
        .count()
}

/// Atomicity (D3, V3): a tail that fails on its last transaction leaves no
/// strand behind. The successor's own unshipped row is still in its
/// journal, nothing is queued for replay, and the namespace is as it was; a
/// crash between the two transactions of the old sequence left the strand
/// without the tail it made room for. With a tail that applies, both land.
#[test]
fn a_failing_tail_leaves_no_strand_without_its_tail() {
    let meta = successor_with_an_own_row();
    let before = raw_ns(&meta);
    let good = tx(
        1,
        2,
        vec![
            create(ROOT_INO, "b", ino(2)),
            LogRecord::Completed { rid: rid(2, 2) },
        ],
    );
    let bad = tx(
        3,
        4,
        vec![
            create(ino(99), "c", ino(3)),
            LogRecord::Completed { rid: rid(2, 3) },
        ],
    );
    assert!(reship(&meta, &[good.clone(), bad]).is_err());
    assert_eq!(raw_ns(&meta), before);
    assert_eq!(txs_in_journal(&meta), 1, "the strand did not land");
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "own").unwrap().is_some());
    assert!(meta.lookup(ROOT_INO, "b").unwrap().is_none());
    // The same successor with a tail that applies: strand and tail together.
    let meta2 = successor_with_an_own_row();
    let report = reship(&meta2, &[good]).unwrap();
    assert_eq!(report.tail_applied, 1);
    assert_eq!(report.stranded.locals, 1);
    assert_eq!(txs_in_journal(&meta2), 1, "the tail's row only");
    let queued = meta2.pending_replays().unwrap();
    assert_eq!(
        queued.iter().map(|q| q.rid).collect::<Vec<_>>(),
        [rid(3, 1)]
    );
    assert!(meta2.lookup(ROOT_INO, "b").unwrap().is_some());
}

/// c3-spec §10: the one-transaction re-ship holds the writer lock for the
/// whole tail. Applies a tail of `RESHIP_ROWS` transactions (default
/// 10,000) while a second thread writes to the same store as fast as it
/// can, and prints the re-ship's duration (the hold) and the longest wait
/// of the concurrent writer. Run in release:
/// `cargo test --release -p constellation-meta --test reship -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement, not a check: run in release with --nocapture"]
fn reship_lock_hold_over_a_large_tail() {
    let rows: u64 = std::env::var("RESHIP_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
    let txs: Vec<BackupTx> = (0..rows)
        .map(|i| {
            tx(
                2 * i + 1,
                2 * i + 2,
                vec![
                    create(ROOT_INO, &format!("t{i}"), ino(1000 + i)),
                    LogRecord::Completed { rid: rid(2, i + 1) },
                ],
            )
        })
        .collect();
    meta.backup_append(EPOCH_PREV, &txs).unwrap();
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer = {
        let (meta, stop) = (meta.clone(), stop.clone());
        std::thread::spawn(move || {
            let mut worst = std::time::Duration::ZERO;
            let mut n = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let t = std::time::Instant::now();
                execute_mutate(
                    &meta,
                    &MutateOp::Create {
                        parent: ROOT_INO,
                        name: format!("w{n}"),
                        ino: ino(900_000_000 + n),
                        mode: 0o644,
                        uid: 0,
                        gid: 0,
                    },
                    Some(rid(9, n + 1)),
                )
                .unwrap();
                worst = worst.max(t.elapsed());
                n += 1;
            }
            (n, worst)
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(50));
    let proof = Default::default();
    let carried = Default::default();
    let t = std::time::Instant::now();
    let report = meta
        .reship_at_takeover(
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
                epoch: EPOCH_PREV,
                through: 2 * rows,
                config_version: 3,
                class: None,
            }),
        )
        .unwrap();
    let hold = t.elapsed();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let (writes, worst) = writer.join().unwrap();
    assert_eq!(report.tail_applied as u64, rows);
    eprintln!(
        "reship: {rows} tail rows in {hold:?} ({:?} per row); a concurrent writer did {writes} writes, longest {worst:?}",
        hold / rows as u32
    );
}

/// Plan 46 M1.4 step 4: a hold member's copy of what it acknowledged is a
/// committed streamed transaction. When the member claims the lease after
/// the owner's retire (no tail names the row: the owner is gone), the strand
/// rolls the row back and queues it as a replay by rid, to ship as the
/// member's own; taken out silently (the rule for a row a tail re-applies),
/// the row the owner answered as held was lost with the owner.
#[test]
fn a_member_keeps_a_row_it_acknowledged_when_no_tail_names_it() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![
        create(ROOT_INO, "held", ino(1)),
        LogRecord::Completed { rid: rid(1, 1) },
    ];
    meta.install_streamed_committed(EPOCH_PREV, 1, 1, 1, &recs, true, (0, 0))
        .unwrap();
    assert!(meta.lookup(ROOT_INO, "held").unwrap().is_some());
    let proof = Default::default();
    let carried = Default::default();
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
        None,
    )
    .unwrap();
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(queued[0].rid, rid(1, 1));
    assert!(queued[0].refused.is_none());
    assert!(matches!(&queued[0].op, MutateOp::Records { records } if *records == recs));
}

/// ADR-51: `promote_streamed` makes the speculative streamed copies of one
/// source's epoch, through a seq, committed in both rows of the entry. A
/// takeover then queues a promoted copy as a committed replay and a copy
/// that stayed speculative as a plain one; another source's, another
/// epoch's and a later row's copies stay speculative.
#[test]
fn promote_streamed_flips_gated_in_both_rows() {
    let meta = Meta::open_in_memory().unwrap();
    let row = |n: u64| {
        vec![
            create(ROOT_INO, &format!("r{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    meta.install_streamed_committed(EPOCH_PREV, 1, 1, 1, &row(1), false, (0, 0))
        .unwrap();
    meta.install_streamed_committed(EPOCH_PREV, 1, 2, 2, &row(2), false, (0, 0))
        .unwrap();
    meta.install_streamed_committed(EPOCH_PREV + 1, 1, 1, 1, &row(3), false, (0, 0))
        .unwrap();
    // Another source's copy of the same epoch.
    meta.install_streamed_committed(EPOCH_PREV, 9, 3, 3, &row(4), false, (0, 0))
        .unwrap();
    assert_eq!(meta.promote_streamed(EPOCH_PREV, 1, 1).unwrap(), 1);
    assert_eq!(meta.promote_streamed(EPOCH_PREV, 1, 1).unwrap(), 0, "once");
    let proof = Default::default();
    let carried = Default::default();
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch: EPOCH_PREV + 2,
            own_gens: &[],
            abandoned: None,
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        None,
    )
    .unwrap();
    let queued = meta.pending_replays().unwrap();
    let gated = |n: u64| {
        queued
            .iter()
            .find(|q| q.rid == rid(1, n))
            .map(|q| q.class.gated())
    };
    assert_eq!(gated(1), Some(true), "{queued:?}");
    assert_eq!(gated(2), Some(false), "{queued:?}");
    assert_eq!(gated(3), Some(false), "{queued:?}");
    assert_eq!(gated(4), Some(false), "{queued:?}");
}

/// ADR-51: `kept_streamed` lists the committed (gated) streamed copies of one
/// epoch from one source, in journal order, with the delegation origin each
/// arrived with; speculative copies, other sources' and other epochs' are not
/// listed.
#[test]
fn kept_streamed_lists_committed_copies_of_a_source() {
    let meta = Meta::open_in_memory().unwrap();
    let row = |n: u64| {
        vec![
            create(ROOT_INO, &format!("k{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    meta.install_streamed_committed(EPOCH_PREV, 1, 1, 1, &row(1), true, (0, 0))
        .unwrap();
    meta.install_streamed_committed(EPOCH_PREV, 1, 2, 2, &row(2), true, (7, 3))
        .unwrap();
    // Speculative, then a committed one past it.
    meta.install_streamed_committed(EPOCH_PREV, 1, 3, 3, &row(3), false, (0, 0))
        .unwrap();
    // Another source's, another epoch's.
    meta.install_streamed_committed(EPOCH_PREV, 9, 4, 4, &row(4), true, (0, 0))
        .unwrap();
    meta.install_streamed_committed(EPOCH_PREV + 1, 1, 1, 1, &row(5), true, (0, 0))
        .unwrap();
    let kept = meta.kept_streamed(EPOCH_PREV, 1).unwrap();
    let shape: Vec<_> = kept.iter().map(|t| (t.first, t.last, t.origin)).collect();
    assert_eq!(shape, vec![(1, 1, (0, 0)), (2, 2, (7, 3))]);
    assert_eq!(kept[0].records, row(1));
    assert!(meta.kept_streamed(EPOCH_PREV, 5).unwrap().is_empty());
}

/// ADR-51: the operator abandoned the sources of a kept fetch that had not
/// answered. A committed copy the carried tail names retires on carry and is
/// never queued; a copy past the tail strands and replays by rid.
#[test]
fn an_abandon_after_partial_answers_queues_only_what_the_tail_does_not_name() {
    let meta = Meta::open_in_memory().unwrap();
    let row = |n: u64| {
        vec![
            create(ROOT_INO, &format!("a{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    meta.install_streamed_committed(EPOCH_PREV, 1, 1, 1, &row(1), true, (0, 0))
        .unwrap();
    meta.install_streamed_committed(EPOCH_PREV, 1, 2, 2, &row(2), true, (0, 0))
        .unwrap();
    // The claim carried the first row only (what answered).
    meta.backup_append(EPOCH_PREV, &[tx(1, 1, row(1))]).unwrap();
    let proof = constellation_meta::OrphanProof {
        upto: Some(EPOCH_PREV),
        upto_through: 1,
        no_tail: None,
    };
    let carried = Default::default();
    meta.reship_at_takeover(
        Some(constellation_meta::StrandArgs {
            epoch: EPOCH_PREV + 1,
            own_gens: &[],
            abandoned: Some(EPOCH_PREV),
            carried: &carried,
            proof: &proof,
            marker: &[],
            own_lost_from: &Default::default(),
            reappend_version: 0,
        }),
        Some(constellation_meta::TailArgs {
            epoch: EPOCH_PREV,
            through: 1,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap();
    let queued = meta.pending_replays().unwrap();
    let rids: Vec<_> = queued.iter().map(|q| q.rid).collect();
    assert_eq!(rids, vec![rid(1, 2)], "{queued:?}");
    assert!(meta.lookup(ROOT_INO, "a1").unwrap().is_some());
}

/// The same row with a tail that names it: the tail re-applies it, the
/// member's entry is taken out and nothing is queued (applied once).
#[test]
fn a_member_row_a_tail_names_is_applied_once() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![
        create(ROOT_INO, "held", ino(1)),
        LogRecord::Completed { rid: rid(1, 1) },
    ];
    meta.install_streamed_committed(EPOCH_PREV, 1, 1, 1, &recs, true, (0, 0))
        .unwrap();
    let report = reship(&meta, &[tx(1, 1, recs)]).unwrap();
    assert_eq!(report.tail_applied, 1);
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.lookup(ROOT_INO, "held").unwrap().is_some());
}

/// The takeover's gate over epoch 1's stored tail alone, its sealed hold
/// reaching `through` (the strand with it, as a successor runs it).
fn reship_stored_through(meta: &Meta, through: u64) -> constellation_meta::ReshipReport {
    let proof = Default::default();
    let carried = Default::default();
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
            epoch: EPOCH_PREV,
            through,
            config_version: 3,
            class: None,
        }),
    )
    .unwrap()
}

/// Plan 46 M1.4 step 4 (review SHOULD-2): only the transactions the takeover
/// re-applies name a member copy. One past the sealed prefix (`through`) is
/// counted `tail_beyond_gap` and never applied, so a copy named only by it
/// is the only one left: it strands and its rid replays. The tail has a real
/// gap (seq 2 is missing), so the row past it was never acknowledged through
/// this node: live, not held.
#[test]
fn a_member_copy_named_only_by_a_tx_past_the_gap_survives_as_a_replay() {
    let meta = Meta::open_in_memory().unwrap();
    let first = vec![
        create(ROOT_INO, "first", ino(1)),
        LogRecord::Completed { rid: rid(1, 1) },
    ];
    let beyond = vec![
        create(ROOT_INO, "beyond", ino(2)),
        LogRecord::Completed { rid: rid(1, 2) },
    ];
    meta.install_streamed_committed(EPOCH_PREV, 1, 3, 3, &beyond, true, (0, 0))
        .unwrap();
    let txs = [tx(1, 1, first), tx(3, 3, beyond)];
    assert!(meta.backup_append(EPOCH_PREV, &txs).is_ok());
    assert_eq!(meta.backup_acked(EPOCH_PREV).unwrap(), 1, "a real gap");
    let report = reship_stored_through(&meta, 1);
    assert_eq!(report.tail_applied, 1);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(
        report.beyond_gap_live,
        vec![constellation_meta::BeyondGapTx {
            epoch: EPOCH_PREV,
            first: 3,
            last: 3,
            rid: Some(rid(1, 2)),
            held: false,
        }]
    );
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
    assert_eq!(queued[0].rid, rid(1, 2));
}

/// The cut twin of the test above: the same tail with no gap, `through`
/// lowered under it. The row past `through` lies under the store's
/// contiguous hold: a backup acknowledges what it holds so, so the row is
/// held, and the core calls it a cut.
#[test]
fn a_row_past_through_under_a_contiguous_hold_is_held() {
    let meta = Meta::open_in_memory().unwrap();
    let first = vec![
        create(ROOT_INO, "first", ino(1)),
        LogRecord::Completed { rid: rid(1, 1) },
    ];
    let beyond = vec![
        create(ROOT_INO, "beyond", ino(2)),
        LogRecord::Completed { rid: rid(1, 2) },
    ];
    meta.install_streamed_committed(EPOCH_PREV, 1, 2, 2, &beyond, true, (0, 0))
        .unwrap();
    let txs = [tx(1, 1, first), tx(2, 2, beyond)];
    assert!(meta.backup_append(EPOCH_PREV, &txs).is_ok());
    assert_eq!(meta.backup_acked(EPOCH_PREV).unwrap(), 2);
    let report = reship_stored_through(&meta, 1);
    assert_eq!(report.tail_applied, 1);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.beyond_gap_live.len(), 1, "{report:?}");
    assert!(report.beyond_gap_live[0].held, "{report:?}");
    let queued = meta.pending_replays().unwrap();
    assert_eq!(queued.len(), 1, "{queued:?}");
}

/// The log carries `rows` of `epoch`'s journal, `records` (a segment of the
/// epoch applied ahead of its position, as when the owner shipped a row ahead
/// of a held one), so that `row_in_log(epoch, seq)` holds for each of them.
fn log_carries(meta: &Meta, epoch: u64, rows: &[u64], records: &[LogRecord]) {
    meta.apply_segment_rows(
        1,
        epoch,
        0,
        rows,
        &vec![(0, 0); rows.len()],
        records,
        &Default::default(),
    )
    .unwrap();
    meta.session().advance_rows(
        1,
        Some(constellation_meta::JournalPos { epoch, jseq: 0 }),
        rows,
    );
    assert!(meta.session().row_in_log(epoch, rows[0]));
}

/// W6 T1: a row past `through` whose seq the log carries counts in the log
/// and is not live, though it lies under the store's hold (the log test comes
/// before the hold test: a kept merge leaves such a copy above its tip).
#[test]
fn a_log_carried_row_past_through_counts_in_the_log_not_live() {
    let meta = Meta::open_in_memory().unwrap();
    let recs = vec![create(ROOT_INO, "shipped", ino(1))];
    // The log carries epoch 1's seq 1 (shipped ahead of a held row).
    log_carries(&meta, EPOCH_PREV, &[1], &recs);
    assert!(meta.backup_append(EPOCH_PREV, &[tx(1, 1, recs)]).is_ok());
    assert_eq!(meta.backup_acked(EPOCH_PREV).unwrap(), 1);
    let report = reship_stored_through(&meta, 0);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.tail_beyond_gap_in_log, 1, "{report:?}");
    assert!(report.beyond_gap_live.is_empty(), "{report:?}");
}

/// W6 T1 (twin, review MUST-5): a copy that carries a re-ship's identity
/// (`TailOf` of epoch 1) with no rid, held in epoch 2's tail, is in the log
/// at `(2, last)` the way the kept merge skips it, though the identity's own
/// epoch shows nothing. By identity alone it would be live and held.
#[test]
fn a_re_shipped_copy_without_a_rid_is_in_the_log_by_its_position() {
    let meta = Meta::open_in_memory().unwrap();
    let carried = vec![create(ROOT_INO, "y", ino(1))];
    log_carries(&meta, 2, &[1], &carried);
    let mut again = vec![LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq: 5,
        last: 6,
    }];
    again.push(create(ROOT_INO, "x", ino(2)));
    assert!(meta.backup_append(2, &[tx(1, 1, again)]).is_ok());
    let report = meta
        .reship_epochs_at_takeover(
            None,
            &[constellation_meta::TailArgs {
                epoch: 2,
                through: 0,
                config_version: 3,
                class: None,
            }],
        )
        .unwrap();
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.tail_beyond_gap_in_log, 1, "{report:?}");
    assert!(report.beyond_gap_live.is_empty(), "{report:?}");
}

/// The tails of two epochs. The later one begins with the earlier one's rows, as
/// its holder re-shipped them; the copy of the earlier one lacks some by now
/// (`end-waits-regranted` seed 99: the claimant left out what it held as the
/// delegate). Every row goes where it was: here `x` is made, removed and made again.
#[test]
fn a_tail_that_lacks_rows_does_not_go_ahead_of_the_later_tail_that_has_them() {
    let meta = Meta::open_in_memory().unwrap();
    let done = |seq| LogRecord::Completed { rid: rid(2, seq) };
    let unlink = LogRecord::Unlink {
        parent: ROOT_INO,
        name: "x".into(),
        time_ns: 11,
    };
    let rows = [
        vec![create(ROOT_INO, "x", ino(1)), done(1)],
        vec![unlink, done(2)],
        vec![create(ROOT_INO, "x", ino(2)), done(3)],
        vec![create(ROOT_INO, "only-in-the-earlier", ino(3)), done(4)],
    ];
    let first = |i: usize| 2 * i as u64 + 1;
    let earlier = [2, 3].map(|i| tx(first(i), first(i) + 1, rows[i].clone()));
    let mut later: Vec<BackupTx> = (0..3)
        .map(|i| {
            let mut records = vec![LogRecord::TailOf {
                epoch: EPOCH_PREV,
                jseq: first(i),
                last: first(i) + 1,
            }];
            records.extend(rows[i].clone());
            tx(3 * i as u64 + 1, 3 * i as u64 + 3, records)
        })
        .collect();
    // (A hole says nothing of where the earlier rows go.)
    later.insert(1, tx(4, 4, vec![]));
    for t in &mut later[2..] {
        (t.first, t.last) = (t.first + 1, t.last + 1);
    }
    later.push(tx(11, 12, vec![create(ROOT_INO, "y", ino(4)), done(5)]));
    let tails = [(EPOCH_PREV, &earlier[..]), (2, &later[..])].map(|(epoch, txs)| {
        assert!(meta.backup_append(epoch, txs).is_ok());
        constellation_meta::TailArgs {
            epoch,
            through: txs.iter().map(|t| t.last).max().unwrap(),
            config_version: 3,
            class: None,
        }
    });
    let report = meta.reship_epochs_at_takeover(None, &tails).unwrap();
    assert_eq!((report.tail_applied, report.tail_dedup), (5, 1));
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    let order: Vec<_> = (journal.iter())
        .map(|t| constellation_meta::tail_identity(&t.records).unwrap())
        .collect();
    assert_eq!(order, [(1, 1), (1, 3), (1, 5), (1, 7), (2, 11)]);
    let x = meta.lookup(ROOT_INO, "x").unwrap().unwrap();
    assert_eq!(x.ino, ino(2));
}

/// W6 T2: the contiguous hold bridges no gap. A row past a real gap is live
/// and not held; the one under a contiguous hold is held; the spans past
/// `through` list every stored transaction there, holes included.
#[test]
fn a_row_past_a_real_gap_is_not_held() {
    let meta = Meta::open_in_memory().unwrap();
    let a = vec![
        create(ROOT_INO, "a", ino(1)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let b = vec![
        create(ROOT_INO, "b", ino(2)),
        LogRecord::Completed { rid: rid(2, 2) },
    ];
    let c = vec![
        create(ROOT_INO, "c", ino(3)),
        LogRecord::Completed { rid: rid(2, 3) },
    ];
    // a: 1..2, b: 3..4 (contiguous), c: 6..7 (past a gap at 5).
    let txs = [tx(1, 2, a), tx(3, 4, b), tx(6, 7, c)];
    assert!(meta.backup_append(EPOCH_PREV, &txs).is_ok());
    assert_eq!(meta.backup_acked(EPOCH_PREV).unwrap(), 4);
    let report = reship_stored_through(&meta, 2);
    assert_eq!(report.tail_beyond_gap, 2);
    let live: Vec<(u64, bool)> = report
        .beyond_gap_live
        .iter()
        .map(|t| (t.first, t.held))
        .collect();
    assert_eq!(live, vec![(3, true), (6, false)], "{report:?}");
    assert_eq!(
        report.beyond_gap_spans,
        vec![(EPOCH_PREV, 3, 4), (EPOCH_PREV, 6, 7)]
    );
}

/// Review MUST-4: a row whose rid has an outcome here that no re-ship in the
/// log proves carried is `tail_beyond_gap_done`, never `_in_log`; and an
/// outcome of the other kind (a refusal of the rid against a `Completed` row)
/// proves nothing: the row stays live.
#[test]
fn a_done_rid_past_through_is_counted_apart_and_an_outcome_of_another_kind_is_live() {
    // The log carries the rid completed under another identity: done.
    let meta = reshipped_and_read_again(&[&reshipped(3, row(7))], row(7));
    let report = reship_stored_through(&meta, 0);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.tail_beyond_gap_done, 1, "{report:?}");
    assert_eq!(report.tail_beyond_gap_in_log, 0, "{report:?}");
    assert!(report.beyond_gap_live.is_empty(), "{report:?}");
    // The log carries a refusal of the rid, the row says it executed: live.
    let refusal = vec![LogRecord::Refused {
        rid: rid(2, 1),
        code: Code::Exists,
    }];
    let meta = reshipped_and_read_again(&[&refusal], row(7));
    assert!(meta.completed_outcome(rid(2, 1)).unwrap().is_some());
    let report = reship_stored_through(&meta, 0);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.tail_beyond_gap_done, 0, "{report:?}");
    assert_eq!(report.beyond_gap_live.len(), 1, "{report:?}");
}

/// Review SHOULD-1: a row that carries a `DropHeld` the log lacks (its
/// dropper's undecided drop) is a safe drop of its own class, never live.
#[test]
fn an_undecided_drop_held_past_through_is_fenced_not_live() {
    let meta = Meta::open_in_memory().unwrap();
    let drop_held = LogRecord::DropHeld {
        ino: ino(1),
        chunks: Vec::new(),
        rolled_back: Vec::new(),
        fills: Vec::new(),
        queued: Vec::new(),
    };
    assert!(meta
        .backup_append(EPOCH_PREV, &[tx(1, 1, vec![drop_held])])
        .is_ok());
    let report = reship_stored_through(&meta, 0);
    assert_eq!(report.tail_beyond_gap, 1);
    assert_eq!(report.tail_beyond_gap_fenced, 1, "{report:?}");
    assert!(report.beyond_gap_live.is_empty(), "{report:?}");
}

/// ADR-51 (M5): a member that is not the claimant applies the marker segment
/// of a partial abandon before the segments that carry the tail's rows. The
/// copies at or below the record's `through_known` are in the carried tail
/// and stay (they retire on carry); the ones past it strand and replay by
/// rid. Fails on the parent: the record's `through_known` was never read, so
/// every copy of the epoch stranded and replayed while the claim carried it.
#[test]
fn a_returning_member_keeps_tail_named_copies_after_a_partial_abandon() {
    let meta = Meta::open_in_memory().unwrap();
    let row = |n: u64| {
        vec![
            create(ROOT_INO, &format!("m{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    for n in 1..=5 {
        meta.install_streamed_committed(EPOCH_PREV, 1, n, n, &row(n), true, (0, 0))
            .unwrap();
    }
    // The claim carried rows 1..=3 and the operator abandoned the rest.
    let marker = vec![
        LogRecord::TailFollowsThrough {
            prev_epoch: EPOCH_PREV,
            through: 3,
        },
        LogRecord::GroupAbandoned {
            epoch: EPOCH_PREV,
            gen: 0,
            through_known: 3,
        },
    ];
    meta.apply_segment_rows(1, EPOCH_PREV + 1, 0, &[], &[], &marker, &Default::default())
        .unwrap();
    let rids: Vec<_> = meta
        .pending_replays()
        .unwrap()
        .iter()
        .map(|q| q.rid)
        .collect();
    assert_eq!(
        rids,
        vec![rid(1, 4), rid(1, 5)],
        "only the uncarried replay"
    );
    let kept: Vec<_> = meta
        .kept_streamed(EPOCH_PREV, 1)
        .unwrap()
        .iter()
        .map(|t| t.first)
        .collect();
    assert_eq!(
        kept,
        vec![1, 2, 3],
        "the carried copies wait for their tail"
    );
}

/// A copy of epoch 3 begins with rows of epoch 1 that its holder had taken over. The claim
/// gives epoch 3's group up and carries the first two rows: its marker says so by their place
/// in epoch 3's journal, or by epoch 1's own record. They stay until the log has them, also
/// the one that names no request and cannot run again; the rest runs again. Fails before:
/// they went at once, as rows of another epoch than the marker names.
#[test]
fn an_abandon_keeps_the_older_rows_of_a_copy_that_the_claim_carries() {
    let of = |jseq| LogRecord::TailOf {
        epoch: 1,
        jseq,
        last: jseq,
    };
    let done = |n| LogRecord::Completed { rid: rid(1, n) };
    let set = |n: u64| vec![create(ROOT_INO, &format!("o{n}"), ino(n)), done(n)];
    let taken_over = |n: u64, records: Vec<LogRecord>| {
        let records = std::iter::once(of(n)).chain(records);
        tx(n, n, records.collect())
    };
    let released = LogRecord::StreamReleased {
        node: 50,
        gen: 1,
        through: 1,
    };
    let copy = [
        taken_over(1, vec![released]),
        taken_over(2, set(2)),
        taken_over(3, set(3)),
        tx(5, 5, set(5)),
    ];
    let given_up = |through_known| LogRecord::GroupAbandoned {
        epoch: 3,
        gen: 0,
        through_known,
    };
    let older = LogRecord::TailFollowsThrough {
        prev_epoch: 1,
        through: 2,
    };
    for marker in [vec![given_up(2)], vec![older, given_up(0)]] {
        let member = Meta::open_in_memory().unwrap();
        member.member_copy_put(3, 1, &copy).unwrap();
        let streamed = Meta::open_in_memory().unwrap();
        for t in &copy {
            streamed
                .install_streamed_committed(3, 1, t.first, t.last, &t.records, true, (0, 0))
                .unwrap();
        }
        for meta in [&member, &streamed] {
            meta.apply_segment_rows(1, 4, 0, &[], &[], &marker, &Default::default())
                .unwrap();
            let queued = meta.pending_replays().unwrap();
            let rids: Vec<_> = queued.iter().map(|q| q.rid).collect();
            assert_eq!(rids, vec![rid(1, 3), rid(1, 5)], "{marker:?}");
        }
        let firsts = |txs: &[BackupTx]| -> Vec<u64> {
            let live = txs.iter().filter(|t| !t.records.is_empty());
            live.map(|t| t.first).collect()
        };
        let (_, left) = member.member_copy(3).unwrap().expect("the copy");
        assert_eq!(firsts(&left), vec![1, 2], "{marker:?}");
        let left = streamed.kept_streamed(3, 1).unwrap();
        assert_eq!(firsts(&left), vec![1, 2], "{marker:?}");
    }
}

/// A copy of epoch 3 with a row of epoch 1 that its holder had taken over, and one of its own.
/// The claim carries epoch 3 whole, so the copy keeps both and none runs again: neither if the
/// marker says that nothing of epoch 1 comes under its own name (the node that had it was
/// retired), nor if the operator gave up the group of a later epoch. Fails before: the first
/// marker made a member's copy drop the older row for good, the second made a node that
/// follows the stream run both again.
#[test]
fn a_copy_keeps_the_older_rows_of_an_epoch_that_the_claim_carries_whole() {
    let copy = |older: bool| {
        let row = |n: u64| {
            vec![
                create(ROOT_INO, &format!("w{n}"), ino(n)),
                LogRecord::Completed { rid: rid(1, n) },
            ]
        };
        let mut taken_over = row(1);
        let of = LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 2,
        };
        if older {
            taken_over.insert(0, of);
        }
        [tx(1, 2, taken_over), tx(3, 4, row(3))]
    };
    let carries = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let given_up = |epoch| LogRecord::GroupAbandoned {
        epoch,
        gen: 0,
        through_known: 0,
    };
    // (The last two say both of epoch 3: the larger end counts.)
    let markers = [
        (4, vec![carries(1, 0), carries(2, 0), carries(3, 4)]),
        (5, vec![carries(3, 4), carries(4, 0), given_up(4)]),
        (4, vec![carries(3, 4), given_up(3)]),
        (4, vec![given_up(3), carries(3, 4)]),
    ];
    let mut wrong = Vec::new();
    for (epoch, marker) in &markers {
        for older in [false, true] {
            let copy = copy(older);
            let member = Meta::open_in_memory().unwrap();
            member.member_copy_put(3, 1, &copy).unwrap();
            let streamed = Meta::open_in_memory().unwrap();
            for t in &copy {
                streamed
                    .install_streamed_committed(3, 1, t.first, t.last, &t.records, true, (0, 0))
                    .unwrap();
            }
            for (what, meta) in [("member", &member), ("streamed", &streamed)] {
                meta.apply_segment_rows(1, *epoch, 0, &[], &[], marker, &Default::default())
                    .unwrap();
                let queued = meta.pending_replays().unwrap().len();
                let left = if what == "member" {
                    let copy = meta.member_copy(3).unwrap();
                    copy.map_or(Vec::new(), |(_, txs)| txs)
                } else {
                    meta.kept_streamed(3, 1).unwrap()
                };
                let left = left.iter().filter(|t| !t.records.is_empty()).count();
                if (left, queued) != (2, 0) {
                    wrong.push(format!(
                        "marker of {epoch}, {marker:?}, {what}, older row: {older}: keeps {left}, runs {queued} again"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The place counts, not the number the older row had in its own epoch: one that lies past the
/// end of what the claim carries is given up with the group, and runs again.
#[test]
fn an_older_row_past_the_end_that_a_claim_carries_runs_again_after_an_abandon() {
    let row = |n: u64| {
        vec![
            create(ROOT_INO, &format!("p{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    let mut older = row(3);
    older.insert(
        0,
        LogRecord::TailOf {
            epoch: 1,
            jseq: 1,
            last: 1,
        },
    );
    let copy = [tx(1, 1, row(1)), tx(2, 2, row(2)), tx(3, 3, older)];
    let marker = [LogRecord::GroupAbandoned {
        epoch: 3,
        gen: 0,
        through_known: 2,
    }];
    let member = Meta::open_in_memory().unwrap();
    member.member_copy_put(3, 1, &copy).unwrap();
    let streamed = Meta::open_in_memory().unwrap();
    for t in &copy {
        streamed
            .install_streamed_committed(3, 1, t.first, t.last, &t.records, true, (0, 0))
            .unwrap();
    }
    for meta in [&member, &streamed] {
        meta.apply_segment_rows(1, 4, 0, &[], &[], &marker, &Default::default())
            .unwrap();
        let queued = meta.pending_replays().unwrap();
        let rids: Vec<_> = queued.iter().map(|q| q.rid).collect();
        assert_eq!(rids, vec![rid(1, 3)]);
    }
}

/// The same for what a node keeps after it has read the marker: a copy that it makes only
/// then, and one that a rebuild of its namespace judges by the rebuilt log. The older row
/// stays until the log has it. Fails before: both dropped it.
#[test]
fn a_copy_made_or_rebuilt_after_the_marker_keeps_the_older_rows_too() {
    let row = |n: u64| {
        vec![
            LogRecord::TailOf {
                epoch: 1,
                jseq: n,
                last: n,
            },
            create(ROOT_INO, &format!("k{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    let carries = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let read = |meta: &Meta, seq, records: &[LogRecord]| {
        meta.apply_segment_rows(seq, 4, 0, &[], &[], records, &Default::default())
            .unwrap();
    };
    let live = |meta: &Meta| -> Vec<u64> {
        let copy = meta.member_copy(3).unwrap();
        let rows = copy.map_or(Vec::new(), |(_, txs)| txs);
        let live = rows.iter().filter(|t| !t.records.is_empty());
        live.map(|t| t.first).collect()
    };
    // (The second marker is of a claim that says nothing of epoch 1, above a floor. The last
    // claim did not have the second row.)
    let markers = [
        (vec![vec![carries(1, 0), carries(3, 2)]], vec![1, 2]),
        (vec![vec![carries(2, 0)], vec![carries(3, 2)]], vec![1, 2]),
        (vec![vec![carries(2, 0)], vec![carries(3, 1)]], vec![1]),
    ];
    for (markers, stay) in &markers {
        for rebuilt in [false, true] {
            let meta = Meta::open_in_memory().unwrap();
            let copy = [tx(1, 1, row(1)), tx(2, 2, row(2))];
            if rebuilt {
                meta.member_copy_put(3, 1, &copy).unwrap();
                let side = Meta::open_in_memory().unwrap();
                for (seq, marker) in (1..).zip(markers) {
                    read(&side, seq, marker);
                }
                meta.replace_ns_from_rebuilt(&side, &Default::default())
                    .unwrap();
            } else {
                for (seq, marker) in (1..).zip(markers) {
                    read(&meta, seq, marker);
                }
                meta.member_copy_put(3, 1, &copy).unwrap();
            }
            let what = format!("{markers:?}, rebuilt: {rebuilt}");
            assert_eq!(live(&meta), *stay, "{what}");
            let next = markers.len() as u64 + 1;
            read(&meta, next, &row(1));
            assert_eq!(live(&meta), stay[1..], "{what}");
        }
    }
}

/// The log tells the end of epoch 1, by a marker that names it or by a claim without a tail,
/// and nothing yet of the end of epoch 3, whose holder may be the one that carries the older
/// rows. A copy of epoch 3 keeps them until the log has them, whether it was there before the
/// marker, was made after it, or is judged by a rebuild.
#[test]
fn a_copy_keeps_its_older_rows_while_the_end_of_its_own_tenure_is_not_told() {
    let row = |n: u64| {
        vec![
            LogRecord::TailOf {
                epoch: 1,
                jseq: n,
                last: n,
            },
            create(ROOT_INO, &format!("u{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ]
    };
    let carries = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let read = |meta: &Meta, seq, records: &[LogRecord]| {
        meta.apply_segment_rows(seq, 3, 0, &[], &[], records, &Default::default())
            .unwrap();
    };
    let live = |meta: &Meta| -> Vec<u64> {
        let copy = meta.member_copy(3).unwrap();
        let rows = copy.map_or(Vec::new(), |(_, txs)| txs);
        let live = rows.iter().filter(|t| !t.records.is_empty());
        live.map(|t| t.first).collect()
    };
    let copy = [tx(1, 1, row(1)), tx(2, 2, row(2))];
    for marker in [vec![carries(1, 0), carries(2, 2)], vec![carries(2, 0)]] {
        for how in ["before", "after", "rebuild"] {
            let meta = Meta::open_in_memory().unwrap();
            if how != "after" {
                meta.member_copy_put(3, 1, &copy).unwrap();
            }
            if how == "rebuild" {
                let side = Meta::open_in_memory().unwrap();
                read(&side, 1, &marker);
                meta.replace_ns_from_rebuilt(&side, &Default::default())
                    .unwrap();
            } else {
                read(&meta, 1, &marker);
            }
            if how == "after" {
                meta.member_copy_put(3, 1, &copy).unwrap();
            }
            assert_eq!(live(&meta), [1, 2], "{marker:?}, {how}");
            read(&meta, 2, &row(1));
            assert_eq!(live(&meta), [2], "{marker:?}, {how}");
        }
    }
}

/// A node was down while a claim went on without the row of epoch 1 that only this node's copy
/// of epoch 3 has: the lease said that an earlier claim had carried it. The node returns and
/// reads the log: the marker, the rows that the claim carried, and the marker of the next
/// claim, which has no tail. Its row stays and does not run, and it counts among what the node
/// holds for others, which refuses its `leave`.
#[test]
fn a_row_that_a_claim_left_out_stays_in_the_copy_of_a_returning_node() {
    let row = |n: u64, of: Option<(u64, u64, u64)>| {
        let of = of.map(|(epoch, jseq, last)| LogRecord::TailOf { epoch, jseq, last });
        let mut records = Vec::from_iter(of);
        records.push(create(ROOT_INO, &format!("l{n}"), ino(n)));
        records.push(LogRecord::Completed { rid: rid(1, n) });
        records
    };
    let copy = [tx(1, 2, row(1, Some((1, 1, 2)))), tx(3, 4, row(3, None))];
    let back = Meta::open_in_memory().unwrap();
    back.member_copy_put(3, 1, &copy).unwrap();
    let carries = |prev_epoch, through| LogRecord::TailFollowsThrough {
        prev_epoch,
        through,
    };
    let log = [
        (4, vec![carries(1, 0), carries(3, 4)]),
        (4, row(3, Some((3, 3, 4)))),
        (5, vec![carries(4, 0)]),
        (6, vec![carries(5, 0)]),
    ];
    for (seq, (epoch, records)) in (1..).zip(&log) {
        back.apply_segment_rows(seq, *epoch, 0, &[], &[], records, &Default::default())
            .unwrap();
        assert_eq!(back.pending_replays().unwrap(), vec![], "segment {seq}");
    }
    let (_, left) = back.member_copy(3).unwrap().expect("the copy");
    let live = left.iter().filter(|t| !t.records.is_empty());
    assert_eq!(live.map(|t| t.first).collect::<Vec<_>>(), vec![1]);
    assert_eq!(back.held_for_others().unwrap().total(), 1);
}

/// ADR-57: the takeover gate rolls back this node's own acknowledged row of
/// an older tenure into its member copy, and the namespace lacks it until the
/// log or a tail carries it again: reads of its keys are held, and the gate's
/// tail re-apply that carries the row's identity releases them.
#[test]
fn the_gate_holds_a_rolled_back_acknowledged_row_until_its_tail_re_applies_it() {
    let meta = Meta::open_in_memory().unwrap();
    meta.set_holder_epoch(1);
    {
        let _c = PendingClass::set(RowCommit::ROOT_GROUP);
        execute_mutate(
            &meta,
            &MutateOp::Create {
                parent: ROOT_INO,
                name: "held".into(),
                ino: ino(7),
                mode: 0o644,
                uid: 0,
                gid: 0,
            },
            Some(rid(3, 1)),
        )
        .unwrap();
    }
    meta.set_holder_epoch(0);
    let key = [constellation_meta::ReadKey::Dentry(ROOT_INO, "held".into())];
    let other = [constellation_meta::ReadKey::Dentry(ROOT_INO, "z".into())];
    let proof = Default::default();
    let carried = Default::default();
    // The strand alone (no tail names the row): rolled back, held.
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
        None,
    )
    .unwrap();
    assert!(meta.lookup(ROOT_INO, "held").unwrap().is_none());
    assert!(meta.pending_replays().unwrap().is_empty());
    assert!(meta.member_copy_touches(&key), "held between the two");
    assert!(!meta.member_copy_touches(&other));
    // The tail that carries the row's identity re-applies it.
    let recs = vec![
        create(ROOT_INO, "held", ino(7)),
        LogRecord::Completed { rid: rid(3, 1) },
    ];
    let report = reship(&meta, &[tx(1, 1, recs)]).unwrap();
    assert_eq!(report.tail_applied, 1);
    assert!(meta.lookup(ROOT_INO, "held").unwrap().is_some());
    assert!(!meta.member_copy_touches(&key), "released by the tail");
}

// ---------------------------------------------------- ADR-59 part B (B2)

fn drop_held(idents: &[(u64, u64)]) -> LogRecord {
    LogRecord::DropHeld {
        ino: 9,
        chunks: Vec::new(),
        rolled_back: idents.iter().map(|i| (*i, None)).collect(),
        fills: Vec::new(),
        queued: Vec::new(),
    }
}

/// B2, 1714's shape (D2): a copy of a row the drop rolled back reaches this
/// node's backup tail after the log carried the `DropHeld`. It is stored as a
/// hole (the copy stores consult `retired` at ingest), so the successor's
/// gate meets no row of it. Fail before the ingest rule: the row landed as
/// `Completed`, behind its own refusal. (The gate's own `tail_retired` rule,
/// for a copy a source serves, is pinned in the core's tests.)
#[test]
fn a_tail_row_a_drop_held_of_the_log_retired_is_not_reshipped() {
    let meta = Meta::open_in_memory().unwrap();
    meta.apply_segment_rows(
        1,
        EPOCH_PREV,
        0,
        &[9],
        &[(0, 0)],
        &[
            drop_held(&[(EPOCH_PREV, 1)]),
            LogRecord::Refused {
                rid: rid(2, 1),
                code: Code::Io,
            },
        ],
        &Default::default(),
    )
    .unwrap();
    let seed = vec![
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let other = vec![
        create(ROOT_INO, "y", ino(8)),
        LogRecord::Completed { rid: rid(2, 2) },
    ];
    let report = reship(&meta, &[tx(1, 2, seed), tx(3, 4, other)]).unwrap();
    assert_eq!(
        (report.tail_retired, report.tail_applied, report.tail_done),
        (0, 1, 0),
        "{report:?}"
    );
    assert!(meta.lookup(ROOT_INO, "x").unwrap().is_none());
    assert!(
        meta.lookup(ROOT_INO, "y").unwrap().is_some(),
        "each other row once"
    );
}

/// A member's copy still has rows that the log has settled: the member has not applied
/// those segments, or kept the rows after them. Shipped by its own epoch, rolled back by a
/// drop, or re-shipped by a takeover, no such row gets into the log again. The claimant
/// ships the one that the log does not know.
#[test]
fn a_copy_with_rows_that_the_log_settled_ships_only_the_others() {
    let row = |n: u64, name: &str| {
        let records = vec![
            create(ROOT_INO, name, ino(n)),
            LogRecord::Completed { rid: rid(2, n) },
        ];
        tx(2 * n - 1, 2 * n, records)
    };
    let rows = [
        row(1, "ship"),
        row(2, "drop"),
        row(3, "tail"),
        row(4, "live"),
    ];
    let member = Meta::open_in_memory().unwrap();
    member.member_copy_put(EPOCH_PREV, 1, &rows).unwrap();

    let meta = Meta::open_in_memory().unwrap();
    let apply = |seq, epoch, through, seqs: &[u64], records: &[LogRecord]| {
        let origins = vec![(0, 0); seqs.len()];
        meta.apply_segment_rows(
            seq,
            epoch,
            through,
            seqs,
            &origins,
            records,
            &Default::default(),
        )
        .unwrap();
    };
    apply(1, EPOCH_PREV, 2, &[1, 2], &rows[0].records);
    apply(2, EPOCH_PREV, 2, &[9], &[drop_held(&[(EPOCH_PREV, 3)])]);
    let mut again = vec![LogRecord::TailOf {
        epoch: EPOCH_PREV,
        jseq: 5,
        last: 6,
    }];
    again.extend(rows[2].records.clone());
    apply(3, EPOCH_PREV + 1, 0, &[], &again);

    let (_, served) = member.member_copy(EPOCH_PREV).unwrap().unwrap();
    assert_eq!(served, rows, "premise");
    meta.backup_append(EPOCH_PREV, &served).unwrap();
    let args = constellation_meta::TailArgs {
        epoch: EPOCH_PREV,
        through: 8,
        config_version: 3,
        class: None,
    };
    let report = meta.reship_at_takeover(None, Some(args)).unwrap();
    assert_eq!(report.tail_applied, 1, "{report:?}");
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    assert_eq!(journal.len(), 1, "{journal:?}");
    assert!(journal[0].records.contains(&rows[3].records[0]));
    assert!(meta.lookup(ROOT_INO, "drop").unwrap().is_none());
}

/// B3 (ii) (D1, D2): the dropper's record shipped and it died before the
/// apply. The log carries the `DropHeld`: this node's member copy of the
/// seed is a hole (no live row), and the successor's gate re-ships no row of the seed, each other row once.
#[test]
fn a_dropper_that_dies_after_its_record_shipped_leaves_holes_and_no_row() {
    use constellation_meta::MemberTx;
    let meta = Meta::open_in_memory().unwrap();
    let seed = vec![
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let live = |meta: &Meta| -> usize {
        meta.member_copy_rows(EPOCH_PREV)
            .unwrap()
            .map_or(0, |(_, rows)| {
                rows.iter().filter(|r| !r.tx.records.is_empty()).count()
            })
    };
    meta.member_copy_put_rows(
        EPOCH_PREV,
        1,
        &[MemberTx {
            tx: tx(1, 2, seed.clone()),
            class: RowCommit::ROOT_GROUP,
            rid: Some(rid(2, 1)),
            op: None,
            lock_tag: Default::default(),
        }],
    )
    .unwrap();
    assert_eq!(live(&meta), 1);
    meta.apply_segment_rows(
        1,
        EPOCH_PREV,
        0,
        &[9],
        &[(0, 0)],
        &[drop_held(&[(EPOCH_PREV, 1)])],
        &Default::default(),
    )
    .unwrap();
    assert_eq!(live(&meta), 0, "the member copy of the seed is a hole");
    let other = vec![
        create(ROOT_INO, "y", ino(8)),
        LogRecord::Completed { rid: rid(2, 2) },
    ];
    let report = reship(&meta, &[tx(1, 2, seed), tx(3, 4, other)]).unwrap();
    assert_eq!(report.tail_applied, 1, "{report:?}");
    assert!(
        meta.lookup(ROOT_INO, "x").unwrap().is_none(),
        "no row of the seed"
    );
    assert!(meta.lookup(ROOT_INO, "y").unwrap().is_some());
}

/// B2 (MUST-B2): a tail row whose rid has *any* outcome here is done, a
/// `Refused` one included. Fail before: only an `Executed` outcome counted.
#[test]
fn a_tail_row_whose_rid_was_refused_here_is_done() {
    let meta = Meta::open_in_memory().unwrap();
    meta.apply_segment_rows(
        1,
        EPOCH_PREV,
        0,
        &[],
        &[],
        &[LogRecord::Refused {
            rid: rid(2, 1),
            code: Code::Io,
        }],
        &Default::default(),
    )
    .unwrap();
    let seed = vec![
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let report = reship(&meta, &[tx(1, 2, seed)]).unwrap();
    assert_eq!(
        (report.tail_done, report.tail_applied),
        (1, 0),
        "{report:?}"
    );
    assert!(meta.lookup(ROOT_INO, "x").unwrap().is_none());
}

/// Brehold (F-c): the skipped row is told apart by what the rid's outcome
/// here is. A refusal over an executed tail row is designed when it is a
/// repair drop's (`Code::Io` here: counted `tail_done_refused`, no
/// violation); an `ABANDONED_CODE` refusal over it is a settle answered
/// ahead of the tail (`tail_abandoned_over_executed`), which the sim fails a
/// seed for. A tail row that is itself a refusal is never the violation.
#[test]
fn a_tail_row_that_executed_over_an_abandoned_refusal_is_the_violation() {
    for (code, violation) in [
        (Code::Io, false),
        (constellation_meta::ABANDONED_CODE, true),
    ] {
        let meta = Meta::open_in_memory().unwrap();
        meta.apply_segment_rows(
            1,
            EPOCH_PREV,
            0,
            &[],
            &[],
            &[LogRecord::Refused {
                rid: rid(2, 1),
                code,
            }],
            &Default::default(),
        )
        .unwrap();
        let seed = vec![
            create(ROOT_INO, "x", ino(7)),
            LogRecord::Completed { rid: rid(2, 1) },
        ];
        let report = reship(&meta, &[tx(1, 2, seed)]).unwrap();
        assert_eq!(
            (
                report.tail_done,
                report.tail_done_refused,
                report.tail_abandoned_over_executed
            ),
            (1, 1, usize::from(violation)),
            "{code:?}: {report:?}"
        );
    }
    // The tail row is itself a refusal and the log's outcome is a refusal:
    // skipped as done, and not the violation (nothing executed).
    let meta = Meta::open_in_memory().unwrap();
    let abandoned = LogRecord::Refused {
        rid: rid(2, 1),
        code: constellation_meta::ABANDONED_CODE,
    };
    meta.apply_segment_rows(
        1,
        EPOCH_PREV,
        0,
        &[],
        &[],
        std::slice::from_ref(&abandoned),
        &Default::default(),
    )
    .unwrap();
    let report = reship(&meta, &[tx(1, 1, vec![abandoned])]).unwrap();
    assert_eq!(
        (
            report.tail_done,
            report.tail_done_refused,
            report.tail_abandoned_over_executed
        ),
        (1, 1, 0),
        "{report:?}"
    );
    // The tail row is a refusal of the rid and the log's outcome is an
    // execution: skipped, not the violation (the op ran; its refusal is the
    // tail's late copy).
    let meta = Meta::open_in_memory().unwrap();
    execute_mutate(
        &meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "x".into(),
            ino: ino(7),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(2, 1)),
    )
    .unwrap();
    let refusal = vec![LogRecord::Refused {
        rid: rid(2, 1),
        code: constellation_meta::ABANDONED_CODE,
    }];
    let report = reship(&meta, &[tx(1, 1, refusal)]).unwrap();
    assert_eq!(
        (
            report.tail_done,
            report.tail_done_refused,
            report.tail_abandoned_over_executed
        ),
        (1, 0, 0),
        "{report:?}"
    );
}

/// B2 (D2): a `DropHeld` in the sealed tail that the log does not carry is
/// its deposed dropper's undecided drop: fenced, and what it names is not
/// retired (the rows re-ship as the acknowledged rows they are).
#[test]
fn a_drop_held_the_log_lacks_is_fenced() {
    let meta = Meta::open_in_memory().unwrap();
    let seed = vec![
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let report = reship(
        &meta,
        &[
            tx(1, 2, seed),
            tx(3, 3, vec![drop_held(&[(EPOCH_PREV, 1)])]),
        ],
    )
    .unwrap();
    assert_eq!(
        (
            report.tail_drop_fenced,
            report.tail_applied,
            report.tail_retired
        ),
        (1, 1, 0),
        "{report:?}"
    );
    assert!(meta.lookup(ROOT_INO, "x").unwrap().is_some());
    assert!(!meta.number_dropped_for_tests(EPOCH_PREV, 1));
}

/// ADR-59 part B, 846's shape (one hole writer for the backup tail): the
/// holder resent a hole over rows its journal no longer has, which merged two
/// transactions' spans; its next resend streams the first span as a narrower
/// hole again, and a late copy of the second transaction. The wider hole stays
/// (no span of the tail shrinks) and the late copy is not kept. A drop of the
/// log then retires the first transaction's identity; a late copy of it is no
/// copy either. Fail before: the narrower hole was stored over the wider one
/// (a debug build stopped at `backup_append`'s assertion "a stored span ...
/// keyed inside 77..=78 ends past it"; a release build stored the narrow hole
/// and kept the late copy of 79..=80 beside it).
#[test]
fn a_narrower_hole_resent_over_a_wider_one_leaves_the_wider_and_no_late_copy() {
    let meta = Meta::open_in_memory().unwrap();
    let live = |first: u64, last: u64, name: &str, n: u64| {
        tx(
            first,
            last,
            vec![
                create(ROOT_INO, name, ino(n)),
                LogRecord::Completed { rid: rid(2, n) },
            ],
        )
    };
    let hole = |first: u64, last: u64| tx(first, last, Vec::new());
    meta.backup_append(EPOCH_PREV, &[live(77, 78, "a", 1), live(79, 80, "b", 2)])
        .unwrap();
    // One hole over both (rows the journal no longer has).
    meta.backup_append(EPOCH_PREV, &[hole(77, 80)]).unwrap();
    let spans = |meta: &Meta| -> Vec<(u64, u64, usize)> {
        meta.backup_tail(EPOCH_PREV)
            .unwrap()
            .iter()
            .map(|t| (t.first, t.last, t.records.len()))
            .collect()
    };
    assert_eq!(spans(&meta), vec![(77, 80, 0)]);
    // The resend: the first span as a narrower hole, the second as a copy.
    meta.backup_append(EPOCH_PREV, &[hole(77, 78), live(79, 80, "b", 2)])
        .unwrap();
    assert_eq!(spans(&meta), vec![(77, 80, 0)], "one hole, no copy");
    // A drop of the log retires the first transaction's identity; a late copy
    // of it lands on the hole and is not kept.
    meta.apply_segment_rows(
        1,
        EPOCH_PREV,
        0,
        &[9],
        &[(0, 0)],
        &[drop_held(&[(EPOCH_PREV, 77)])],
        &Default::default(),
    )
    .unwrap();
    meta.backup_append(EPOCH_PREV, &[live(77, 78, "a", 1)])
        .unwrap();
    assert_eq!(spans(&meta), vec![(77, 80, 0)], "no copy of a retired row");
}

/// The successor's member copy of the sealed tail it re-ships stays
/// contiguous below its top row: a hole, a row whose rid is done here and a
/// dedup of an identity the tail carried already are kept as holes, as the
/// tail held them, and a hole above the top row is not kept. A claimant that
/// fetches the copy counts its hold to the top, not to the first row the
/// re-ship did not move. Fails on the parent: the copy held rows 1, 4 and 6
/// only (gaps at 2-3 and 5).
#[test]
fn the_successors_copy_has_no_gap_below_its_top_row() {
    let meta = Meta::open_in_memory().unwrap();
    // Row 3's rid is done here already.
    execute_mutate(
        &meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "y".into(),
            ino: ino(8),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(2, 2)),
    )
    .unwrap();
    let again = vec![
        tail_of(1),
        create(ROOT_INO, "x", ino(7)),
        LogRecord::Completed { rid: rid(2, 1) },
    ];
    let report = reship(
        &meta,
        &[
            tx(1, 1, row(7)),
            tx(2, 2, Vec::new()),
            tx(
                3,
                3,
                vec![
                    create(ROOT_INO, "y", ino(8)),
                    LogRecord::Completed { rid: rid(2, 2) },
                ],
            ),
            tx(
                4,
                4,
                vec![
                    create(ROOT_INO, "z", ino(9)),
                    LogRecord::Completed { rid: rid(2, 3) },
                ],
            ),
            tx(5, 5, again),
            tx(
                6,
                6,
                vec![
                    create(ROOT_INO, "w", ino(10)),
                    LogRecord::Completed { rid: rid(2, 4) },
                ],
            ),
            tx(7, 7, Vec::new()),
        ],
    )
    .unwrap();
    assert_eq!(
        (report.tail_applied, report.tail_done, report.tail_dedup),
        (3, 1, 1),
        "{report:?}"
    );
    let (_, rows) = meta.member_copy_rows(EPOCH_PREV).unwrap().unwrap();
    for pair in rows.windows(2) {
        assert_eq!(pair[1].tx.first, pair[0].tx.last + 1, "a gap in the copy");
    }
    let shape: Vec<(u64, bool)> = rows
        .iter()
        .map(|r| (r.tx.first, !r.tx.records.is_empty()))
        .collect();
    assert_eq!(
        shape,
        [
            (1, true),
            (2, false),
            (3, false),
            (4, true),
            (5, false),
            (6, true)
        ]
    );
}

/// The tail of epoch 1 the successor re-ships in the tests below: rows 1, 4
/// and 6 move with records; row 5 has records too, but duplicates row 1's
/// identity (a dedup), so it is a filler; a hole at 2, a row whose rid is done
/// on the successor at 3 and a hole above the top at 7. Its member copy has
/// fillers at 2-3 and 5, and nothing at 7.
fn gapped_tail() -> Vec<BackupTx> {
    vec![
        tx(1, 1, row(7)),
        tx(2, 2, Vec::new()),
        tx(
            3,
            3,
            vec![
                create(ROOT_INO, "y", ino(8)),
                LogRecord::Completed { rid: rid(2, 2) },
            ],
        ),
        tx(
            4,
            4,
            vec![
                create(ROOT_INO, "z", ino(9)),
                LogRecord::Completed { rid: rid(2, 3) },
            ],
        ),
        tx(
            5,
            5,
            vec![
                tail_of(1),
                create(ROOT_INO, "x", ino(7)),
                LogRecord::Completed { rid: rid(2, 1) },
            ],
        ),
        tx(
            6,
            6,
            vec![
                create(ROOT_INO, "w", ino(10)),
                LogRecord::Completed { rid: rid(2, 4) },
            ],
        ),
        tx(7, 7, Vec::new()),
    ]
}

/// Row 3's rid is done on the successor already.
fn done_row_3(meta: &Meta) {
    execute_mutate(
        meta,
        &MutateOp::Create {
            parent: ROOT_INO,
            name: "y".into(),
            ino: ino(8),
            mode: 0o644,
            uid: 0,
            gid: 0,
        },
        Some(rid(2, 2)),
    )
    .unwrap();
}

/// The successor's copy of epoch 1 as the transactions a backup holds.
fn copy_as_tail(meta: &Meta) -> Vec<BackupTx> {
    let (_, rows) = meta.member_copy_rows(EPOCH_PREV).unwrap().unwrap();
    rows.into_iter().map(|r| r.tx).collect()
}

/// A third node appends the successor's copy (fillers and all) as its backup
/// tail: its hold reaches the top row, and its gate applies the rows past the
/// former gap. (The copy before the fillers held rows 1, 4 and 6: the hold
/// stopped at 1.)
#[test]
fn a_third_node_holds_the_successors_copy_to_its_top_and_applies_past_the_gap() {
    let succ = Meta::open_in_memory().unwrap();
    done_row_3(&succ);
    reship(&succ, &gapped_tail()).unwrap();
    let copy = copy_as_tail(&succ);
    let top = copy.iter().map(|t| t.last).max().unwrap();
    assert_eq!(top, 6);

    let third = Meta::open_in_memory().unwrap();
    third.backup_append(EPOCH_PREV, &copy).unwrap();
    assert_eq!(third.backup_acked(EPOCH_PREV).unwrap(), top);
    let report = reship(&third, &copy).unwrap();
    // Rows 1, 4 and 6 (the row at 5 is a filler: the successor's dedup).
    assert_eq!(report.tail_applied, 3, "{report:?}");
    for name in ["x", "z", "w"] {
        assert!(
            third.lookup(ROOT_INO, name).unwrap().is_some(),
            "{name} applied"
        );
    }
    assert!(third.lookup(ROOT_INO, "y").unwrap().is_none());
}

/// The successor's own shipping pass (its journal rows carry the identities of
/// the rows it moved) retires the rows with records and the fillers below
/// them in the same pass: no copy and no hold stay.
#[test]
fn the_successors_fillers_drain_with_its_own_shipping_pass() {
    let meta = Meta::open_in_memory().unwrap();
    done_row_3(&meta);
    reship(&meta, &gapped_tail()).unwrap();
    assert_eq!(copy_as_tail(&meta).len(), 6);
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    let seqs: Vec<u64> = journal.iter().flat_map(|t| t.first..=t.last).collect();
    let top = *seqs.iter().max().unwrap();
    meta.ack_journal_rows_at(&seqs, top).unwrap();
    assert_eq!(meta.member_copy(EPOCH_PREV).unwrap(), None);
    assert!(meta.member_copy_epochs().unwrap().is_empty());
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// A restart between the gate and the re-ship's shipping pass: the copy with
/// its fillers is read back as it was, contiguous, and drains as above.
#[test]
fn the_successors_fillers_survive_a_restart_and_drain_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("m.db");
    let shape = |meta: &Meta| -> Vec<(u64, u64, bool)> {
        copy_as_tail(meta)
            .iter()
            .map(|t| (t.first, t.last, !t.records.is_empty()))
            .collect()
    };
    let before = {
        let meta = Meta::open(&db).unwrap();
        done_row_3(&meta);
        reship(&meta, &gapped_tail()).unwrap();
        let before = shape(&meta);
        meta.close().unwrap();
        before
    };
    let meta = Meta::open(&db).unwrap();
    assert_eq!(shape(&meta), before);
    for pair in copy_as_tail(&meta).windows(2) {
        assert_eq!(pair[1].first, pair[0].last + 1, "a gap in the copy");
    }
    let journal = meta.journal_txs_from(1, 1000).unwrap();
    let seqs: Vec<u64> = journal.iter().flat_map(|t| t.first..=t.last).collect();
    let top = *seqs.iter().max().unwrap();
    meta.ack_journal_rows_at(&seqs, top).unwrap();
    assert_eq!(meta.member_copy(EPOCH_PREV).unwrap(), None);
    assert!(meta.read_holds().is_empty(), "{:?}", meta.read_holds());
}

/// S4: a fetched copy whose filler stands for a row the claimant holds with
/// records in its own backup tail (a delegate's row the root appended, a done
/// or dedup row) supersedes the claimant's stored row there: the span is a
/// hole, the hold reaches the top. The row's carrier is the delegate's
/// re-stream to the next root (DECISIONS, ADR-59), not this tail.
#[test]
fn a_filler_in_an_appended_copy_supersedes_the_claimants_stored_row() {
    let meta = Meta::open_in_memory().unwrap();
    let live = |first: u64, name: &str, n: u64| {
        tx(
            first,
            first,
            vec![
                create(ROOT_INO, name, ino(n)),
                LogRecord::Completed { rid: rid(2, n) },
            ],
        )
    };
    meta.backup_append(
        EPOCH_PREV,
        &[live(1, "a", 1), live(2, "d", 2), live(3, "c", 3)],
    )
    .unwrap();
    // The fetched copy has a filler at 2 (and the rows around it).
    meta.backup_append(
        EPOCH_PREV,
        &[live(1, "a", 1), tx(2, 2, Vec::new()), live(3, "c", 3)],
    )
    .unwrap();
    let spans: Vec<(u64, u64, usize)> = meta
        .backup_tail(EPOCH_PREV)
        .unwrap()
        .iter()
        .map(|t| (t.first, t.last, t.records.len()))
        .collect();
    assert_eq!(spans, vec![(1, 1, 2), (2, 2, 0), (3, 3, 2)]);
    assert_eq!(meta.backup_acked(EPOCH_PREV).unwrap(), 3);
}

/// W6: the extent a re-ship's `TailOf` names is written in the transaction
/// that applies it, exactly `first..=last` of that epoch, and survives a
/// restart; a seq past `last`, before `first`, in another epoch, or of a
/// neighbouring transaction is not carried by it.
#[test]
fn a_reshipped_transactions_extent_is_exact_and_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("m.db");
    {
        let meta = Meta::open(&path).unwrap();
        let recs = vec![
            LogRecord::TailOf {
                epoch: EPOCH_PREV,
                jseq: 13,
                last: 14,
            },
            create(ROOT_INO, "x", ino(1)),
            LogRecord::Completed { rid: rid(2, 1) },
        ];
        meta.apply_segment_rows(
            1,
            2,
            0,
            &[1, 2, 3],
            &[(0, 0); 3],
            &recs,
            &Default::default(),
        )
        .unwrap();
        for (seq, want) in [(12, false), (13, true), (14, true), (15, false)] {
            let named = meta.log_names_seq(EPOCH_PREV, seq).unwrap();
            assert_eq!(named, want, "seq {seq}");
        }
        assert!(!meta.log_names_seq(2, 13).unwrap(), "another epoch");
    }
    let meta = Meta::open(&path).unwrap();
    for (seq, want) in [(12, false), (13, true), (14, true), (15, false)] {
        assert_eq!(
            meta.log_names_seq(EPOCH_PREV, seq).unwrap(),
            want,
            "after restart, seq {seq}"
        );
    }
}

/// Rows that the log has ahead of one that was held back are known after a restart, at a replica
/// and at the node that shipped them, also once the epoch is over; and they are forgotten when the
/// epoch's position passes them. Fails before: only the session kept them.
#[test]
fn rows_shipped_ahead_are_known_after_a_restart() {
    for shipper in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("m.db");
        let segment = |meta: &Meta, seq, epoch, through, rows: &[u64]| {
            let pos = constellation_meta::JournalPos {
                epoch,
                jseq: through,
            };
            let records: Vec<_> = (rows.iter())
                .map(|n| LogRecord::Completed {
                    rid: rid(2, 100 * seq + *n),
                })
                .collect();
            if shipper {
                meta.ack_shipped(rows, seq, Some((pos, &records))).unwrap();
                return;
            }
            let origins = vec![(0, 0); rows.len()];
            let none = Default::default();
            meta.apply_segment_rows(seq, epoch, through, rows, &origins, &records, &none)
                .unwrap();
        };
        let ranges = |meta: &Meta, epoch: u64| {
            let at = |n: &u64| {
                meta.kv_get(&format!("member_ahead:{epoch}:{n:020}"))
                    .unwrap()
            };
            let all = (1..=9).filter_map(|n| Some((n, at(&n)?.parse::<u64>().unwrap())));
            all.collect::<Vec<_>>()
        };
        {
            let meta = Meta::open(&path).unwrap();
            segment(&meta, 1, 1, 2, &[1, 2]);
            segment(&meta, 2, 1, 2, &[5, 6]);
            segment(&meta, 3, 1, 2, &[4]);
            segment(&meta, 4, 1, 2, &[9]);
        }
        let meta = Meta::open(&path).unwrap();
        assert_eq!(ranges(&meta, 1), [(4, 6), (9, 9)]);
        segment(&meta, 5, 1, 6, &[3]);
        assert_eq!(ranges(&meta, 1), [(9, 9)]);
        segment(&meta, 6, 2, 1, &[1]);
        drop(meta);
        let meta = Meta::open(&path).unwrap();
        assert_eq!(ranges(&meta, 1), [(9, 9)]);
        assert_eq!(ranges(&meta, 2), []);
        assert_eq!(ranges(&meta, 3), []);
    }
}

/// A tail counts as uploaded only with every row of it in the log, in whatever
/// order its re-ship went up, and not past its end or in another epoch.
#[test]
fn a_tail_is_in_the_log_only_with_every_row_of_it() {
    let row = |first: u64, n: u64| {
        let records = vec![
            create(ROOT_INO, &format!("f{n}"), ino(n)),
            LogRecord::Completed { rid: rid(1, n) },
        ];
        tx(first, first + 1, records)
    };
    let rows = [row(1, 1), row(3, 2), row(5, 3)];
    let meta = Meta::open_in_memory().unwrap();
    meta.backup_append(EPOCH_PREV, &rows).unwrap();
    assert!(!meta.tail_owed(EPOCH_PREV + 1).unwrap(), "no such tail");
    // (A marker that names the tail uploads no row of it.)
    let marker = LogRecord::TailFollowsThrough {
        prev_epoch: EPOCH_PREV,
        through: 6,
    };
    meta.apply_segment(1, 2, &[marker], &Default::default())
        .unwrap();
    for (seq, i) in [(2, 0), (3, 2), (4, 1)] {
        assert!(meta.tail_owed(EPOCH_PREV).unwrap(), "before {i}");
        assert!(!meta.log_carries_through(EPOCH_PREV, 6).unwrap(), "{i}");
        let t = &rows[i];
        let mut records = vec![LogRecord::TailOf {
            epoch: EPOCH_PREV,
            jseq: t.first,
            last: t.last,
        }];
        records.extend(t.records.iter().cloned());
        meta.apply_segment(seq, 2, &records, &Default::default())
            .unwrap();
        assert!(meta.log_carries_through(EPOCH_PREV, 2).unwrap(), "{i}");
    }
    assert!(!meta.tail_owed(EPOCH_PREV).unwrap());
    assert!(meta.log_carries_through(EPOCH_PREV, 6).unwrap());
    assert!(!meta.log_carries_through(EPOCH_PREV, 7).unwrap());
    assert!(!meta.log_carries_through(EPOCH_PREV + 2, 1).unwrap());
}

/// Rows that their own tenure shipped are in the log by its position alone.
#[test]
fn a_tail_that_its_own_epoch_shipped_is_in_the_log() {
    let meta = Meta::open_in_memory().unwrap();
    let ship = |seq, epoch, through| {
        meta.apply_segment_rows(seq, epoch, through, &[], &[], &[], &Default::default())
            .unwrap();
    };
    ship(1, EPOCH_PREV, 4);
    assert!(meta.log_carries_through(EPOCH_PREV, 4).unwrap());
    assert!(!meta.log_carries_through(EPOCH_PREV, 5).unwrap());
    ship(2, EPOCH_PREV + 1, 1);
    assert!(meta.log_carries_through(EPOCH_PREV, 4).unwrap());
    assert!(!meta.log_carries_through(EPOCH_PREV, 5).unwrap());
}

/// The rows of the predecessor's tail reach this namespace with the re-ship: a
/// backup had them in its tail only, and no segment of its own tenure brings
/// them again. The hook hears of them once they can be read, and of no row that
/// was here already.
#[test]
fn a_reshipped_tail_is_reported_once_it_can_be_read() {
    let meta = std::sync::Arc::new(Meta::open_in_memory().unwrap());
    let here = MutateOp::Create {
        parent: ROOT_INO,
        name: "x".into(),
        ino: ino(7),
        mode: 0o644,
        uid: 0,
        gid: 0,
    };
    execute_mutate(&meta, &here, Some(rid(2, 1))).unwrap();
    let told = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let (hook, store) = (told.clone(), std::sync::Arc::downgrade(&meta));
    meta.set_foreign_apply_hook(Box::new(move |records| {
        for record in records {
            if let LogRecord::Create { ino, .. } = record {
                let readable = store.upgrade().unwrap().getattr(*ino).unwrap().is_some();
                hook.lock().unwrap().push((*ino, readable));
            }
        }
    }));
    let done = tx(
        1,
        2,
        vec![
            create(ROOT_INO, "x", ino(7)),
            LogRecord::Completed { rid: rid(2, 1) },
        ],
    );
    let new = tx(
        3,
        4,
        vec![
            create(ROOT_INO, "y", ino(8)),
            LogRecord::Completed { rid: rid(2, 2) },
        ],
    );
    let report = reship(&meta, &[done, new]).unwrap();
    assert_eq!((report.tail_done, report.tail_applied), (1, 1));
    assert_eq!(*told.lock().unwrap(), vec![(ino(8), true)]);
}

/// Of two tails' rows under one identity only the first is journaled. A second
/// one that says the same is carried with it; one that says something else is a
/// change that goes with the tails, and is kept.
#[test]
fn a_second_copy_that_differs_from_the_one_carried_on_is_kept() {
    for (other, kept) in [("a", 0), ("b", 1)] {
        let meta = Meta::open_in_memory().unwrap();
        let done = |seq| LogRecord::Completed { rid: rid(2, seq) };
        let named = LogRecord::TailOf {
            epoch: EPOCH_PREV,
            jseq: 1,
            last: 2,
        };
        let seq = if other == "a" { 1 } else { 9 };
        let earlier = [tx(1, 2, vec![create(ROOT_INO, "a", ino(1)), done(1)])];
        let later = [tx(
            1,
            3,
            vec![named, create(ROOT_INO, other, ino(1)), done(seq)],
        )];
        let tails = [(EPOCH_PREV, &earlier[..]), (2, &later[..])].map(|(epoch, txs)| {
            meta.backup_append(epoch, txs).unwrap();
            constellation_meta::TailArgs {
                epoch,
                through: txs.iter().map(|t| t.last).max().unwrap(),
                config_version: 3,
                class: None,
            }
        });
        let report = meta.reship_epochs_at_takeover(None, &tails).unwrap();
        assert_eq!((report.tail_applied, report.tail_dedup), (1, 1), "{other}");
        let entries = meta.kept_aside().unwrap();
        assert_eq!(entries.len(), kept, "{other}: {entries:?}");
    }
}
