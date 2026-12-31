//! A backup whose stored role could not be read when it started: the segments that come meanwhile
//! change nothing of what it holds, and the first one after the read works again treats it as if the
//! role had been read at the start.

use super::*;
use constellation_meta::{
    fail_store_reads_after_on_this_thread_for_tests as reads_fail, BackupRole, BackupTx,
};

const EPOCH: Epoch = 1;

/// A change of node 1 under the numbers `first` and `first + 1`: a create and its outcome.
fn change(first: u64, request: u64) -> BackupTx {
    let rid = Rid {
        node: 1,
        incarnation: 1,
        seq: request,
    };
    let made = LogRecord::Create {
        parent: 1,
        name: format!("f{request}"),
        ino: 1000 + request,
        mode: 0o644,
        uid: 0,
        gid: 0,
        time_ns: 1,
    };
    BackupTx {
        first,
        last: first + 1,
        records: vec![made, LogRecord::Completed { rid }],
        origin: (0, 0),
    }
}

/// The next segment of the log arrives: `records` in the numbers up to `through`.
fn arrives(h: &mut Harness, by: NodeId, (epoch, through): (Epoch, u64), records: &[LogRecord]) {
    let from = h.meta.applied_jseq_of(epoch).unwrap() + 1;
    let rows: Vec<u64> = (from..=through).collect();
    let segment = crate::segment::encode(by, epoch, through, &rows, &[], records).unwrap();
    let (now, seq) = (h.clk(), h.meta.applied_seq().unwrap() + 1);
    h.core.clk = now;
    (h.core
        .apply_incoming(now, seq, &segment, &h.meta, &mut Vec::new()))
    .unwrap();
}

/// Node 4 has the changes 3, 5 and 7 (up to number 8) of node 1's epoch as its backup. The log has
/// 1. It starts again; its role is read or not.
fn backup(unread: bool) -> Harness {
    let mut h = Harness::new(4);
    arrives(&mut h, 1, (EPOCH, 2), &change(1, 1).records);
    let role = BackupRole {
        holder: 1,
        epoch: EPOCH,
        config_version: 2,
    };
    h.meta.set_backup_role(role).unwrap();
    let rows = [change(3, 3), change(5, 5), change(7, 7)];
    (h.meta.backup_append_above(EPOCH, &rows, true).unwrap()).expect("stored");
    h.core = Core::new(h.core.cfg.clone());
    // (The seal's two reads pass.)
    if unread {
        reads_fail(2, 1_000);
    }
    h.core.start(h.clk(), &h.meta, &mut Vec::new());
    reads_fail(0, 0);
    assert_eq!(h.core.bk.role, (!unread).then_some(role), "setup");
    assert_eq!(h.core.bk.role_unread, unread, "setup");
    h
}

/// Node 3 took epoch 1 over up to number 6: 3 ships, and 5 is another change there.
fn takeover() -> Vec<LogRecord> {
    let mut records = vec![LogRecord::TailFollowsThrough {
        prev_epoch: EPOCH,
        through: 6,
    }];
    for t in [change(3, 3), change(5, 15)] {
        records.push(LogRecord::TailOf {
            epoch: EPOCH,
            jseq: t.first,
            last: t.last,
        });
        records.extend(t.records);
    }
    records
}

/// The first numbers of the stored tail.
fn tail(h: &Harness) -> Vec<u64> {
    let rows = h.meta.backup_tail(EPOCH).unwrap();
    rows.iter().map(|t| t.first).collect()
}

/// Whom the node backs, its tail, its copy of the epoch, what it kept aside and what runs again.
fn has(h: &Harness) -> impl PartialEq + std::fmt::Debug {
    let requests = |rows: Vec<BackupTx>| rows.into_iter().map(|t| t.records).collect::<Vec<_>>();
    let aside: Vec<_> = (h.meta.kept_aside().unwrap().iter())
        .map(|k| {
            let records = h.meta.kept_aside_records(&k.id).unwrap();
            (k.epoch, k.first, k.last, records)
        })
        .collect();
    let queued: Vec<Rid> = (h.meta.pending_replays().unwrap().iter())
        .map(|s| s.rid)
        .collect();
    let there = [3, 5, 7, 15].map(|r| h.meta.lookup(1, &format!("f{r}")).unwrap().is_some());
    (
        h.core.bk.role,
        tail(h),
        h.meta.member_copy(EPOCH).unwrap().map(|(_, t)| requests(t)),
        (aside, queued, there),
    )
}

/// The role reads again before the takeover's first segment or only before its second one: what
/// the node holds of the old epoch goes where it goes if the role was read at the start.
#[test]
fn a_backup_reads_its_role_again_at_the_next_segment() {
    for misses in [0, 1, 2] {
        let mut found = [false, true].map(|unread| {
            let mut h = backup(unread);
            for n in 0..3 {
                if unread && n < misses {
                    reads_fail(0, 1_000);
                    arrives_unread(&mut h, n);
                    reads_fail(0, 0);
                    assert_eq!(tail(&h), [3, 5, 7], "nothing goes while it is unread");
                    continue;
                }
                segment(&mut h, n);
            }
            h
        });
        let [read, unread] = &mut found;
        println!("misses {misses}: read {:?}", has(read));
        assert_eq!(tail(read), [0; 0], "setup");
        assert!(!read.meta.kept_aside().unwrap().is_empty(), "setup");
        assert_eq!(has(unread), has(read), "misses {misses}");
        assert!(!unread.core.bk.role_unread);
    }
}

/// The `n`-th segment of node 3's tenure.
fn segment(h: &mut Harness, n: u64) {
    match n {
        0 => arrives(h, 3, (2, 7), &takeover()),
        _ => arrives(h, 3, (2, 7 + 2 * n), &change(20 + n, 20 + n).records),
    }
}

/// [`segment`], while the role still does not read.
fn arrives_unread(h: &mut Harness, n: u64) {
    segment(h, n);
    assert!(h.core.bk.role_unread, "setup");
}

/// The role names the holder of the epoch that ended. Who holds the lease now is what the segment
/// says, or a lease read before it.
#[test]
fn a_role_read_late_does_not_name_its_holder_again() {
    let mut h = backup(true);
    h.core.lease.name_holder(3, h.clk().honour);
    let at = h.core.lease.cached_at;
    h.advance(1_000);
    segment(&mut h, 0);
    assert!(!h.core.bk.role_unread);
    assert_eq!(h.core.lease.cached_holder, Some(3));
    assert_eq!(h.core.lease.cached_at, at, "a lease read sent since counts");
}

/// While the role is unread nothing of the stored tail goes: not at a segment that has the rows,
/// nor at one of the next tenure.
#[test]
fn a_backup_that_cannot_read_its_role_keeps_its_tail() {
    let mut h = backup(true);
    reads_fail(0, 1_000);
    arrives(&mut h, 1, (EPOCH, 4), &change(3, 3).records);
    reads_fail(0, 0);
    assert_eq!(tail(&h), [3, 5, 7]);
    reads_fail(0, 1_000);
    segment(&mut h, 0);
    reads_fail(0, 0);
    assert_eq!(tail(&h), [3, 5, 7]);
    assert!(h.core.ack_view().role_unread, "`status` says so");
    segment(&mut h, 1);
    assert!(!h.core.ack_view().role_unread);
}

/// The log has all rows before the role reads: nothing is kept aside or runs again, and the node
/// goes on as the backup that it is.
#[test]
fn rows_that_the_log_has_are_not_kept_when_the_role_reads_late() {
    let mut h = backup(true);
    let all = [change(3, 3), change(5, 5), change(7, 7)];
    let records: Vec<LogRecord> = all.iter().flat_map(|t| t.records.clone()).collect();
    reads_fail(0, 1_000);
    arrives(&mut h, 1, (EPOCH, 8), &records);
    reads_fail(0, 0);
    arrives(&mut h, 1, (EPOCH, 10), &change(9, 9).records);
    let role = h.core.bk.role.map(|r| (r.holder, r.epoch));
    assert_eq!(role, Some((1, EPOCH)));
    assert_eq!(tail(&h), [0; 0], "trimmed by the log");
    segment(&mut h, 0);
    assert!(h.meta.kept_aside().unwrap().is_empty());
    assert!(h.meta.pending_replays().unwrap().is_empty());
    assert!(h.meta.member_copy(EPOCH).unwrap().is_none());
}

/// This node's own claim carries the tail: it stays stored for the claim's gate.
#[test]
fn the_tail_of_an_own_claim_stays_when_the_role_reads_late() {
    let mut h = backup(true);
    let claim = crate::replica::GateFact {
        epoch: 3,
        tail: Some(EPOCH),
    };
    crate::replica::Replica::persist_claim_tail(&h.meta, claim).unwrap();
    segment(&mut h, 0);
    assert!(!h.core.bk.role_unread);
    assert_eq!(tail(&h), [3, 5, 7]);
}
