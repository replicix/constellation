//! A backup never counts a row it did not receive. Rows below a gap may be
//! gone from its tail (shipped, trimmed), so the oldest span it stores is no
//! proof that everything below it was held.

use super::backup_crash::backup_lease;
use super::c1_counted::{holder, reconfigure};
use super::*;
use constellation_meta::BackupTx;

/// The appends and their answers in `out`, by addressee.
fn backup_traffic(out: &[Action]) -> Vec<(NodeId, PeerMsg)> {
    sends(out)
        .into_iter()
        .filter(|(_, m)| matches!(m, PeerMsg::BackupAppend { .. } | PeerMsg::BackupAck { .. }))
        .map(|(to, m)| (to, m.clone()))
        .collect()
}

/// A holder (node 1) and its listed backup (node 2), and maybe a second one
/// (node 4), exchanging real messages.
struct Pair {
    h: Harness,
    b: Harness,
    second: Option<Harness>,
    /// The rids the holder answered to its clients as accepted.
    answered: Vec<Rid>,
    /// The holder's first row: `(last journal seq, records)`, in the log.
    logged: (u64, Vec<LogRecord>),
}

impl Pair {
    /// The backup listed and caught up through the holder's first row, which
    /// has shipped.
    fn new() -> Pair {
        let mut b = Harness::new(2);
        b.core.cfg.takeover_promise_check = false;
        let mut p = Pair {
            h: holder(1),
            b,
            second: None,
            answered: Vec::new(),
            logged: (0, Vec::new()),
        };
        let out = p.submit(1);
        p.exchange(out);
        let out = reconfigure(&mut p.h, vec![2], Ok(()));
        p.exchange(out);
        assert_eq!(p.h.core.lease.backups(), &[2]);
        let txs = p.h.meta.journal_txs_from(1, usize::MAX).unwrap();
        let tip = txs.last().expect("the first row").last;
        assert_eq!(p.b.core.bk.acked, tip, "the backup is caught up");
        p.logged = (tip, txs.into_iter().flat_map(|t| t.records).collect());
        // (The segment's landing itself is not driven.)
        p.h.core.note_shipped(&[tip], tip);
        p
    }

    fn submit(&mut self, seq: u64) -> Vec<Action> {
        let ev = Event::Submit {
            policy: Policy::Client,
            rid: self.h.rid(seq),
            op: self.h.create(&format!("f{seq}")),
            tag: Default::default(),
        };
        let out = self.h.step(ev);
        self.note(&out);
        out
    }

    fn note(&mut self, out: &[Action]) {
        for (rid, reply) in replies(out) {
            if matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. })) {
                self.answered.push(rid);
            }
        }
    }

    /// One append of a client's row, in the holder's hands to deliver or lose.
    fn row(&mut self, seq: u64) -> PeerMsg {
        let out = self.submit(seq);
        assert!(
            !self.answered.contains(&self.h.rid(seq)),
            "row {seq} waits for the backup"
        );
        let mut sent = backup_traffic(&out);
        assert_eq!(sent.len(), 1, "one append for row {seq}: {out:?}");
        sent.remove(0).1
    }

    /// Delivers `msg` to the backup; its answers are returned, not delivered.
    fn give_backup(&mut self, msg: PeerMsg) -> Vec<PeerMsg> {
        let out = self.b.step(Event::Peer { from: 1, msg });
        backup_traffic(&out).into_iter().map(|(_, m)| m).collect()
    }

    /// Delivers everything the two say to each other from `out` (the
    /// holder's) on, until they are quiet.
    fn exchange(&mut self, out: Vec<Action>) {
        let traffic = |from, out: &[Action]| {
            let sent = backup_traffic(out).into_iter();
            sent.map(move |(to, msg)| (from, to, msg))
                .collect::<Vec<_>>()
        };
        let mut queue: std::collections::VecDeque<_> = traffic(1, &out).into();
        for _ in 0..50 {
            let Some((from, to, msg)) = queue.pop_front() else {
                return;
            };
            let ev = Event::Peer { from, msg };
            let out = match (to, self.second.as_mut()) {
                (4, Some(second)) => second.step(ev),
                (2, _) => self.b.step(ev),
                _ => {
                    let out = self.h.step(ev);
                    self.note(&out);
                    out
                }
            };
            queue.extend(traffic(to, &out));
        }
        panic!("the holder and its backup do not settle");
    }

    /// The backup's process restarts over its store. Returns its watch timer.
    fn restart_backup(&mut self) -> TimerId {
        self.b.core = Core::new(self.b.core.cfg.clone());
        let mut out = Vec::new();
        self.b.core.start(self.b.clk(), &self.b.meta, &mut out);
        assert!(self.b.core.bk.role.is_some(), "the role survives");
        timers(&out, TimerKind::BackupWatch)[0]
    }

    /// The holder is gone: the backup seals its epoch, takes the lease over
    /// and runs its gate to the end over a log that carries the first row.
    fn fail_over(&mut self, watch: TimerId) {
        self.b.advance(5_000);
        let theirs = backup_lease(1, 1, self.b.now.0 - 1, vec![2]);
        let segment = crate::segment::encode(
            1,
            1,
            self.logged.0,
            &(1..=self.logged.0).collect::<Vec<_>>(),
            &[],
            &self.logged.1,
        )
        .unwrap();
        let mut out = self.b.step(Event::Timer { id: watch });
        for _ in 0..80 {
            if self.b.core.lease.held.is_some() && self.b.core.lease.gate.is_none() {
                return;
            }
            self.b.settle(&mut out);
            if let Some(op) = out.iter().find_map(|a| match a {
                Action::UploadDirtyChunks { op, .. } => Some(*op),
                _ => None,
            }) {
                out = self.b.step(Event::UploadsDone {
                    op,
                    result: UploadResult::Done { held: 0 },
                });
                continue;
            }
            let Some((op, req)) = s3_ops(&out)
                .into_iter()
                .rfind(|(_, r)| !matches!(r, S3Op::HeartbeatRead))
                .map(|(op, r)| (op, r.clone()))
            else {
                panic!("the takeover stopped: {out:?}");
            };
            let result = match req {
                S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((theirs.clone(), tag())))),
                S3Op::LeaseSwap { .. } => S3Result::LeasePut(Ok(tag())),
                S3Op::SegmentPut { .. } => S3Result::SegmentPut(Ok(())),
                S3Op::SegmentRun { from: 1, .. } => {
                    S3Result::SegmentRun(Ok(vec![(1, segment.clone())]))
                }
                S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
                S3Op::InboxDrain { .. } => S3Result::InboxDrain(Ok(Vec::new())),
                S3Op::InboxLastN { .. } => S3Result::InboxLastN(Ok(None)),
                S3Op::HeartbeatPut { .. } => S3Result::HeartbeatPut(Ok(())),
                other => panic!("unexpected S3 request {other:?}"),
            };
            out = self.b.step(Event::S3 { op, result });
        }
        panic!("the takeover did not settle");
    }
}

/// The append of row 2 is lost, row 3's arrives ahead of the gap and its
/// answer is lost with the backup's process; row 4's, sent before the holder
/// noticed anything, reaches the restarted backup. Whatever the holder then
/// answered to a client is there after it dies. Fails on the parent: the
/// restarted backup counted its hold from row 3, the oldest row it still
/// stored, and answered through row 4; the holder told row 2's client that
/// its create was accepted, and the successor never had it.
#[test]
fn an_answered_op_survives_a_lost_append_a_backup_restart_and_a_failover() {
    let mut p = Pair::new();
    let lost = p.row(2);
    let ahead = p.row(3);
    let next = p.row(4);
    let _lost_answer = p.give_backup(ahead.clone());
    let watch = p.restart_backup();
    let answers = p.give_backup(next);
    for msg in answers {
        let out = p.h.step(Event::Peer { from: 2, msg });
        p.note(&out);
        p.exchange(out);
    }
    // The transport gives the two up; the holder sends again from the
    // backup's hold.
    for msg in [lost, ahead] {
        let PeerMsg::BackupAppend { req, .. } = msg else {
            panic!("an append: {msg:?}");
        };
        let out = p.h.step(Event::PeerFailed {
            req,
            to: 2,
            outage: false,
        });
        p.note(&out);
        p.exchange(out);
    }
    assert!(
        p.answered.contains(&p.h.rid(2)),
        "premise: row 2's client was answered: {:?}",
        p.answered
    );
    p.fail_over(watch);
    for seq in 1..=4 {
        if p.answered.contains(&p.h.rid(seq)) {
            assert!(
                p.b.meta
                    .lookup(ROOT_INO, &format!("f{seq}"))
                    .unwrap()
                    .is_some(),
                "row {seq} was answered as accepted and is gone after the failover"
            );
        }
    }
}

fn row(seq: u64) -> BackupTx {
    BackupTx {
        first: seq,
        last: seq,
        records: vec![LogRecord::Completed {
            rid: Rid {
                node: 1,
                incarnation: 1,
                seq,
            },
        }],
        origin: (0, 0),
    }
}

/// Node 1's append of `rows` from `from`, which says it shipped `through`;
/// the hold the backup answers.
fn append(b: &mut Harness, from: u64, rows: &[u64], through: u64) -> u64 {
    let out = b.step(Event::Peer {
        from: 1,
        msg: PeerMsg::BackupAppend {
            req: OpId(1),
            epoch: 1,
            holder: 1,
            config_version: 2,
            candidacy: 1,
            from,
            txs: rows.iter().map(|r| row(*r)).collect(),
            through,
            sent_ms: 0,
            expires_ms: 0,
            clock: 0,
        },
    });
    sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::BackupAck {
                acked,
                sealed: false,
                ..
            } => Some(*acked),
            _ => None,
        })
        .expect("an answer")
}

fn restart(b: &mut Harness) {
    b.core = Core::new(b.core.cfg.clone());
    let mut out = Vec::new();
    b.core.start(b.clk(), &b.meta, &mut out);
}

/// What a claimant's seal of epoch 1 is answered: the rows and `through`.
fn seal(b: &mut Harness) -> Option<(Vec<u64>, u64)> {
    seal_as(b, false)
}

fn seal_as(b: &mut Harness, kept: bool) -> Option<(Vec<u64>, u64)> {
    let out = b.step(Event::Peer {
        from: 3,
        msg: PeerMsg::SealTail {
            req: OpId(40),
            epoch: 1,
            config_version: 2,
            from: 0,
            key: lease_of(1, 1, 0).renewal_key(),
            kept,
            tenure: if kept { (1, 1) } else { (0, 0) },
            closed_hold: false,
        },
    });
    sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::SealedTail { txs, through, .. } => {
            Some((txs.iter().map(|t| t.first).collect(), *through))
        }
        _ => None,
    })
}

fn stored(b: &Harness) -> Vec<u64> {
    let tail = b.meta.backup_tail(1).unwrap();
    tail.iter().map(|t| t.first).collect()
}

/// The backup tails to the head of the log, which holds `segments` (each the
/// `through` of a segment of epoch 1) from its cursor on.
fn tail_to_head(b: &mut Harness, segments: &[u64]) {
    let mut out = Vec::new();
    b.core.enqueue_job(
        b.clk(),
        super::super::jobs::JobReq::TailToHead { control: OpId(77) },
        &b.meta,
        &mut out,
    );
    let mut segments = Some(segments);
    for _ in 0..10 {
        let Some((op, req)) = s3_ops(&out).first().map(|(op, r)| (*op, (*r).clone())) else {
            assert!(segments.is_none(), "the log was read");
            return;
        };
        let result = match req {
            S3Op::SegmentRun { from, .. } => S3Result::SegmentRun(Ok(segments
                .take()
                .unwrap_or_default()
                .iter()
                .zip(from..)
                .map(|(through, seq)| {
                    let payload = crate::segment::encode(1, 1, *through, &[], &[], &[]);
                    (seq, payload.unwrap())
                })
                .collect())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected S3 request {other:?}"),
        };
        out = b.step(Event::S3 { op, result });
    }
    panic!("the tail did not reach the head");
}

/// Rows 1 and 2 held, shipped and trimmed; row 3 lost; row 4 ahead of the
/// gap.
fn ahead_of_a_gap() -> Harness {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    assert_eq!(append(&mut b, 3, &[], 2), 2);
    assert_eq!(append(&mut b, 4, &[4], 2), 2);
    b
}

/// A restart does not turn a row received ahead of a gap into a hold across
/// it. Fails on the parent: 4.
#[test]
fn a_restarted_backup_does_not_acknowledge_across_a_trimmed_gap() {
    let mut b = ahead_of_a_gap();
    restart(&mut b);
    assert_eq!(append(&mut b, 5, &[], 2), 2, "row 3 was never received");
    assert_eq!(append(&mut b, 5, &[5], 2), 2);
}

/// A seal answers what is held, not what waits for a gap to close. Fails on
/// the parent: row 4, through 4, with no word of row 3.
#[test]
fn a_seal_does_not_answer_a_row_that_waits_for_a_gap() {
    let mut b = ahead_of_a_gap();
    assert_eq!(seal(&mut b), Some((vec![], 0)));
    // The same with a row held below the gap.
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    assert_eq!(append(&mut b, 4, &[4], 0), 2);
    assert_eq!(seal(&mut b), Some((vec![1, 2], 2)));
    // A claimant of a kept union asks for the same.
    assert_eq!(seal_as(&mut ahead_of_a_gap(), true), Some((vec![], 0)));
}

/// Nor does the member copy a backup keeps of an ended tenure. Fails on the
/// parent: the copy has row 4.
#[test]
fn a_kept_tail_has_no_row_that_waits_for_a_gap() {
    let mut b = ahead_of_a_gap();
    let role = b.core.bk.role.expect("a backup");
    assert!(b.core.keep_tail_as_member_copy(role, &b.meta));
    assert!(b.meta.member_copy_rows(1).unwrap().is_none());
}

/// The gap closes, by the lost row or by the holder's word that it shipped:
/// what waited is held, in the store too.
#[test]
fn a_waiting_row_is_stored_when_its_gap_closes() {
    let mut b = ahead_of_a_gap();
    assert_eq!(append(&mut b, 6, &[6], 2), 2);
    assert_eq!(stored(&b), [] as [u64; 0]);
    assert_eq!(append(&mut b, 3, &[3], 2), 4, "row 5 is missing");
    assert_eq!(stored(&b), [3, 4]);
    assert_eq!(append(&mut b, 5, &[5], 2), 6);
    assert_eq!(stored(&b), [3, 4, 5, 6]);
    assert!(b.core.bk.held.is_empty());
    restart(&mut b);
    assert_eq!(append(&mut b, 7, &[], 2), 6);

    let mut b = ahead_of_a_gap();
    assert_eq!(append(&mut b, 4, &[], 3), 4, "row 3 shipped");
    assert_eq!(stored(&b), [4]);
}

/// A batch that starts past rows the holder shipped leaves no gap in the
/// store: they go first. Where they could not (a store error), the batch is
/// not stored over the gap, and the holder is answered short.
#[test]
fn a_batch_past_shipped_rows_leaves_no_gap_in_the_store() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    assert_eq!(append(&mut b, 5, &[5], 4), 5);
    assert_eq!(stored(&b), [5]);

    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    // (As a failed trim leaves it: the store has no write to fail here.)
    b.core.bk.acked = 4;
    b.core.store_append(1, vec![row(5)], &b.meta);
    assert_eq!(b.core.bk.acked, 4);
    assert_eq!(stored(&b), [1, 2]);
}

/// A tail a claim adopts is its source's word, whatever this node knew of its
/// own before.
#[test]
fn an_adopted_tail_counts_whatever_the_role_before_it_was() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    b.core.bk.hold = crate::core::backup::HoldProof::Gap;
    b.core.adopt_hold(1, &b.meta);
    assert_eq!(b.core.gate_hold(1, &b.meta), 2);
    assert_eq!(seal(&mut b), Some((vec![1, 2], 2)));
    b.core.drop_ended_tail(&b.meta);
    assert_eq!(stored(&b), [] as [u64; 0]);

    // The role ends before anything asked for the hold: the tail goes, it
    // has no gap to keep rows for.
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    b.core.bk.hold = crate::core::backup::HoldProof::Gap;
    b.core.adopt_hold(1, &b.meta);
    b.core.drop_ended_tail(&b.meta);
    assert_eq!(stored(&b), [] as [u64; 0]);
}

/// An append that arrives after a later one, when the rows in between have
/// shipped: its rows are in the log and no longer stored, and stored again
/// they would put a gap below the rows the later one brought.
#[test]
fn a_late_append_of_shipped_rows_leaves_no_gap_in_the_store() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4, 5, 6, 7, 8], 0), 8);
    assert_eq!(append(&mut b, 13, &[13, 14, 15], 12), 15);
    assert_eq!(append(&mut b, 9, &[9, 10], 5), 15);
    assert_eq!(seal(&mut b), Some((vec![13, 14, 15], 15)));
    assert_eq!(stored(&b), [13, 14, 15]);

    // The log's own segment says it as well as the holder.
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    assert_eq!(append(&mut b, 5, &[5], 0), 2);
    b.core.backup_note_segment(1, 4, &[], &b.meta);
    assert_eq!(append(&mut b, 3, &[3], 0), 5);
    assert_eq!(stored(&b), [5]);
}

/// A segment that carries a row ahead of a deferred one says that the log
/// carries the epoch through the row below the deferred one, no further: a
/// late append of the deferred row is stored and acknowledged, before and
/// after a restart.
#[test]
fn a_late_append_of_a_deferred_row_is_stored() {
    let shipped_ahead = || {
        let mut b = Harness::new(2);
        assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
        assert_eq!(append(&mut b, 4, &[4], 0), 2);
        let segment = crate::segment::encode(1, 1, 2, &[1, 2, 4], &[], &[]).unwrap();
        let now = b.clk();
        b.core
            .apply_incoming(now, 1, &segment, &b.meta, &mut Vec::new())
            .unwrap();
        assert_eq!(b.core.bk.logged, 2);
        b
    };
    let mut b = shipped_ahead();
    assert_eq!(append(&mut b, 3, &[3], 0), 4);
    assert_eq!(seal(&mut b), Some((vec![3, 4], 4)));

    let mut b = shipped_ahead();
    restart(&mut b);
    assert_eq!(b.core.bk.logged, 2);
    assert_eq!(append(&mut b, 3, &[3], 0), 3);
    assert_eq!(stored(&b), [3]);
}

/// A waiting hole over several rows, the first of which have shipped since,
/// is stored: what it brings begins below the gap's end.
#[test]
fn a_waiting_span_that_shipped_in_part_is_stored() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    let span = constellation_meta::BackupTx {
        first: 4,
        records: Vec::new(),
        ..row(7)
    };
    b.core.store_append(1, vec![span], &b.meta);
    assert_eq!(b.core.bk.acked, 2);
    assert_eq!(append(&mut b, 8, &[8], 5), 8);
    assert_eq!(stored(&b), [4, 8]);
}

/// The same after a restart, when this node does not know yet what shipped:
/// nothing is stored below a tail that is not shown to follow it.
#[test]
fn a_late_append_after_a_restart_leaves_no_gap_in_the_store() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4, 5, 6, 7, 8], 0), 8);
    assert_eq!(append(&mut b, 13, &[13, 14, 15], 12), 15);
    crate::replica::Replica::apply_segment(&b.meta, 1, 1, 8, &[], &[], &[]).unwrap();
    restart(&mut b);
    assert_eq!(append(&mut b, 9, &[9, 10], 5), 8);
    assert_eq!(stored(&b), [13, 14, 15]);
    assert_eq!(seal(&mut b), None, "not shown yet to continue the log");

    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4, 5, 6, 7, 8], 0), 8);
    assert_eq!(append(&mut b, 13, &[13, 14, 15], 12), 15);
    crate::replica::Replica::apply_segment(&b.meta, 1, 1, 8, &[], &[], &[]).unwrap();
    restart(&mut b);
    assert_eq!(append(&mut b, 9, &[9, 10], 5), 8);
    assert_eq!(append(&mut b, 16, &[16], 12), 16);
    assert_eq!(seal(&mut b), Some((vec![13, 14, 15, 16], 16)));
}

/// A claim that would carry the tail of this node's role ends while the store
/// cannot say how far it reaches: its marker would drop the rows past that.
#[test]
fn a_claim_ends_while_the_tail_it_carries_cannot_be_read() {
    use constellation_meta::fail_reads_on_this_thread_for_tests;
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4], 0), 4);
    assert_eq!(append(&mut b, 5, &[], 2), 4);
    restart(&mut b);
    crate::replica::Replica::apply_segment(&b.meta, 1, 1, 2, &[], &[], &[]).unwrap();
    let prev = lease_of(1, 1, 0);
    fail_reads_on_this_thread_for_tests("applied position", 0, 1);
    assert!(!b.core.prepare_tail_for_claim(&prev, &b.meta));
    assert!(b.core.prepare_tail_for_claim(&prev, &b.meta));
    assert_eq!(b.core.gate_hold(1, &b.meta), 4);
}

/// A role that ended over a tail with a gap does not come back with the rows
/// kept above it, and these do not stand in the way of a later claim's tail.
#[test]
fn a_role_that_ended_over_a_gap_stays_ended() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
    assert_eq!(append(&mut b, 3, &[], 2), 2);
    b.meta.backup_append(1, &[row(4), row(5)]).unwrap();
    restart(&mut b);
    tail_to_head(&mut b, &[2]);
    assert_eq!(b.core.stats.backup_tail_gaps, 1);
    b.core.drop_ended_tail(&b.meta);
    assert_eq!(stored(&b), [4, 5], "kept");
    restart(&mut b);
    assert!(b.core.bk.role.is_none(), "the role ended");
    crate::replica::Replica::apply_segment(&b.meta, 2, 1, 9, &[], &[], &[]).unwrap();
    assert!(b
        .core
        .adopt_tail("fetched", 1, &[row(10), row(11)], &b.meta));
    assert_eq!(stored(&b), [10, 11]);
}

/// What waits is bounded by what a holder has in flight; the highest rows go
/// first, and are sent again.
#[test]
fn the_rows_that_wait_for_a_gap_are_bounded() {
    let mut b = Harness::new(2);
    b.core.cfg.backup_batch_rows = 2;
    b.core.cfg.backup_max_inflight = 2;
    assert_eq!(append(&mut b, 1, &[1], 0), 1);
    for from in [9, 7, 5, 3] {
        assert_eq!(append(&mut b, from, &[from, from + 1], 0), 1);
    }
    let waiting: Vec<u64> = b.core.bk.held.keys().copied().collect();
    assert_eq!(waiting, [3, 4, 5, 6]);
}

/// A restarted backup whose rows below its tail were trimmed on the holder's
/// word, over a log it has not applied that far. Its tail is whole: a seal is
/// not answered short (rows 3 and 4 were acknowledged), but not at all until
/// the log shows it; an append says it at once.
#[test]
fn a_restarted_backup_answers_for_its_tail_once_the_log_reaches_it() {
    let lagging = || {
        let mut b = Harness::new(2);
        assert_eq!(append(&mut b, 1, &[1, 2, 3, 4], 0), 4);
        assert_eq!(append(&mut b, 5, &[], 2), 4);
        assert_eq!(stored(&b), [3, 4]);
        restart(&mut b);
        b
    };
    let mut b = lagging();
    assert_eq!(seal(&mut b), None, "not shown yet to continue the log");
    assert_eq!(seal_as(&mut lagging(), true), None);
    let role = b.core.bk.role.expect("a backup");
    assert!(
        !b.core.keep_tail_as_member_copy(role, &b.meta),
        "tried again later"
    );
    assert!(b.core.stats.backup_hold_unproven >= 2);
    tail_to_head(&mut b, &[2]);
    assert_eq!(seal(&mut b), Some((vec![3, 4], 4)));
    assert_eq!(b.core.stats.backup_tail_gaps, 0);

    let mut b = lagging();
    assert_eq!(append(&mut b, 5, &[5], 2), 5);
    assert_eq!(stored(&b), [3, 4, 5]);
}

/// A log position that cannot be read shows neither that the tail continues
/// the log nor that it has a gap: taken for zero, a node at the log's head
/// would give up rows it acknowledged.
#[test]
fn an_unreadable_log_position_shows_no_gap() {
    use crate::core::backup::HoldProof;
    use constellation_meta::{armed_read_faults_for_tests, fail_reads_on_this_thread_for_tests};
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4], 0), 4);
    assert_eq!(append(&mut b, 5, &[], 2), 4);
    restart(&mut b);
    crate::replica::Replica::apply_segment(&b.meta, 1, 1, 2, &[], &[], &[]).unwrap();
    fail_reads_on_this_thread_for_tests("applied position", 0, 1);
    b.core.hold_at_head(&b.meta);
    assert_eq!(armed_read_faults_for_tests("applied position"), 0);
    assert_eq!(b.core.bk.hold, HoldProof::Unproven);
    assert_eq!(b.core.stats.backup_tail_gaps, 0);
    b.core.hold_at_head(&b.meta);
    assert_eq!(b.core.bk.hold, HoldProof::Joined);
    assert_eq!(seal(&mut b), Some((vec![3, 4], 4)));
}

/// A store written before appends were kept contiguous: rows 4 and 5 above a
/// row that never arrived. They are never counted, and kept; the log read to
/// its head shows the gap, and the missing row closes it.
#[test]
fn a_stored_gap_is_not_counted_and_the_rows_above_it_are_kept() {
    let old_store = || {
        let mut b = Harness::new(2);
        assert_eq!(append(&mut b, 1, &[1, 2], 0), 2);
        assert_eq!(append(&mut b, 3, &[], 2), 2);
        b.meta.backup_append(1, &[row(4), row(5)]).unwrap();
        restart(&mut b);
        b
    };
    let mut b = old_store();
    assert_eq!(append(&mut b, 6, &[], 2), 2);
    assert_eq!(b.core.stats.backup_tail_gaps, 0, "an append shows no gap");
    tail_to_head(&mut b, &[2]);
    assert_eq!(b.core.stats.backup_tail_gaps, 1);
    assert_eq!(append(&mut b, 6, &[], 2), 2);
    assert_eq!(append(&mut b, 3, &[3], 2), 5, "row 3 closes the gap");
    assert_eq!(stored(&b), [3, 4, 5]);
    assert_eq!(append(&mut b, 6, &[6], 2), 6);

    let mut b = old_store();
    tail_to_head(&mut b, &[2]);
    assert_eq!(seal(&mut b), Some((vec![], 2)));
    assert_eq!(b.core.stats.backup_gap_answers, 1);
    let through = b.core.gate_hold(1, &b.meta);
    assert_eq!(through, 2, "a claim's gate re-ships none of them");
    // A later tenure's segment does not make the gap forgotten.
    crate::replica::Replica::apply_segment(&b.meta, 2, 2, 0, &[], &[], &[]).unwrap();
    let role = b.core.bk.role.expect("a backup");
    assert!(b.core.keep_tail_as_member_copy(role, &b.meta));
    b.core.drop_ended_tail(&b.meta);
    assert!(b.meta.member_copy_rows(1).unwrap().is_none());
    assert_eq!(stored(&b), [4, 5], "kept");

    // A log with nothing new is read to its head as well.
    let mut b = old_store();
    tail_to_head(&mut b, &[]);
    assert_eq!(b.core.stats.backup_tail_gaps, 1);
    assert_eq!(seal(&mut b), Some((vec![], 0)));
}

/// A log past the epoch says nothing of where the epoch ended: a restarted
/// node's tail counts as it was stored (read as a gap, acknowledged rows
/// would be dropped).
#[test]
fn a_tail_of_an_epoch_the_log_is_past_counts_as_stored() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4], 0), 4);
    assert_eq!(append(&mut b, 5, &[], 2), 4);
    crate::replica::Replica::apply_segment(&b.meta, 1, 2, 0, &[], &[], &[]).unwrap();
    restart(&mut b);
    b.core.hold_at_head(&b.meta);
    let role = b.core.bk.role.expect("a backup");
    assert!(b.core.keep_tail_as_member_copy(role, &b.meta));
    let copy = b.meta.member_copy_rows(1).unwrap().expect("a copy").1;
    let rows: Vec<u64> = copy.iter().map(|r| r.tx.first).collect();
    assert_eq!(rows, [3, 4]);
    assert_eq!(b.core.stats.backup_tail_gaps, 0);
}

/// A hold's member that lost its cursor (a restart) acknowledges a batch only
/// if every row below it is in the log or held. Row `b` is deferred on the
/// owner and never reached the member; `c` shipped ahead of it; the batch
/// with `d` follows `c`. Fails on the parent: the member looked at `c` alone
/// and acknowledged through `d`, and the owner counts `b` as held.
#[test]
fn a_member_without_a_cursor_does_not_acknowledge_over_a_deferred_row() {
    let (mut owner, mut sub, req) = stream_pair();
    submit_create(&mut owner, 1, "a");
    let (p1, through) = holder_ship(&mut owner, 1, 100);
    sub.step(Event::Peer {
        from: 1,
        msg: segment_frame(req, 1, 1, p1),
    });
    for (seq, name) in [(2, "b"), (3, "c"), (4, "d")] {
        submit_create(&mut owner, seq, name);
    }
    let txs = crate::replica::Replica::journal_txs_from(&owner.meta, through + 1, 100);
    let [b, c, d] = &txs[..] else {
        panic!("three rows: {txs:?}");
    };
    let rows: Vec<u64> = (c.first..=c.last).collect();
    let ahead = crate::segment::encode(1, 1, through, &rows, &[], &c.records).unwrap();
    sub.step(Event::Peer {
        from: 1,
        msg: segment_frame(req, 2, 2, ahead),
    });
    assert!(crate::replica::Replica::row_in_log(&sub.meta, 1, c.last));
    assert!(!crate::replica::Replica::row_in_log(&sub.meta, 1, b.last));
    sub.core.ship.max_epoch = 1;
    sub.in_epoch("1-1");
    let mut deliver = |txs: Vec<BackupTx>| -> Vec<u64> {
        sub.core.bk.ahead_next = None;
        let out = sub.step(Event::Peer {
            from: 1,
            msg: PeerMsg::StreamAhead {
                epoch: 1,
                base: 2,
                txs,
                committed: true,
            },
        });
        sends(&out)
            .into_iter()
            .filter_map(|(_, m)| match m {
                PeerMsg::StreamAheadAck { through, .. } => Some(*through),
                _ => None,
            })
            .collect()
    };
    assert_eq!(deliver(vec![d.clone()]), [] as [u64; 0]);
    // Sent again from what the member acknowledged: all of it is held.
    assert_eq!(deliver(txs.clone()), [d.last]);
}

/// How the store takes a segment's PUT.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Put {
    Stored,
    /// The PUT fails, and the store has the object some time later.
    FailedThenStored,
    /// No answer yet.
    Pending,
}

/// The lease object and the log, as the nodes of a test see them.
struct Bucket {
    lease: Lease,
    log: Vec<(u64, Vec<u8>)>,
    late: Vec<(u64, Vec<u8>)>,
}

impl Bucket {
    /// Answers all that `n` asks of the store, from `out` on, until it is quiet; `put` says
    /// what becomes of a segment. What else it sent is returned.
    fn serve(
        &mut self,
        n: &mut Harness,
        mut out: Vec<Action>,
        put: impl Fn(&crate::segment::Segment) -> Put,
    ) -> Vec<Action> {
        let mut rest = Vec::new();
        for _ in 0..200 {
            n.settle(&mut out);
            if out.is_empty() {
                return rest;
            }
            let mut next = Vec::new();
            for a in &out {
                match a {
                    Action::UploadDirtyChunks { op, .. } => {
                        next.extend(n.step(Event::UploadsDone {
                            op: *op,
                            result: UploadResult::Done { held: 0 },
                        }))
                    }
                    Action::Publish { op, .. } => {
                        // A file is read meanwhile.
                        let at = constellation_fs_core::types::now_ns();
                        MetaStore::queue_atime(&n.meta, &[(ROOT_INO, at, at)]).unwrap();
                        next.extend(n.step(Event::PublishDone { op: *op, ok: true }));
                    }
                    Action::RefreshRoster => {
                        n.advance(1);
                        let issued = n.clk().wait;
                        next.extend(n.step(roster_ev(vec![1, 2, 3, 4], issued)));
                    }
                    _ => {}
                }
            }
            for (op, req) in s3_ops(&out) {
                let result = match req {
                    S3Op::LeaseCreate { lease } | S3Op::LeaseSwap { lease, .. } => {
                        self.lease = lease.clone();
                        S3Result::LeasePut(Ok(tag()))
                    }
                    S3Op::SegmentRun { from, .. } => {
                        let run = (*from..).map_while(|s| {
                            let found = self.log.iter().find(|(have, _)| *have == s);
                            found.cloned()
                        });
                        S3Result::SegmentRun(Ok(run.collect()))
                    }
                    S3Op::SegmentPut { seq, payload } => {
                        let object = (*seq, payload.to_vec());
                        if self.log.iter().any(|(have, _)| have == seq) {
                            S3Result::SegmentPut(Err(CasFailure::Conflict))
                        } else {
                            let how = put(&crate::segment::decode(payload).unwrap());
                            match how {
                                Put::Stored => self.log.push(object),
                                Put::FailedThenStored => self.late.push(object),
                                Put::Pending => continue,
                            }
                            S3Result::SegmentPut(match how {
                                Put::Stored => Ok(()),
                                _ => Err(CasFailure::Failed("timed out".into())),
                            })
                        }
                    }
                    _ => answer_from_bucket(req, &self.lease, &mut None),
                };
                next.extend(n.step(Event::S3 { op, result }));
            }
            rest.append(&mut out);
            out = next;
        }
        panic!("node {} does not settle", n.core.node_id());
    }
}

/// Node 1 releases its lease; the PUT of the last segment, with access times only, fails, and
/// the store has it later all the same. Node 1 takes the lease again, and meets the segment
/// when it ships: it says how far the tenure before had shipped, and the log has nothing of
/// the new one. Node 2, its backup, starts again. Node 1 dies before its next segment lands.
/// Node 2 has all that was answered: its claim takes it over, whether node 1 is gone or back
/// with a new disk, and it hands it to node 3, if that claims; also after it has read the log to its head. A second backup (node 4) that did
/// not start again changes nothing.
#[test]
fn a_late_segment_of_the_tenure_before_does_not_trim_the_new_tenures_stream() {
    let mut wrong = Vec::new();
    for (claimant, new_disk, second, restarts, reads) in [
        (3, false, false, true, false),
        (2, false, false, true, false),
        (2, true, false, true, false),
        (2, false, true, true, false),
        (3, false, true, true, false),
        (3, false, false, false, false),
        (3, false, false, true, true),
        (2, false, false, true, true),
        (2, true, false, true, true),
        (2, false, true, true, true),
        (3, false, true, true, true),
    ] {
        let mut h = Harness::new(1);
        h.hold(1, None);
        let mut s3 = Bucket {
            lease: h.core.lease.held.as_ref().unwrap().0.clone(),
            log: Vec::new(),
            late: Vec::new(),
        };
        for i in 101..=103 {
            let create = h.create(&format!("f{i}"));
            constellation_meta::execute_mutate(&h.meta, &create, Some(h.rid(i))).unwrap();
        }
        let tip = h.meta.journal_tip().unwrap();
        let control = |op, req| Event::Control { op: OpId(op), req };
        let out = h.step(control(700, Control::Flush));
        s3.serve(&mut h, out, |s| {
            let atime = |r: &LogRecord| matches!(r, LogRecord::Atime { .. });
            if s.records.iter().all(atime) {
                Put::FailedThenStored
            } else {
                Put::Stored
            }
        });
        assert!(s3.lease.released && h.core.lease.held.is_none());
        assert_eq!((s3.log.len(), s3.late.len()), (1, 1));

        // Taken again, past the pause after a release. Then the late segment is there.
        h.advance(10_000);
        let out = h.step(control(701, Control::Acquire));
        s3.serve(&mut h, out, |_| Put::Stored);
        assert_eq!(h.core.lease.held.as_ref().expect("holds").0.epoch, 2);
        assert_eq!(
            s3.log.len(),
            1,
            "a claim of a released lease ships no marker"
        );
        s3.log.append(&mut s3.late);

        // Node 2 is listed.
        h.core.lease.held.as_mut().unwrap().0.singleton = false;
        h.core.ack.candidate = Some(2);
        h.core.ack.peers = std::mem::take(&mut holder(1).core.ack.peers);
        let wait = h.clk().wait;
        let peer = h.core.ack.peers.get_mut(&2).unwrap();
        (peer.alive_at, peer.short_since, peer.last_progress) = (wait, wait, wait);
        let peer = peer.clone();
        let backups = if second { vec![2, 4] } else { vec![2] };
        for n in &backups {
            h.core.ack.peers.insert(*n, peer.clone());
        }
        let mut b = Harness::new(2);
        b.core.cfg.takeover_promise_check = false;
        // (As a mount runs: a claim collects the kept rows first.)
        b.core.cfg.kept_fetch_skipped = false;
        let second = second.then(|| {
            let mut n = Harness::new(4);
            n.core.cfg.takeover_promise_check = false;
            n.core.cfg.kept_fetch_skipped = false;
            n
        });
        let mut p = Pair {
            h,
            b,
            second,
            answered: Vec::new(),
            logged: (tip, Vec::new()),
        };
        let out = reconfigure(&mut p.h, backups, Ok(()));
        p.exchange(out);
        s3.lease = p.h.core.lease.held.as_ref().unwrap().0.clone();
        let out = p.submit(1);
        p.exchange(out);
        // It ships: the first PUT meets the late segment, the next one gets no answer.
        let out = p.h.step(control(702, Control::PublishNow));
        let mut rest = s3.serve(&mut p.h, out, |_| Put::Pending);
        for id in timers(&rest, TimerKind::Poll) {
            let out = p.h.step(Event::Timer { id });
            rest.extend(s3.serve(&mut p.h, out, |_| Put::Pending));
        }
        p.note(&rest);
        p.exchange(rest);
        let out = p.submit(2);
        p.exchange(out);
        for i in [1, 2] {
            assert!(p.answered.contains(&p.h.rid(i)), "f{i} is answered");
        }
        assert_eq!(
            p.h.core.ack.shipped_through, tip,
            "the late segment was read"
        );
        assert_eq!(s3.log.len(), 2, "nothing of the new tenure is in the log");

        let watch = restarts.then(|| p.restart_backup());
        if reads {
            // It reads the log to its head before node 1 is missed.
            let out = p.b.step(control(704, Control::TailToHead));
            let rest = s3.serve(&mut p.b, out, |_| Put::Stored);
            for id in timers(&rest, TimerKind::Poll) {
                let out = p.b.step(Event::Timer { id });
                s3.serve(&mut p.b, out, |_| Put::Stored);
            }
        }
        let hold = p.b.core.bk.hold;
        let mut c = Harness::new(3);
        c.core.cfg = Config {
            node_id: 3,
            ..p.b.core.cfg.clone()
        };
        c.now = p.b.now;
        c.watch(&s3.lease);
        c.advance(20_000);
        p.b.advance(20_000);
        if let Some(n) = p.second.as_mut() {
            n.now = p.b.now;
        }
        s3.lease.expires_unix_ms = p.b.now.0 - 1;
        let mut one = Harness::new(1);
        let (c, mut out, mut others) = if claimant == 2 {
            let out = p.b.step(Event::Timer {
                id: watch.expect("it started again"),
            });
            (&mut p.b, out, vec![&mut one, &mut c])
        } else {
            let out = c.step(control(703, Control::Acquire));
            (&mut c, out, vec![&mut one, &mut p.b])
        };
        others.extend(p.second.as_mut());
        for _ in 0..60 {
            let rest = s3.serve(c, out, |_| Put::Stored);
            let lease = &c.core.lease;
            if lease.held.is_some() && lease.gate.is_none() {
                break;
            }
            c.advance(500);
            out = c.step(control(703, Control::Acquire));
            for (to, msg) in sends(&rest) {
                let PeerMsg::SealTail { req, .. } = msg else {
                    continue;
                };
                if to == 1 && !new_disk {
                    let (req, outage) = (*req, true);
                    out.extend(c.step(Event::PeerFailed { req, to, outage }));
                    continue;
                }
                let Some(other) = others.iter_mut().find(|o| o.core.node_id() == to) else {
                    continue;
                };
                let (from, msg) = (claimant, msg.clone());
                for (_, msg) in sends(&other.step(Event::Peer { from, msg })) {
                    let msg = msg.clone();
                    out.extend(c.step(Event::Peer { from: to, msg }));
                }
            }
            c.advance(c.core.cfg.backup_takeover_ms);
            for id in timers(&rest, TimerKind::JobRequestTimeout) {
                out.extend(c.step(Event::Timer { id }));
            }
        }
        let held = c.core.lease.held.is_some();
        // (Its gate takes them into its journal, for its next segment.)
        let there = ["f1", "f2"].map(|f| c.meta.lookup(ROOT_INO, f).unwrap().is_some());
        if (held, there) != (true, [true, true]) {
            wrong.push(format!(
                "node {claimant} claims, new disk {new_disk}, node 2 started again {restarts} and \
                 read the log {reads} ({hold:?}), lists {:?}: holds {held}, f1 and f2 {there:?}, \
                 waits for {:?}",
                s3.lease.backups,
                c.core.bk.group_wait.as_ref().map(|w| w.advice())
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
