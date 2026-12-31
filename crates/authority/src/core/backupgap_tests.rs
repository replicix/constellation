//! A backup never counts a row it did not receive. Rows below a gap may be
//! gone from its tail (shipped, trimmed), so the oldest span it stores is no
//! proof that everything below it was held.

use super::backup_crash::backup_lease;
use super::c1_counted::{holder, journal as c1_journal, reconfigure};
use super::kept::{KeptAnswer, KeptUnion, Target};
use super::seal_tail::{FetchedTail, KeptSeal};
use super::*;
use constellation_meta::BackupTx;
use replicix_objcas::AckPolicy;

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
    /// The lease changes the holder issued.
    swaps: Vec<OpId>,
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
            swaps: Vec::new(),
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
        self.swaps.extend(
            s3_ops(out)
                .into_iter()
                .filter(|(_, r)| matches!(r, S3Op::LeaseSwap { .. }))
                .map(|(op, _)| op),
        );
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
        self.b.meta.reload_tail_for_tests();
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
        let theirs = Lease {
            // (What the backup last heard; an older one is a stale read to it.)
            config_version: self.b.core.bk.role.as_ref().unwrap().config_version,
            ..backup_lease(1, 1, self.b.now.0 - 1, vec![2])
        };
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
    b.meta.reload_tail_for_tests();
    b.core = Core::new(b.core.cfg.clone());
    let mut out = Vec::new();
    b.core.start(b.clk(), &b.meta, &mut out);
}

/// What a claimant's seal of epoch 1 is answered: the rows and `through`.
fn seal(b: &mut Harness) -> Option<(Vec<u64>, u64)> {
    seal_as(b, false)
}

fn seal_out(b: &mut Harness, kept: bool) -> Vec<Action> {
    b.step(Event::Peer {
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
    })
}

fn seal_as(b: &mut Harness, kept: bool) -> Option<(Vec<u64>, u64)> {
    let out = seal_out(b, kept);
    sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::SealedTail { txs, through, .. } => {
            Some((txs.iter().map(|t| t.first).collect(), *through))
        }
        _ => None,
    })
}

/// A claimant's seal of epoch 1 is answered without a tail: whether this node
/// says that it holds nothing.
fn refusal(b: &mut Harness) -> Option<bool> {
    let out = b.step(Event::Peer {
        from: 3,
        msg: PeerMsg::SealTail {
            req: OpId(41),
            epoch: 1,
            config_version: 2,
            from: 0,
            key: lease_of(1, 1, 0).renewal_key(),
            kept: false,
            tenure: (0, 0),
            closed_hold: false,
        },
    });
    sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::SealedTail {
            held: false, empty, ..
        } => Some(*empty),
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
    // (ADR-144: a new bring-up is answered for what it sent, or the log has.)
    assert_eq!(append(&mut b, 7, &[], 2), 2);
    assert_eq!(append(&mut b, 3, &[3, 4, 5, 6], 2), 6);
    assert_eq!(stored(&b), [3, 4, 5, 6]);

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
    // (ADR-144: a hole that begins among what is counted is cut there. What is cut off,
    // rows 4 and 5, is in the log.)
    assert_eq!(b.core.bk.logged, 5);
    assert_eq!(stored(&b), [6, 8]);
    let tail = b.meta.backup_tail(1).unwrap();
    assert_eq!((tail[0].last, tail[0].records.len()), (7, 0));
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
    // (ADR-144: rows 13..=15 are of the bring-up before the restart until sent again.)
    assert_eq!(append(&mut b, 16, &[16], 12), 12);
    assert_eq!(append(&mut b, 13, &[13, 14, 15], 12), 16);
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

    // (ADR-144: nothing sent again yet, so the answer is what the log carries. The stored
    // rows stay, and a takeover gets them.)
    let mut b = lagging();
    assert_eq!(append(&mut b, 5, &[5], 2), 2);
    assert_eq!(stored(&b), [3, 4]);
    assert_eq!(seal(&mut b), Some((vec![3, 4], 4)));

    let mut b = lagging();
    assert_eq!(append(&mut b, 5, &[5], 2), 2);
    assert_eq!(append(&mut b, 3, &[3, 4], 2), 5);
    assert_eq!(stored(&b), [3, 4, 5]);
}

/// The first append of the next tenure reaches the restarted backup before the log shows that
/// its tail continues it: no answer, and nothing moves. Once the log is read, the append that
/// comes again makes the copy of the whole tail and is answered.
#[test]
fn a_restarted_backup_follows_the_next_holder_once_the_log_reaches_its_tail() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3, 4], 0), 4);
    assert_eq!(append(&mut b, 5, &[], 2), 4);
    restart(&mut b);
    let role = b.core.bk.role.expect("a backup");
    let next = |b: &mut Harness| {
        let out = b.step(Event::Peer {
            from: 3,
            msg: PeerMsg::BackupAppend {
                req: OpId(2),
                epoch: 2,
                holder: 3,
                config_version: 2,
                candidacy: 1,
                from: 1,
                txs: vec![row(1)],
                through: 0,
                sent_ms: 0,
                expires_ms: 0,
                clock: 0,
            },
        });
        sends(&out).into_iter().find_map(|(_, m)| match m {
            PeerMsg::BackupAck { acked, sealed, .. } => Some((*acked, *sealed)),
            _ => None,
        })
    };
    for _ in 0..2 {
        assert_eq!(next(&mut b), None, "not shown yet to continue the log");
        assert_eq!(b.core.bk.role, Some(role));
        assert_eq!(stored(&b), [3, 4]);
        assert!(b.meta.member_copy(1).unwrap().is_none());
    }
    tail_to_head(&mut b, &[2]);
    assert_eq!(next(&mut b), Some((1, false)));
    assert_eq!(b.core.bk.role.map(|r| (r.holder, r.epoch)), Some((3, 2)));
    let copy = b.meta.member_copy(1).unwrap().expect("the copy").1;
    assert_eq!(copy, [row(3), row(4)]);
    assert!(stored(&b).is_empty(), "the copy has them");
    assert_eq!(b.core.stats.backup_tail_gaps, 0);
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
    // (ADR-144: rows 4 and 5 count once they are sent again.)
    assert_eq!(append(&mut b, 3, &[3], 2), 3, "row 3 closes the gap");
    assert_eq!(stored(&b), [3, 4, 5]);
    assert_eq!(append(&mut b, 4, &[4, 5], 2), 5);
    assert_eq!(append(&mut b, 6, &[6], 2), 6);

    let mut b = old_store();
    tail_to_head(&mut b, &[2]);
    assert!(b
        .core
        .role_tail(1, &b.meta)
        .is_some_and(|(t, to)| t.is_empty() && to == 2));
    assert_eq!(b.core.stats.backup_gap_answers, 1);
    // A claimant is told nothing, not even that there is nothing.
    assert_eq!(refusal(&mut b), Some(false));
    // (Asked for what it keeps, it says that rows are missing, and marks those above.)
    assert_eq!(seal_as(&mut b, true), Some((vec![4, 5], 0)));
    let out = seal_out(&mut b, true);
    let short = |m: &PeerMsg| matches!(m, PeerMsg::SealedTail { short: Some(3), loose, .. } if *loose == [4, 5]);
    assert!(sends(&out).into_iter().any(|(_, m)| short(m)), "{out:?}");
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
    assert_eq!(refusal(&mut b), Some(false));
}

/// So are the rows above a gap between stored rows, though the tail continues the log.
#[test]
fn an_ended_tail_with_a_gap_between_its_rows_keeps_those_above_it() {
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3], 0), 3);
    assert_eq!(append(&mut b, 4, &[], 2), 3);
    b.meta.backup_append(1, &[row(5), row(6)]).unwrap();
    restart(&mut b);
    tail_to_head(&mut b, &[2]);
    assert_eq!(b.core.bk.hold, crate::core::backup::HoldProof::Joined);
    assert_eq!(b.core.tail_gap(1), Some(4));
    let role = b.core.bk.role.expect("a backup");
    assert!(b.core.keep_tail_as_member_copy(role, &b.meta));
    b.core.drop_ended_tail(&b.meta);
    assert!(b.core.bk.role.is_none());
    let left = stored(&b);
    assert!(left.ends_with(&[5, 6]), "{left:?}");

    // A tail without a gap goes.
    let mut b = Harness::new(2);
    assert_eq!(append(&mut b, 1, &[1, 2, 3], 0), 3);
    b.core.drop_ended_tail(&b.meta);
    assert_eq!(stored(&b), [0u64; 0]);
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
                committed: true.into(),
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

/// Segments put, by their seq.
type Segments = Vec<(u64, Vec<u8>)>;

/// The other nodes, as a claim meets them.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Other {
    Answers,
    /// Its answers come after those of S3.
    AnswersLate,
    Silent,
}

/// `b` goes on from `first` with a claim of `theirs`, which ran out, over a log with
/// `segment` in it; `others` answer it as `is` says. The segments it put, and the
/// timers it set. (Every row that `b` ships must have been in its store when it wrote
/// the lease.)
fn claims(
    b: &mut Harness,
    (is, others): (Other, &mut [&mut Harness]),
    theirs: &Lease,
    segment: &[u8],
    first: Vec<Action>,
) -> (Segments, Vec<TimerId>) {
    let (mut out, mut put, mut set) = (first, Vec::new(), Vec::new());
    let mut held = None;
    for _ in 0..200 {
        if b.core.lease.held.is_some() && b.core.lease.gate.is_none() {
            break;
        }
        b.settle(&mut out);
        set.extend(timers(&out, TimerKind::JobRequestTimeout));
        set.extend(timers(&out, TimerKind::BackupWatch));
        let (mut heard, mut next) = (Vec::new(), Vec::new());
        for (to, msg) in sends(&out) {
            let me = b.core.node_id();
            let other = others.iter_mut().find(|o| o.core.node_id() == to);
            let Some(other) = other.filter(|_| is != Other::Silent) else {
                continue;
            };
            let msg = msg.clone();
            let back = other.step(Event::Peer { from: me, msg });
            let to_us = sends(&back).into_iter().filter(|(to, _)| *to == me);
            heard.extend(to_us.map(|(_, msg)| (to, msg.clone())));
        }
        let mut hear = |b: &mut Harness, next: &mut Vec<Action>| {
            for (from, msg) in heard.drain(..) {
                next.extend(b.step(Event::Peer { from, msg }));
            }
        };
        if is == Other::Answers {
            hear(b, &mut next);
        }
        for a in &out {
            match a {
                Action::UploadDirtyChunks { op, .. } => next.extend(b.step(Event::UploadsDone {
                    op: *op,
                    result: UploadResult::Done { held: 0 },
                })),
                Action::RefreshRoster => {
                    b.advance(1);
                    let issued = b.clk().wait;
                    next.extend(b.step(roster_ev(vec![1, 2, 3, 4], issued)));
                }
                _ => {}
            }
        }
        for (op, req) in s3_ops(&out) {
            let result = match req {
                S3Op::SegmentRun { from: 1, .. } => {
                    S3Result::SegmentRun(Ok(vec![(1, segment.to_vec())]))
                }
                S3Op::SegmentPut { seq, payload, .. } => {
                    put.push((*seq, payload.to_vec()));
                    S3Result::SegmentPut(Ok(()))
                }
                _ => answer_from_bucket(req, theirs, &mut None),
            };
            if matches!(req, S3Op::LeaseSwap { .. }) {
                held = Some(stored(b));
            }
            next.extend(b.step(Event::S3 { op, result }));
        }
        hear(b, &mut next);
        out = next;
        if out.is_empty() {
            break;
        }
    }
    if let Some(held) = held.filter(|_| b.core.lease.held.is_some()) {
        let (rows, _) = shipped(b, &put);
        assert!(
            rows.iter().all(|r| held.contains(r)),
            "{rows:?}, stored {held:?}"
        );
    }
    (put, set)
}

/// Node 1 answered rows 3 to 5 to its clients and died: its log ends at row 2,
/// and nodes 2 and 4, its backups, acknowledged them. Each has started again
/// since, with the rows `kept` of them in its store. `slack`: `epoch_slack`.
struct Died {
    b: Harness,
    /// Node 4.
    other: Harness,
    /// Node 1, if it is back.
    holder: Option<Harness>,
    /// Node 3, if it is up: it was no backup.
    outsider: Option<Harness>,
    watch: TimerId,
    theirs: Lease,
    segment: Vec<u8>,
}

impl Died {
    fn new(kept: [&[u64]; 2], slack: u32) -> Self {
        let mut watch = Vec::new();
        let [b, other] = [(2, kept[0]), (4, kept[1])].map(|(node, kept)| {
            let mut n = Harness::new(node);
            n.core.cfg.takeover_promise_check = false;
            // (As a mount runs: a claim collects the kept rows first.)
            n.core.cfg.kept_fetch_skipped = false;
            n.core.cfg.epoch_slack = slack;
            assert_eq!(append(&mut n, 1, &[1, 2, 3, 4, 5], 0), 5);
            assert_eq!(append(&mut n, 6, &[], 2), 5);
            n.meta.backup_clear().unwrap();
            let rows: Vec<BackupTx> = kept.iter().map(|r| row(*r)).collect();
            n.meta.backup_append(1, &rows).unwrap();
            let role = n.core.bk.role.expect("a backup");
            n.meta.set_backup_role(role).unwrap();
            n.core = Core::new(n.core.cfg.clone());
            let mut out = Vec::new();
            n.core.start(n.clk(), &n.meta, &mut out);
            watch.push(timers(&out, TimerKind::BackupWatch)[0]);
            tail_to_head(&mut n, &[2]);
            let whole = kept.first().is_none_or(|first| *first == 3);
            let gap = u64::from(!whole || kept.windows(2).any(|w| w[1] != w[0] + 1));
            assert_eq!(n.core.stats.backup_tail_gaps, gap, "node {node}");
            n.advance(5_000);
            n
        });
        let rows: Vec<LogRecord> = [1, 2].iter().flat_map(|r| row(*r).records).collect();
        let segment = crate::segment::encode(1, 1, 2, &[1, 2], &[], &rows).unwrap();
        let theirs = backup_lease(1, 1, b.now.0 - 1, vec![2, 4]);
        Self {
            b,
            other,
            holder: None,
            outsider: None,
            watch: watch[0],
            theirs,
            segment,
        }
    }

    fn claim(&mut self, is: Other) -> (bool, Segments, Vec<TimerId>) {
        let out = self.b.step(Event::Timer { id: self.watch });
        self.go_on(is, out)
    }

    fn go_on(&mut self, is: Other, first: Vec<Action>) -> (bool, Segments, Vec<TimerId>) {
        let mut others = vec![&mut self.other];
        others.extend(self.holder.as_mut());
        others.extend(self.outsider.as_mut());
        let others = (is, &mut others[..]);
        let (put, set) = claims(&mut self.b, others, &self.theirs, &self.segment, first);
        (self.b.core.lease.held.is_some(), put, set)
    }

    /// The rows that neither the log with `put` in it nor node 4, which reads
    /// that log, has.
    fn lost(&mut self, put: Segments) -> Vec<u64> {
        let mut log = vec![(1, self.segment.clone())];
        log.extend(put);
        let mut carried = Vec::new();
        for (seq, payload) in log {
            carried.extend(crate::segment::decode(&payload).unwrap().records);
            let now = self.other.clk();
            let n = &mut self.other;
            n.core
                .apply_incoming(now, seq, &payload, &n.meta, &mut Vec::new())
                .unwrap();
        }
        let tail = self.other.meta.backup_tail(1).unwrap();
        let gone = |r: &u64| {
            let rid = Rid {
                node: 1,
                incarnation: 1,
                seq: *r,
            };
            let has = tail.iter().any(|t| t.first == *r && !t.records.is_empty());
            !has && !self.other.meta.member_copy_carries(rid).unwrap()
                && !carried.contains(&row(*r).records[0])
        };
        (3..=5).filter(gone).collect()
    }
}

/// A backup whose store lost row 3 claims with the rows of the other backup, or
/// not yet: none that node 1 answered is lost.
#[test]
fn a_claim_over_a_gap_loses_no_row_that_another_backup_has() {
    // (Also without the kept rows' phase, which would ask for them first.)
    for (slack, skipped) in [(0, false), (1, false), (0, true)] {
        for is in [Other::Answers, Other::AnswersLate, Other::Silent] {
            let mut d = Died::new([&[4, 5], &[3, 4, 5]], slack);
            d.b.core.cfg.kept_fetch_skipped = skipped;
            let (claimed, put, _) = d.claim(is);
            let case = format!("{is:?}, slack {slack}, skipped {skipped}");
            assert_eq!(d.lost(put), [0u64; 0], "{case}");
            assert_eq!(claimed, is != Other::Silent, "{case}");
        }
    }
}

/// While the other backup is silent the claim waits and `status` names it; it
/// goes on with that one's whole tail once it is back.
#[test]
fn a_claim_over_a_gap_goes_on_once_the_other_backup_is_back() {
    let mut d = Died::new([&[4, 5], &[3, 4, 5]], 0);
    let (claimed, put, set) = d.claim(Other::Silent);
    assert!(!claimed && put.is_empty());
    let now = d.b.clk();
    let wait = d.b.core.bk.group_wait.as_ref().expect("waits");
    assert!(wait.shown(now).sources.contains(&4), "{wait:?}");

    let (mut claimed, mut put, mut set) = (claimed, put, set);
    for _ in 0..10 {
        if claimed {
            break;
        }
        d.b.advance(2_000);
        let ids = std::mem::take(&mut set);
        let out = ids.into_iter().flat_map(|id| d.b.step(Event::Timer { id }));
        let out = out.collect();
        let (is, more, timers) = d.go_on(Other::Answers, out);
        claimed = is;
        put.extend(more);
        set = timers;
    }
    assert!(claimed);
    assert_eq!(d.b.core.stats.backup_gap_stuck, 0);
    let journal = d.b.meta.journal_txs_from(0, 1000).unwrap();
    let mut records: Vec<LogRecord> = journal.into_iter().flat_map(|t| t.records).collect();
    for (_, payload) in &put {
        records.extend(crate::segment::decode(payload).unwrap().records);
    }
    for r in 3..=5 {
        assert!(records.contains(&row(r).records[0]), "row {r}");
    }
}

/// The other backup's tail is whole and ends with the row that this one lost: it fills
/// the gap, and the claim carries this node's rows above it as the end of the tail.
#[test]
fn a_gap_that_another_backup_fills_cuts_no_row() {
    for (slack, skipped) in [(0, false), (1, false), (0, true)] {
        let mut d = Died::new([&[4, 5], &[3]], slack);
        d.b.core.cfg.kept_fetch_skipped = skipped;
        let (claimed, put, _) = d.claim(Other::Answers);
        let case = format!("slack {slack}, skipped {skipped}");
        assert!(claimed, "{case}");
        let cut = d.b.core.stats.tail_beyond_gap_cut;
        assert_eq!((shipped(&d.b, &put).0, cut), (vec![3, 4, 5], 0), "{case}");
    }
}

/// The other backup's tail ends below the lost row: nobody had been answered for the
/// rows above it, and they stay out.
#[test]
fn rows_above_a_gap_that_a_whole_tail_does_not_reach_stay_out() {
    for skipped in [false, true] {
        let mut d = Died::new([&[3, 5], &[3]], 0);
        d.b.core.cfg.kept_fetch_skipped = skipped;
        let (claimed, put, _) = d.claim(Other::Answers);
        assert!(claimed, "skipped {skipped}");
        let cut = d.b.core.stats.tail_beyond_gap_cut;
        let carried = (shipped(&d.b, &put).0, cut);
        assert_eq!(carried, (vec![3], 0), "skipped {skipped}");
    }
}

/// Nor does the other backup's tail have anything above the log: it is whole, and this
/// node's rows above the gap do not become the tail.
#[test]
fn rows_above_a_gap_do_not_follow_an_empty_tail() {
    let mut d = Died::new([&[4, 5], &[]], 0);
    d.b.core.cfg.kept_fetch_skipped = true;
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(claimed);
    assert_eq!(shipped(&d.b, &put).0, [0u64; 0]);
}

/// Node 3, which was no backup, with a committed stream copy of `rows` from `source`.
fn with_copies(source: NodeId, rows: &[BackupTx]) -> Harness {
    let n = Harness::new(3);
    for t in rows {
        let (first, last, records) = (t.first, t.last, &t.records);
        n.meta
            .install_streamed_committed(1, source, first, last, records, true, t.origin)
            .unwrap();
    }
    n
}

/// Both backups lost row 3 and the old holder is gone for good, but node 3 has that row
/// from the holder's stream: nothing is missing, and the claim carries all of it.
#[test]
fn a_gap_that_a_node_without_the_role_fills_holds_nothing_up() {
    for (kept, slack) in [([&[4u64, 5][..], &[4, 5]], 0), ([&[5], &[4]], 1)] {
        let mut d = Died::new(kept, slack);
        let copies: &[BackupTx] = &[row(3)];
        d.outsider = Some(with_copies(1, copies));
        let (claimed, put, _) = d.claim(Other::Answers);
        assert!(claimed, "{kept:?}");
        assert_eq!(shipped(&d.b, &put).0, [3, 4, 5], "{kept:?}");
        assert_eq!(d.b.core.stats.tail_beyond_gap_cut, 0, "{kept:?}");
        assert_eq!(d.b.core.stats.kept_diverged, 0, "{kept:?}");
    }
}

/// The copies end below the last row that a backup stored: that row may have been
/// acknowledged on top of the missing one, so the claim waits, and names that one.
#[test]
fn copies_that_fill_a_part_of_the_gaps_do_not_do() {
    let mut d = Died::new([&[5], &[5]], 0);
    d.outsider = Some(with_copies(1, &[row(3)]));
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
    let kept = d.b.core.bk.kept.as_ref().expect("asks");
    let short = Core::kept_short(kept, &d.b.meta);
    assert_eq!(short, [(2, 1, 4), (4, 1, 4)]);
}

/// Node 3's copy is of the same epoch and number, but of the stream of a node that a hold of
/// the tenure before was handed to: another change, which fills nothing.
#[test]
fn a_copy_of_another_tenure_fills_no_gap() {
    let mut d = Died::new([&[4, 5], &[4, 5]], 0);
    d.outsider = Some(with_copies(9, &[row(3)]));
    // (Node 9 was a member of the epoch that carried the hold.)
    let k = |d: &mut Died| {
        let kept = d.b.core.bk.kept.as_mut().expect("asks");
        let of_3 = kept
            .answers
            .iter_mut()
            .find(|((_, n, e), _)| (*n, *e) == (3, 1));
        let (_, a) = of_3.expect("node 3 answered");
        (a.txs, a.sealed) = (vec![row(3)], vec![(1, 9)]);
        Core::kept_short(kept, &d.b.meta)
    };
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
    assert_eq!(k(&mut d), [(2, 1, 3), (4, 1, 3)]);
}

/// Node 3 fills the gap, and has other content at a number that the backup stored too: the
/// claim ends and says so, and writes nothing.
#[test]
fn a_filling_copy_with_other_content_ends_the_claim() {
    let mut other = row(4);
    other.records = row(40).records;
    let mut d = Died::new([&[4, 5], &[4, 5]], 0);
    d.outsider = Some(with_copies(1, &[row(3), other]));
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
    assert!(d.b.core.stats.kept_diverged > 0);
    assert_eq!(stored(&d.b), [4, 5]);
}

/// A backup that has two different copies of one change itself counts as one that has
/// not answered, also for its own claim.
#[test]
fn a_backup_with_two_copies_that_differ_does_not_answer() {
    let mut d = Died::new([&[4, 5], &[4, 5]], 0);
    d.outsider = Some(with_copies(1, &[row(3)]));
    let records = row(40).records;
    let n = &d.b.meta;
    n.install_streamed_committed(1, 1, 4, 4, &records, true, (0, 0))
        .unwrap();
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
    assert!(d.b.core.stats.kept_diverged > 0);
    assert_eq!(stored(&d.b), [4, 5]);
}

/// What the backup itself hands to a claim, its own or another node's.
fn hands_over(d: &mut Died) -> KeptSeal {
    let of = (d.theirs.config_version, &d.theirs.renewal_key());
    d.b.core.seal_kept_hold((1, 1), 1, of, false, &d.b.meta)
}

/// The same before any other node's copy is looked at: it hands nothing over, not one
/// of the two.
#[test]
fn two_copies_that_differ_are_not_handed_over() {
    for differ in [false, true] {
        let mut d = Died::new([&[4, 5], &[4, 5]], 0);
        let records = row(if differ { 40 } else { 4 }).records;
        let n = &d.b.meta;
        n.install_streamed_committed(1, 1, 4, 4, &records, true, (0, 0))
            .unwrap();
        let answer = hands_over(&mut d);
        let unreadable = matches!(answer, KeptSeal::Unreadable);
        let diverged = d.b.core.stats.kept_diverged;
        assert_eq!((unreadable, diverged), (differ, u64::from(differ)));
    }
}

/// Change 4 as the journal has it, a file's create, and a copy of it without its outcome,
/// as one can be that a node made from the reply to its own request.
fn with_and_without_outcome() -> [BackupTx; 2] {
    let holder = Harness::new(1);
    holder.meta.set_holder_epoch(1);
    let rid = Rid {
        node: 1,
        incarnation: 1,
        seq: 4,
    };
    constellation_meta::execute_mutate(&holder.meta, &holder.create("f"), Some(rid)).unwrap();
    let records = holder
        .meta
        .journal_txs_from(1, 10)
        .unwrap()
        .remove(0)
        .records;
    let whole = BackupTx { records, ..row(4) };
    let mut part = whole.clone();
    part.records.retain(|r| !row(4).records.contains(r));
    assert!(!part.records.is_empty() && part.records.len() < whole.records.len());
    [whole, part]
}

/// Copies of one change of which some lack its outcome are no two changes: the claim goes
/// on, whoever has which, and carries the outcome.
#[test]
fn a_copy_without_the_outcome_is_of_the_same_change() {
    let [whole, part] = with_and_without_outcome();
    for tail_whole in [true, false] {
        let (tail, copy) = match tail_whole {
            true => (&whole, &part),
            false => (&part, &whole),
        };
        for in_backup in [true, false] {
            let mut d = Died::new([&[4, 5], &[4, 5]], 0);
            for n in [&d.b, &d.other] {
                assert!(n.meta.backup_append(1, std::slice::from_ref(tail)).is_ok());
            }
            let mut copies = vec![row(3)];
            if in_backup {
                let t = copy;
                d.b.meta
                    .install_streamed_committed(1, 1, 4, 4, &t.records, true, t.origin)
                    .unwrap();
            } else {
                copies.push(copy.clone());
            }
            d.outsider = Some(with_copies(1, &copies));
            let (claimed, put, _) = d.claim(Other::Answers);
            let which = format!("tail whole {tail_whole}, copy in the backup {in_backup}");
            assert!(claimed, "{which}");
            assert_eq!(shipped(&d.b, &put).0, [3, 4, 5], "{which}");
            assert_eq!(d.b.core.stats.kept_diverged, 0, "{which}");
        }
    }
}

/// A backup with a copy that lacks the outcome and one that has it hands the latter over,
/// whichever of them it stored as the backup.
#[test]
fn a_backup_hands_the_copy_with_the_outcome_over() {
    let [whole, part] = with_and_without_outcome();
    for (tail, copy) in [(&whole, &part), (&part, &whole)] {
        let mut d = Died::new([&[4, 5], &[4, 5]], 0);
        let role = d.b.core.bk.role.expect("a backup");
        d.b.meta.backup_clear().unwrap();
        d.b.meta.backup_append(1, &[tail.clone(), row(5)]).unwrap();
        d.b.meta.set_backup_role(role).unwrap();
        d.b.meta
            .install_streamed_committed(1, 1, 4, 4, &copy.records, true, copy.origin)
            .unwrap();
        let KeptSeal::Held { txs, .. } = hands_over(&mut d) else {
            panic!("no answer");
        };
        let of_4 = txs.iter().find(|t| t.first == 4).expect("row 4");
        assert_eq!(of_4.records, whole.records);
    }
}

/// The claim fetched the group's tail before, and this node stored it: copies of the same
/// rows above a gap hold nothing up. They do if one of them is not stored here.
#[test]
fn copies_above_a_gap_that_the_fetched_tail_has_hold_nothing_up() {
    for (stored, goes_on) in [(&[4, 5][..], true), (&[4], false)] {
        let mut d = Died::new([stored, &[4, 5]], 0);
        d.b.core.bk.fetched.push(FetchedTail {
            epoch: 1,
            config_version: 2,
            members: vec![2, 4],
            through: 5,
            kept_owner: None,
        });
        let answer = KeptAnswer {
            txs: vec![row(4), row(5)],
            through: 5,
            done: true,
            ..KeptAnswer::default()
        };
        d.b.core.bk.kept_union = Some(KeptUnion {
            prev: d.theirs.clone(),
            targets: vec![Target {
                tenure: (1, 1),
                union: None,
                own: false,
            }],
            answers: [((0, 4, 1), answer)].into(),
            partial: false,
            force: false,
        });
        let now = d.b.clk();
        let on = d.b.core.kept_install(now, &d.b.meta, &mut Vec::new());
        let waits = d.b.core.stats.kept_gap_waits;
        assert_eq!((on, waits), (goes_on, u64::from(!goes_on)), "{stored:?}");
    }
}

/// Two copies differ in a change that the log has: the log settles it.
#[test]
fn copies_of_a_change_in_the_log_may_differ() {
    let mut d = Died::new([&[4, 5], &[4, 5]], 0);
    let hole = BackupTx {
        records: Vec::new(),
        ..row(2)
    };
    let node_3 = with_copies(1, &[row(3)]);
    assert!(node_3.meta.member_copy_put(1, 1, &[hole]).is_ok());
    assert!(d.other.meta.member_copy_put(1, 1, &[row(2)]).is_ok());
    d.outsider = Some(node_3);
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(claimed);
    assert_eq!(shipped(&d.b, &put).0, [3, 4, 5]);
}

/// The lease names a tail that ends above all that the answers have: it waits.
#[test]
fn copies_that_end_below_a_named_tail_do_not_do() {
    for (through, done) in [(5, true), (6, false)] {
        let mut d = Died::new([&[4, 5], &[4, 5]], 0);
        let (claimed, ..) = d.claim(Other::Answers);
        assert!(!claimed);
        let kept = d.b.core.bk.kept.as_mut().expect("asks");
        kept.targets[0].union = Some((vec![2, 4], through));
        let of_4 = kept.answers.iter_mut().find(|((_, n, _), _)| *n == 4);
        let (_, a) = of_4.expect("node 4 answered");
        a.txs = vec![row(3)];
        assert_eq!(d.b.core.kept_complete(&d.b.meta), done, "through {through}");
    }
}

/// The log has the row that a backup lost, and the stored ones above it follow it.
#[test]
fn a_gap_that_the_log_fills_holds_nothing_up() {
    let mut d = Died::new([&[3, 5], &[3, 5]], 0);
    let rows: Vec<LogRecord> = [3, 4].iter().flat_map(|r| row(*r).records).collect();
    let segment = crate::segment::encode(1, 1, 4, &[3, 4], &[], &rows).unwrap();
    let now = d.b.clk();
    let seq = 1 + d.b.meta.applied_seq().unwrap();
    let (b, mut out) = (&mut d.b, Vec::new());
    b.core
        .apply_incoming(now, seq, &segment, &b.meta, &mut out)
        .unwrap();
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(claimed);
    assert_eq!(shipped(&d.b, &put).0, [5]);
}

/// Each backup lacks what the other one has: together they have the whole tail, also when
/// it comes in parts.
#[test]
fn two_gaps_that_fill_each_other_cut_no_row() {
    for batch in [1, 1000] {
        let mut d = Died::new([&[4], &[3, 5]], 0);
        d.other.core.cfg.backup_batch_rows = batch;
        let (claimed, put, _) = d.claim(Other::Answers);
        assert!(claimed, "batch {batch}");
        assert_eq!(shipped(&d.b, &put).0, [3, 4, 5], "batch {batch}");
    }
}

/// The stored tail is of another tenure whose stream has the same number: it holds this
/// claim up in no way.
#[test]
fn a_gap_in_another_tenures_tail_is_none_of_this_one() {
    let mut d = Died::new([&[4, 5], &[3]], 0);
    let lease = d.theirs.clone();
    assert!(d.b.core.own_tail_short(&lease, &d.b.meta));
    let role = d.b.core.bk.role.as_mut().expect("a role");
    role.holder = 9;
    assert!(!d.b.core.own_tail_short(&lease, &d.b.meta));
    d.b.watch(&lease);
    let first = d.b.step(Event::Control {
        op: OpId(700),
        req: Control::Acquire,
    });
    let (claimed, put, _) = d.go_on(Other::Answers, first);
    assert!(claimed);
    assert!(shipped(&d.b, &put).0.contains(&3));
}

/// What a claimant of the one tenure gets has nothing of the other one's.
#[test]
fn an_answer_has_no_rows_of_another_tenures_tail() {
    for (holder, rows) in [(1, vec![4, 5]), (9, vec![])] {
        let mut d = Died::new([&[4, 5], &[3]], 0);
        d.b.core.bk.role.as_mut().expect("a role").holder = holder;
        assert_eq!(seal_as(&mut d.b, true), Some((rows, 0)), "holder {holder}");
    }
}

/// The holder released its lease, which it does once the log has every row: what is
/// stored above a gap holds nothing up.
#[test]
fn a_released_lease_is_claimed_over_a_gap() {
    let mut d = Died::new([&[4, 5], &[4, 5]], 0);
    d.b.core.cfg.kept_fetch_skipped = true;
    d.theirs.released = true;
    let theirs = d.theirs.clone();
    d.b.watch(&theirs);
    let first = d.b.step(Event::Control {
        op: OpId(700),
        req: Control::Acquire,
    });
    let (claimed, ..) = d.go_on(Other::Silent, first);
    assert!(claimed);
}

/// The operator gave the group up: the claim does not ask for it again.
#[test]
fn an_abandoned_group_is_not_asked_for_again() {
    let mut d = Died::new([&[4, 5], &[3, 4, 5]], 0);
    d.b.core.cfg.kept_fetch_skipped = true;
    let (claimed, put, set) = d.claim(Other::Silent);
    assert!(!claimed && put.is_empty());
    let mut out = d.b.step(Event::Control {
        op: OpId(701),
        req: Control::Abandon {
            target: crate::event::AbandonTarget::Epoch(1),
            force: false,
        },
    });
    d.b.advance(2_000);
    out.extend(set.into_iter().flat_map(|id| d.b.step(Event::Timer { id })));
    let (claimed, ..) = d.go_on(Other::Silent, out);
    assert!(claimed);
}

/// The lease names a tail: that all who should have it answered is not enough while
/// each of them lost rows of it. A copy that reaches its end is.
#[test]
fn a_named_tail_is_waited_for_until_a_whole_copy_is_in() {
    let mut d = Died::new([&[4, 5], &[5]], 0);
    let (claimed, ..) = d.claim(Other::Answers);
    assert!(!claimed);
    let kept = d.b.core.bk.kept.as_mut().expect("asks");
    kept.targets[0].union = Some((vec![2, 4], 5));
    assert!(!d.b.core.kept_complete(&d.b.meta));
    let kept = d.b.core.bk.kept.as_mut().expect("asks");
    let of_4 = kept.answers.iter_mut().find(|((_, n, _), _)| *n == 4);
    let (_, a) = of_4.expect("node 4 answered");
    (a.short, a.through) = (None, 5);
    assert!(d.b.core.kept_complete(&d.b.meta));
}

/// A tail that has not come in whole yet does not fill a gap.
#[test]
fn a_part_of_a_tail_fills_no_gap() {
    let mut d = Died::new([&[4, 5], &[5]], 0);
    let (claimed, ..) = d.claim(Other::Answers);
    assert!(!claimed);
    let kept = d.b.core.bk.kept.as_mut().expect("asks");
    assert_eq!(Core::kept_short(kept, &d.b.meta).len(), 2);
    let of_4 = kept.answers.iter_mut().find(|((_, n, _), _)| *n == 4);
    let (_, a) = of_4.expect("node 4 answered");
    (a.short, a.done, a.txs) = (None, false, vec![row(3)]);
    assert_eq!(Core::kept_short(kept, &d.b.meta), [(2, 1, 3)]);
}

/// Neither backup has the first change after the log: the claim waits, and nothing is
/// written.
#[test]
fn two_backups_with_a_gap_each_claim_nothing() {
    let mut d = Died::new([&[4, 5], &[5]], 0);
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
}

/// A backup without a gap claims as before: it waits for nobody.
#[test]
fn a_claim_without_a_gap_waits_for_no_other_backup() {
    let mut d = Died::new([&[3, 4, 5], &[3, 4, 5]], 0);
    let (claimed, put, _) = d.claim(Other::Silent);
    assert!(claimed);
    assert_eq!(d.b.core.stats.tail_fetch_attempts, 1, "the kept rows only");
    assert_eq!(d.lost(put), [0u64; 0]);
}

/// The rows of epoch 1 that `b` shipped (`put`) or has in its journal to ship, and where
/// its marker says that epoch ended.
fn shipped(b: &Harness, put: &[(u64, Vec<u8>)]) -> (Vec<u64>, Option<u64>) {
    let segments = put.iter().map(|(_, p)| crate::segment::decode(p).unwrap());
    let mut records: Vec<LogRecord> = segments.flat_map(|s| s.records).collect();
    let journal = b.meta.journal_txs_from(0, 1000).unwrap();
    records.extend(journal.into_iter().flat_map(|t| t.records));
    let has = |r: &u64| records.contains(&row(*r).records[0]);
    let end = records.iter().find_map(|r| match r {
        LogRecord::TailFollowsThrough {
            prev_epoch: 1,
            through,
        } => Some(*through),
        _ => None,
    });
    ((3..=5).filter(has).collect(), end)
}

/// The rest of the group answered, and nobody has the change that node 2 lost: those
/// above it were acknowledged, so the claim waits and says so, however often it asks. Only
/// an abandon gives them up.
#[test]
fn a_claim_does_not_leave_out_rows_above_a_gap_that_nobody_can_fill() {
    // (Also without the kept rows' phase: the plain fetch has a rule of its own.)
    for skipped in [false, true] {
        let mut d = Died::new([&[4, 5], &[3, 4, 5]], 0);
        d.b.core.cfg.kept_fetch_skipped = skipped;
        d.other = Harness::new(4);
        d.holder = Some(Harness::new(1));
        d.outsider = Some(Harness::new(3));
        let (mut claimed, mut put, mut set) = d.claim(Other::Answers);
        for round in 0..5 {
            assert!(
                !claimed && put.is_empty(),
                "skipped {skipped}, round {round}"
            );
            d.b.advance(2_000);
            let ids = std::mem::take(&mut set);
            let out = ids.into_iter().flat_map(|id| d.b.step(Event::Timer { id }));
            let out = out.collect();
            (claimed, put, set) = d.go_on(Other::Answers, out);
        }
        assert!(!claimed && put.is_empty(), "skipped {skipped}");
        assert_eq!(stored(&d.b), [4, 5], "skipped {skipped}");
        // (As an attempt leaves it when its window ends.)
        let now = d.b.clk();
        let (b, mut out) = (&mut d.b, Vec::new());
        b.core.end_tail_fetch_attempt(now, &b.meta, &mut out);
        assert!(b.core.stats.backup_gap_stuck > 0, "skipped {skipped}");
        let wait = b.core.bk.group_wait.as_ref().expect("waits");
        let sources = wait.shown(now).sources;
        assert!(!sources.contains(&2), "its own copy was read: {sources:?}");
        // (The plain fetch asks the group only.)
        let all = if skipped { "1, 2, 4" } else { "1, 2, 3, 4" };
        assert_eq!(
            wait.advice(),
            format!(
                "node(s) 2 have changes that follow change 3 of epoch 1, which is missing, and \
                 may have acknowledged them: node(s) {all} have answered, and none of them has \
                 it; keep every node and its data folder: nothing is lost while this waits, and \
                 reads go on, but one that needs a change not back yet fails"
            ),
            "skipped {skipped}"
        );
        // Also once nobody asks any more.
        b.advance(60_000);
        let shown = b.core.waiting_for_group(b.clk()).expect("still shown");
        assert!(!shown.asking, "{shown:?}");
        assert!(shown.advice.contains("change 3 of epoch 1"), "{shown:?}");
    }
}

/// The old holder is retired: it is given up, and nobody is told to start it.
#[test]
fn a_retired_holder_is_not_said_to_have_a_missing_change() {
    let mut d = Died::new([&[4, 5], &[3, 4, 5]], 0);
    d.other = Harness::new(4);
    d.outsider = Some(Harness::new(3));
    d.theirs.retired = vec![1];
    let theirs = d.theirs.clone();
    d.b.watch(&theirs);
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(!claimed && put.is_empty());
    let (now, mut out) = (d.b.clk(), Vec::new());
    d.b.core.end_tail_fetch_attempt(now, &d.b.meta, &mut out);
    assert_eq!(d.b.core.stats.backup_gap_stuck, 1);
    let advice = d.b.core.bk.group_wait.as_ref().expect("waits").advice();
    assert!(
        advice.contains("4 have answered, and none of them has it"),
        "{advice}"
    );
    assert!(!advice.contains("start them"), "{advice}");
}

/// A backup that says that it lost rows, and is not done with its answer, is listed once,
/// however often the claim looks.
#[test]
fn a_backup_with_a_gap_is_listed_once() {
    let mut d = Died::new([&[4, 5], &[5]], 0);
    let (claimed, ..) = d.claim(Other::Answers);
    assert!(!claimed);
    let (now, mut out) = (d.b.clk(), Vec::new());
    let kept = d.b.core.bk.kept.as_mut().expect("asks");
    let answers = kept.answers.iter_mut();
    let of_4 = answers.filter(|((_, n, _), _)| *n == 4);
    assert!(of_4.map(|(_, a)| a.done = false).count() > 0);
    for _ in 0..3 {
        d.b.core.kept_progress(now, &d.b.meta, &mut out);
    }
    let wait = d.b.core.bk.group_wait.as_ref().expect("waits");
    assert_eq!(wait.refused_by, [4]);
}

/// So does the claim of node 3, which was no backup, though every other node answered.
#[test]
fn another_nodes_claim_does_not_leave_out_a_backups_rows_above_a_gap() {
    let mut d = Died::new([&[4, 5], &[4, 5]], 1);
    let mut holder = Harness::new(1);
    let mut c = Harness::new(3);
    c.core.cfg.takeover_promise_check = false;
    c.core.cfg.kept_fetch_skipped = false;
    c.core.cfg.epoch_slack = 1;
    c.advance(5_000);
    d.theirs.expires_unix_ms = c.now.0 - 1;
    c.watch(&d.theirs);
    let first = c.step(Event::Control {
        op: OpId(700),
        req: Control::Acquire,
    });
    let mut others = [&mut d.b, &mut d.other, &mut holder];
    let others = (Other::Answers, &mut others[..]);
    let (put, _) = claims(&mut c, others, &d.theirs, &d.segment, first);
    assert!(put.is_empty() && c.core.lease.held.is_none());
    let (now, mut out) = (c.clk(), Vec::new());
    c.core.end_tail_fetch_attempt(now, &c.meta, &mut out);
    let shown = c.core.bk.group_wait.as_ref().expect("waits").shown(now);
    assert!(
        shown
            .advice
            .starts_with("node(s) 2, 4 have changes that follow change 3 of epoch 1"),
        "{shown:?}"
    );
    assert!(shown.advice.contains("none of them has it"), "{shown:?}");

    // Nobody answers the next attempt: what the one before found is not said any more.
    c.advance(5_000);
    let first = c.step(Event::Control {
        op: OpId(701),
        req: Control::Acquire,
    });
    let others = (Other::Silent, &mut [][..]);
    let _ = claims(&mut c, others, &d.theirs, &d.segment, first);
    let (now, mut out) = (c.clk(), Vec::new());
    assert!(c.core.bk.tf.is_some() || c.core.bk.kept.is_some(), "asks");
    c.core.end_tail_fetch_attempt(now, &c.meta, &mut out);
    let wait = c.core.bk.group_wait.as_ref().expect("waits");
    assert!(wait.gap.is_none(), "{wait:?}");
}

/// Node 2 has a whole tail, and node 4, which lost a row, is the only other that answers:
/// it counts as one that answered, and is no reason to wait.
#[test]
fn a_backup_with_a_gap_does_not_hold_up_a_whole_one() {
    let mut d = Died::new([&[3, 4, 5], &[4, 5]], 1);
    let (claimed, put, _) = d.claim(Other::Answers);
    assert!(claimed);
    assert_eq!(shipped(&d.b, &put), (vec![3, 4, 5], Some(5)));
}

/// Node 3 claims, which was no backup, and only a backup with a gap answers: the other
/// one may have the rows. `status` names both.
#[test]
fn a_claim_that_hears_only_a_backup_with_a_gap_waits() {
    let mut d = Died::new([&[3, 4, 5], &[4, 5]], 1);
    let mut c = Harness::new(3);
    c.core.cfg.takeover_promise_check = false;
    c.core.cfg.kept_fetch_skipped = false;
    c.core.cfg.epoch_slack = 1;
    c.advance(5_000);
    d.theirs.expires_unix_ms = c.now.0 - 1;
    c.watch(&d.theirs);
    let first = c.step(Event::Control {
        op: OpId(700),
        req: Control::Acquire,
    });
    let others = (Other::Answers, &mut [&mut d.other][..]);
    let (put, _) = claims(&mut c, others, &d.theirs, &d.segment, first);
    assert!(put.is_empty() && c.core.lease.held.is_none());
    let wait = c.core.bk.group_wait.as_ref().expect("waits");
    let shown = wait.shown(c.clk());
    assert_eq!(shown.refused_by, [4], "{shown:?}");
    assert!(shown.sources.contains(&2), "{shown:?}");
}

/// The old holder is back without its journal: that it has nothing says nothing of the
/// rows that node 2 lost.
#[test]
fn a_holder_that_lost_its_journal_does_not_settle_a_gap() {
    let mut d = Died::new([&[4, 5], &[3, 4, 5]], 0);
    let mut holder = Harness::new(1);
    let out = d.b.step(Event::Timer { id: d.watch });
    let others = (Other::Answers, &mut [&mut holder][..]);
    let (put, _) = claims(&mut d.b, others, &d.theirs, &d.segment, out);
    assert!(put.is_empty() && d.b.core.lease.held.is_none());
    assert!(d.b.core.bk.kept.is_some(), "it still waits for node 4");
}

/// A gap between the stored rows is one like that below them.
#[test]
fn a_gap_between_stored_rows_is_asked_for() {
    for is in [Other::Answers, Other::Silent] {
        let mut d = Died::new([&[3, 5], &[3, 4, 5]], 0);
        let (claimed, put, _) = d.claim(is);
        assert_eq!(claimed, is != Other::Silent);
        assert_eq!(d.lost(put), [0u64; 0], "{is:?}");
    }
    // The holder sends the missing row again, and those above.
    let mut d = Died::new([&[3, 5], &[3, 4, 5]], 0);
    // (ADR-144: rows from 4 on wait for row 3 of this bring-up.)
    assert_eq!(append(&mut d.b, 4, &[4, 5], 2), 2);
    assert_eq!(append(&mut d.b, 3, &[3, 4, 5], 2), 5);
    assert!(!d.b.core.tail_short(1));
}

/// Node 1 wrote in an earlier tenure, released the lease and took it again. Such a claim
/// ships no marker: until its first segment lands, the log has nothing of the new epoch. Its
/// first append to a backup starts at row 1 all the same, with the shipped rows as a hole,
/// so a backup that starts again meanwhile knows that its tail is whole, and claims.
#[test]
fn a_new_tenures_backup_knows_its_tail_is_whole_before_the_first_segment() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    for i in 101..=103 {
        let create = h.create(&format!("f{i}"));
        constellation_meta::execute_mutate(&h.meta, &create, Some(h.rid(i))).unwrap();
    }
    let old = h.meta.journal_txs_from(1, usize::MAX).unwrap();
    let tip = old.last().unwrap().last;
    let records: Vec<LogRecord> = old.into_iter().flat_map(|t| t.records).collect();
    let seqs: Vec<u64> = (1..=tip).collect();
    let segment = crate::segment::encode(1, 1, tip, &seqs, &[], &records).unwrap();
    let (now, mut out) = (h.clk(), Vec::new());
    h.core
        .apply_incoming(now, 1, &segment, &h.meta, &mut out)
        .unwrap();
    // Released, and taken again.
    h.core.lease.held = None;
    let journaled = |op| Event::Control {
        op: OpId(op),
        req: Control::Journaled,
    };
    h.step(journaled(699));
    h.hold(2, None);
    let lease = &mut h.core.lease.held.as_mut().unwrap().0;
    (lease.config_version, lease.singleton) = (1, false);
    h.core.ack.candidate = Some(2);
    h.core.ack.peers = std::mem::take(&mut holder(1).core.ack.peers);
    let mut b = Harness::new(2);
    b.core.cfg.takeover_promise_check = false;
    b.core.cfg.kept_fetch_skipped = false;
    let mut p = Pair {
        h,
        b,
        second: None,
        answered: Vec::new(),
        logged: (tip, records),
        swaps: Vec::new(),
    };
    let out = p.submit(1);
    p.exchange(out);
    let out = reconfigure(&mut p.h, vec![2], Ok(()));
    p.exchange(out);
    let out = p.submit(2);
    p.exchange(out);
    let first = p.b.meta.backup_tail(2).unwrap()[0].clone();
    assert_eq!((first.first, first.last), (1, tip));
    assert!(first.records.is_empty(), "a hole");

    let watch = p.restart_backup();
    p.b.advance(5_000);
    let theirs = backup_lease(1, 2, p.b.now.0 - 1, vec![2]);
    let first = p.b.step(Event::Timer { id: watch });
    let nobody = (Other::Silent, &mut [][..]);
    claims(&mut p.b, nobody, &theirs, &segment, first);
    assert!(p.b.core.lease.held.is_some());
    assert_eq!(p.b.core.stats.backup_tail_gaps, 0);
    for f in ["f1", "f2"] {
        assert!(p.b.meta.lookup(ROOT_INO, f).unwrap().is_some(), "{f}");
    }
}

/// How the store takes a segment's PUT.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum Put {
    Stored,
    /// The PUT fails, and the store has the object some time later.
    FailedThenStored,
    /// No answer yet.
    Pending,
}

/// The lease object and the log, as the nodes of a test see them.
pub(super) struct Bucket {
    pub(super) lease: Lease,
    pub(super) log: Vec<(u64, Vec<u8>)>,
    pub(super) late: Vec<(u64, Vec<u8>)>,
}

impl Bucket {
    /// Answers all that `n` asks of the store, from `out` on, until it is quiet; `put` says
    /// what becomes of a segment. What else it sent is returned.
    pub(super) fn serve(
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
            swaps: Vec::new(),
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

/// ADR-132: a busy root in the few seconds between a backup's removal and
/// its return. The root dominates `/w1`, its peer is near and eligible.
/// Whatever it answered to a client is there after it dies and the backup
/// took over. Fails on the parent: the placement gives the root a sticky
/// grant on `/w1` in the gap, the grant outlives the gap, and the create
/// answered on the root's disk alone, a listed backup beside it, is gone.
#[test]
fn an_answered_op_survives_a_root_that_was_busy_while_its_backup_was_away() {
    busy_root_in_a_backup_gap(false);
}

/// The same with a peer that measured far when the placement ran, so the root
/// has its grant (ADR-55), and came near after. Fails on the parent as above,
/// and with the grant refused for a near peer alone.
#[test]
fn an_answered_op_survives_a_root_that_holds_its_own_grant_when_a_backup_comes() {
    busy_root_in_a_backup_gap(true);
}

fn busy_root_in_a_backup_gap(far_in_gap: bool) {
    use super::root_own_sticky::{archive_and_step, create_in, own_grant_of, root_dominates};
    use constellation_fs_core::Ino;

    fn submit_in(p: &mut Pair, seq: u64, dir: Ino, name: &str) -> Vec<Action> {
        let op = create_in(&p.h, dir, name);
        let out = p.h.step(Event::Submit {
            policy: Policy::Client,
            rid: p.h.rid(seq),
            op,
            tag: Default::default(),
        });
        p.note(&out);
        out
    }

    let mut p = Pair::new();
    p.h.core.cfg.delegation = true;
    p.h.core.cfg.p2p = true;
    p.h.core.cfg.placement = true;
    p.h.core.cfg.placement_min_ops = 20;
    p.h.step(roster_ev(vec![1, 2], WaitMs(i64::MAX)));
    let since = w(p.h.now);
    p.h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 2,
            connected: true,
            last_seen: Some(since),
            rtt_ms: Some(1),
            since: Some(since),
        }],
        lapses: 0,
    });
    let w1 = p.h.meta.allocate_ino(ROOT_INO).unwrap();
    let out = p.h.step(Event::Submit {
        policy: Policy::Client,
        rid: p.h.rid(2),
        op: MutateOp::Mkdir {
            parent: ROOT_INO,
            name: "w1".into(),
            ino: w1,
            mode: 0o755,
            uid: 0,
            gid: 0,
        },
        tag: Default::default(),
    });
    p.note(&out);
    p.exchange(out);
    assert!(p.answered.contains(&p.h.rid(2)), "premise: /w1 is there");

    // The gap: the backup is removed, its rows are in the archive.
    p.h.archive_lands();
    let out = reconfigure(&mut p.h, Vec::new(), Ok(()));
    p.exchange(out);
    assert!(p.h.core.lease.backups().is_empty(), "premise: the gap");
    // The placement's tick falls into it.
    if far_in_gap {
        let since = w(p.h.now).minus(p.h.core.cfg.placement_far_dwell_ms);
        p.h.core.pl.beyond.insert(2, since);
    }
    root_dominates(&mut p.h, w1);
    let txs = p.h.meta.journal_txs_from(1, usize::MAX).unwrap();
    let tip = txs.last().expect("rows").last;
    p.logged = (tip, txs.into_iter().flat_map(|t| t.records).collect());
    archive_and_step(&mut p.h);
    let in_gap = own_grant_of(&p.h, w1).is_some();
    if far_in_gap {
        assert!(in_gap, "premise: the root has its own grant on /w1");
    }

    // The backup is brought up and listed again, by the holder's own rules.
    p.swaps.clear();
    let mut candidate = false;
    if let Some((lease, _)) = p.h.core.lease.held.as_mut() {
        // (No renewal is driven here.)
        lease.expires_unix_ms += 60_000;
        lease.holder_expires_ms += 60_000;
        lease.holder_wait_ms += 60_000;
    }
    for _ in 0..200 {
        // (Shorter than a heartbeat: a candidate with one under way isn't listed.)
        p.h.advance(60);
        let out = p.h.step(Event::Activity {
            last_write: WaitMs(0),
            acked_seqs: Vec::new(),
        });
        p.note(&out);
        p.exchange(out);
        candidate |= p.h.core.ack.candidate == Some(2);
        for op in std::mem::take(&mut p.swaps) {
            let out = p.h.step(Event::S3 {
                op,
                result: S3Result::LeasePut(Ok(tag())),
            });
            p.note(&out);
            p.exchange(out);
        }
        if p.h.core.lease.backups() == [2] {
            break;
        }
    }
    assert!(candidate, "premise: brought up");
    assert_eq!(
        p.h.core.lease.backups(),
        &[2],
        "premise: listed again: held {} candidate {:?} change {:?} wanted {:?} peer {:?} tip {}",
        p.h.core.lease.held.is_some(),
        p.h.core.ack.candidate,
        p.h.core.ack.reconfig.is_some(),
        p.h.core.ack.reconfig_wanted,
        p.h.core
            .ack
            .peers
            .get(&2)
            .map(|x| (x.acked, x.sent_through, x.inflight.len())),
        p.h.meta.journal_tip().unwrap()
    );

    // A create in /w1: its append is lost with the root.
    let _lost = submit_in(&mut p, 3, w1, "f3");
    let answered = p.answered.contains(&p.h.rid(3));
    let watch = p.restart_backup();
    p.fail_over(watch);
    let there = p.b.meta.lookup(w1, "f3").unwrap().is_some();
    assert!(
        !answered || there,
        "f3 was answered as accepted and is gone after the failover (grant taken in the gap: {in_gap})"
    );
}

/// A peer whose round trip hovers around the backup budget (4 and 6 ms by
/// turns, for three minutes). It was beyond it for long, so the root has its own
/// grant on `/w1` and keeps writing there. The peer becomes the backup once, the
/// grant ends once and doesn't come back, and no change is confirmed on the
/// root's disk alone once the bring-up began.
#[test]
fn a_peer_hovering_around_the_backup_budget_ends_the_roots_own_grant_once() {
    use super::root_own_sticky::{archive_and_step, create_in, own_grant_of, root_dominates};

    let mut p = Pair::new();
    p.h.core.cfg.delegation = true;
    p.h.core.cfg.p2p = true;
    p.h.core.cfg.placement = true;
    p.h.core.cfg.placement_min_ops = 20;
    p.h.core.pl.timer = Some(TimerId(u64::MAX));
    p.h.step(roster_ev(vec![1, 2], WaitMs(i64::MAX)));
    let up = w(p.h.now);
    let mut seq = 2;
    let w1 = p.h.meta.allocate_ino(ROOT_INO).unwrap();
    let mkdir = MutateOp::Mkdir {
        parent: ROOT_INO,
        name: "w1".into(),
        ino: w1,
        mode: 0o755,
        uid: 0,
        gid: 0,
    };
    let rid = p.h.rid(seq);
    let out = p.h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: mkdir,
        tag: Default::default(),
    });
    p.exchange(out);
    p.h.archive_lands();
    let out = reconfigure(&mut p.h, Vec::new(), Ok(()));
    p.exchange(out);
    assert!(p.h.core.lease.backups().is_empty(), "premise: no backup");

    let (mut had, mut grants, mut listings, mut alone) = (false, 0, 0, 0);
    let mut listed = Vec::new();
    // 40 s beyond the budget, then three minutes around it.
    for turn in 0..1_100u64 {
        p.h.advance(200);
        if let Some((lease, _)) = p.h.core.lease.held.as_mut() {
            // (No renewal is driven here.)
            lease.expires_unix_ms += 200;
            lease.holder_expires_ms += 200;
            lease.holder_wait_ms += 200;
        }
        let rtt = if turn < 200 || turn % 2 == 0 { 6 } else { 4 };
        let out = p.h.step(Event::Peers {
            registry_complete: true,
            links: vec![crate::event::PeerLink {
                node: 2,
                connected: true,
                last_seen: Some(w(p.h.now)),
                rtt_ms: Some(rtt),
                since: Some(up),
            }],
            lapses: 0,
        });
        p.note(&out);
        p.exchange(out);
        for op in std::mem::take(&mut p.swaps) {
            let result = S3Result::LeasePut(Ok(tag()));
            let out = p.h.step(Event::S3 { op, result });
            p.note(&out);
            p.exchange(out);
        }
        if turn % 5 == 0 {
            root_dominates(&mut p.h, w1);
        }
        seq += 1;
        let in_play = p.h.core.backup_in_play();
        let (rid, op) = (p.h.rid(seq), create_in(&p.h, w1, &format!("f{seq}")));
        p.answered.clear();
        let out = p.h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        p.note(&out);
        if p.answered.contains(&rid) {
            assert!(!in_play, "turn {turn}: confirmed beside a backup");
            alone += 1;
        }
        p.exchange(out);
        p.h.ns_log_carries();
        let out = archive_and_step(&mut p.h);
        p.note(&out);
        p.exchange(out);
        let has = own_grant_of(&p.h, w1).is_some();
        grants += u32::from(has && !had);
        had = has;
        if p.h.core.lease.backups() != listed {
            listed = p.h.core.lease.backups().to_vec();
            listings += 1;
        }
    }
    assert!(alone > 0, "premise: the grant answered on this disk alone");
    assert_eq!((grants, had), (1, false), "one grant, and it ended");
    assert_eq!((listings, listed), (1, vec![2]), "listed once, for good");
    assert_eq!(p.h.core.stats.root_own_final_beside_backup, 0);
}

/// A row trimmed on the holder's word that the backup has not read in the log
/// is hidden, not gone; sent again, it is simply stored. Another row under its
/// number leaves the hidden one to be judged, and kept: the log lacks it.
#[test]
fn a_row_sent_again_below_the_trimmed_mark_loses_no_hidden_one() {
    for other in [false, true] {
        let mut p = Pair::new();
        let first = p.row(2);
        p.give_backup(first.clone());
        let tip = p.b.meta.backup_tail(1).unwrap().last().unwrap().last;

        // The holder says it shipped through the row; no segment reaches the
        // backup.
        let mut said = first.clone();
        match &mut said {
            PeerMsg::BackupAppend {
                from, through, txs, ..
            } => {
                (*from, *through) = (tip + 1, tip);
                txs.clear();
            }
            other => panic!("{other:?}"),
        }
        p.give_backup(said);
        assert!(p.b.meta.backup_tail(1).unwrap().is_empty());
        // (The holder's first row too: its segment did not reach the backup.)
        assert_eq!(p.b.meta.kept_aside_waiting().unwrap(), 2);

        let mut again = first.clone();
        if let (true, PeerMsg::BackupAppend { txs, .. }) = (other, &mut again) {
            for r in &mut txs[0].records {
                if let LogRecord::Completed { rid } = r {
                    rid.seq += 100;
                }
            }
        }
        // (A core that has heard of the shipping stores no row below it again;
        // one started anew goes by what the append says.)
        p.restart_backup();
        let sent = match &again {
            PeerMsg::BackupAppend { txs, .. } => txs.clone(),
            other => panic!("{other:?}"),
        };
        p.give_backup(again);
        assert_eq!(p.b.meta.backup_tail(1).unwrap(), sent, "other {other}");
        assert_eq!(p.b.meta.kept_aside_waiting().unwrap(), 1, "the first row");
        let kept = p.b.meta.kept_aside().unwrap();
        assert_eq!(kept.len(), usize::from(other), "{kept:?}");
    }
}

/// A change of node 1's journal as a backup stores it: a create with its request.
fn create_at(jseq: u64, request: u64) -> BackupTx {
    let rid = Rid {
        node: 1,
        incarnation: 1,
        seq: request,
    };
    BackupTx {
        records: vec![
            LogRecord::Create {
                parent: 1,
                name: format!("f{request}"),
                ino: 1000 + request,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::Completed { rid },
        ],
        ..row(jseq)
    }
}

/// Node 1 lost the end of its journal in a power cut and gives the numbers 5 and 6 again: the
/// backup holds 1..=8 of the old ones, the log gets 1..=4 of them and two other changes under 5
/// and 6. Every change of the backup's copy that the log lacks stays with the backup, stored or
/// kept aside, whatever comes first: the holder's word of what it shipped, the segment, the end
/// of the backup's role, or a restart between the two.
#[test]
fn a_number_given_again_after_a_power_loss_deletes_no_change() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Order {
        ThroughFirst,
        SegmentFirst,
        RoleEndsFirst,
        RestartBetween,
    }
    use Order::*;
    for order in [ThroughFirst, SegmentFirst, RoleEndsFirst, RestartBetween] {
        let mut b = Harness::new(2);
        let held: Vec<BackupTx> = (1..=8).map(|n| create_at(n, n)).collect();
        let send = |b: &mut Harness, from: u64, txs: Vec<BackupTx>, through: u64| {
            b.step(Event::Peer {
                from: 1,
                msg: PeerMsg::BackupAppend {
                    req: OpId(1),
                    epoch: 1,
                    holder: 1,
                    config_version: 2,
                    candidacy: 1,
                    from,
                    txs,
                    through,
                    sent_ms: 0,
                    expires_ms: 0,
                    clock: 0,
                },
            });
        };
        send(&mut b, 1, held.clone(), 0);
        assert_eq!(b.core.bk.acked, 8, "setup");

        let logged: Vec<BackupTx> = (1..=4)
            .map(|n| create_at(n, n))
            .chain((5..=6).map(|n| create_at(n, 100 + n)))
            .collect();
        let records: Vec<LogRecord> = logged.into_iter().flat_map(|t| t.records).collect();
        let rows: Vec<u64> = (1..=6).collect();
        let segment = crate::segment::encode(1, 1, 6, &rows, &[], &records).unwrap();
        let apply = |b: &mut Harness| {
            let now = b.clk();
            b.core
                .apply_incoming(now, 1, &segment, &b.meta, &mut Vec::new())
                .unwrap();
        };
        match order {
            ThroughFirst => {
                send(&mut b, 9, Vec::new(), 6);
                apply(&mut b);
            }
            SegmentFirst => {
                apply(&mut b);
                send(&mut b, 9, Vec::new(), 6);
            }
            RoleEndsFirst => {
                b.core.drop_ended_tail(&b.meta);
                apply(&mut b);
            }
            RestartBetween => {
                send(&mut b, 9, Vec::new(), 6);
                restart(&mut b);
                apply(&mut b);
            }
        }

        let kept = b.meta.aside_rids_for_tests().unwrap();
        let tail = b.meta.backup_tail(1).unwrap();
        let has = |want: &BackupTx| {
            let rid = want.records.iter().find_map(|r| match r {
                LogRecord::Completed { rid } => Some(*rid),
                _ => None,
            });
            tail.contains(want) || rid.is_some_and(|rid| kept.contains(&rid))
        };
        let lost: Vec<u64> = held[4..]
            .iter()
            .filter(|t| !has(t))
            .map(|t| t.first)
            .collect();
        assert_eq!(lost, Vec::<u64>::new(), "{order:?}: deleted");
    }
}

/// The new changes need not be as long as the old ones: any number of a stored change that the
/// segment has for another one tells. What lies below, and what the segment passes over, stays.
#[test]
fn a_change_of_another_length_under_a_stored_number_is_found() {
    type Spans = &'static [(u64, u64)];
    // (Stored; new in the log, the number that it ends at; stored after.)
    let cases: [(&str, Spans, Spans, u64, Spans); 6] = [
        ("longer", &[(3, 7), (8, 8)], &[(3, 4)], 4, &[]),
        ("shorter", &[(3, 4), (5, 6), (7, 7)], &[(3, 5)], 5, &[]),
        ("begins below", &[(3, 5), (6, 6)], &[(4, 4)], 4, &[]),
        ("ahead", &[(3, 4), (5, 7), (8, 8)], &[(5, 6)], 2, &[(3, 4)]),
        (
            "twice",
            &[(3, 4), (5, 6), (7, 8)],
            &[(3, 4), (7, 7)],
            4,
            &[],
        ),
        (
            "between",
            &[(3, 4), (7, 8)],
            &[(5, 6)],
            2,
            &[(3, 4), (7, 8)],
        ),
    ];
    for (case, stored, new, through, left) in cases {
        let span = |(first, last): (u64, u64), request| BackupTx {
            first,
            last,
            ..create_at(first, request)
        };
        let mut b = Harness::new(2);
        let logged = [create_at(1, 1), create_at(2, 2)];
        let old = stored.iter().map(|s| span(*s, s.0));
        let old: Vec<BackupTx> = logged.iter().cloned().chain(old).collect();
        assert!(b.meta.backup_append(1, &old).is_ok());
        let new: Vec<BackupTx> = new.iter().map(|s| span(*s, 100 + s.0)).collect();
        b.meta
            .set_backup_role(constellation_meta::BackupRole {
                holder: 1,
                epoch: 1,
                config_version: 2,
            })
            .unwrap();
        restart(&mut b);
        for (seq, txs, through) in [(1, &logged[..], 2), (2, &new[..], through)] {
            let rows: Vec<u64> = txs.iter().flat_map(|t| t.first..=t.last).collect();
            let records: Vec<LogRecord> = txs.iter().flat_map(|t| t.records.clone()).collect();
            let segment = crate::segment::encode(1, 1, through, &rows, &[], &records).unwrap();
            let now = b.clk();
            b.core
                .apply_incoming(now, seq, &segment, &b.meta, &mut Vec::new())
                .unwrap();
            // (An ordinary trim: the log has what is stored.)
            if seq == 1 {
                assert_eq!(b.meta.given_again_note().unwrap(), None, "{case}");
            }
        }
        let tail = b.meta.backup_tail(1).unwrap();
        let tail: Vec<(u64, u64)> = tail.iter().map(|t| (t.first, t.last)).collect();
        assert_eq!(tail, left, "{case}");
        let gone = stored.iter().filter(|s| !left.contains(s)).map(|s| s.0);
        let numbers: Vec<u64> = stored.iter().map(|s| s.0).collect();
        assert_eq!(
            aside_of_node_1(&b, &numbers),
            gone.collect::<Vec<_>>(),
            "{case}"
        );
        let found = u64::from(left.len() < stored.len());
        assert_eq!(b.core.stats.numbers_given_again, found, "{case}");
        let noted = b.meta.given_again_note().unwrap().map_or(0, |n| n.times);
        assert_eq!(noted, found, "{case}");
        if found == 1 {
            // What a claim would count: `Core::trim_stored` lowers `acked` and `stored` to the log
            // and the rows that it left, never below them.
            let reach = left.last().map_or(through, |s| s.1.max(through));
            assert_eq!(b.core.bk.acked, reach, "{case}");
            assert!(b.core.bk.stored <= reach, "{case}: {}", b.core.bk.stored);
        }
        // What node 2 says that it holds to the present node 1. In the case "ahead":
        // - the old 3..4 was sent by the bring-up before node 1's power cut;
        // - node 1 has another change under 3 and 4 now, which it holds back (so it shipped its
        //   new 5 ahead, with an end of 2) and has not sent;
        // - so node 2 may say 2 and not 4, though it stores the old 3..4: that counts for a
        //   claim only, as a change that was confirmed once.
        // `Core::on_backup_append` answers `min(acked, counted)`; `counted` rises only with rows of
        // this bring-up and what the log has. The flag ("count again from here") is not set: this
        // append begins right after what is counted.
        let said = send(&mut b, 2, through + 1, Vec::new(), through);
        assert_eq!(
            said,
            Some((through, false)),
            "{case}: only what the log has"
        );
        if left.contains(&(3, 4)) {
            // Now it sends that change: 4 is said, and it is the present one that is stored.
            let present = span((3, 4), 203);
            let said = send(&mut b, 2, 3, vec![present.clone()], through);
            assert_eq!(said.map(|s| s.0), Some(4), "{case}");
            assert_eq!(b.meta.backup_tail(1).unwrap(), [present], "{case}");
            assert_eq!(aside_of_node_1(&b, &numbers), numbers, "{case}");
        }
    }
}

/// Node 1 has shipped 3..=7 as other, shorter changes, whose appends were lost, said so, and sent
/// a new 8, which node 2 confirmed. Node 2 reads the first of the segments after a restart: the
/// old 3..=7, hidden by then, says nothing about 8.
#[test]
fn a_hidden_row_takes_no_later_change_along() {
    let mut b = Harness::new(2);
    let old = BackupTx {
        last: 7,
        ..create_at(3, 3)
    };
    let send = |b: &mut Harness, candidacy, from, txs: Vec<BackupTx>, through| {
        b.step(Event::Peer {
            from: 1,
            msg: PeerMsg::BackupAppend {
                req: OpId(1),
                epoch: 1,
                holder: 1,
                config_version: 2,
                candidacy,
                from,
                txs,
                through,
                sent_ms: 0,
                expires_ms: 0,
                clock: 0,
            },
        });
    };
    let logged = [create_at(1, 1), create_at(2, 2)];
    let held = logged.iter().cloned().chain([old]).collect();
    send(&mut b, 1, 1, held, 0);
    send(&mut b, 2, 8, vec![create_at(8, 108)], 7);
    assert_eq!(b.core.bk.acked, 8, "setup: confirmed");
    restart(&mut b);
    let new = [(3, 4), (5, 6), (7, 7)].map(|(first, last)| BackupTx {
        last,
        ..create_at(first, 100 + first)
    });
    let segments = [
        logged.iter().chain(&new[..1]).cloned().collect(),
        new[1..].to_vec(),
    ];
    for (seq, txs) in (1..).zip(segments) {
        let rows: Vec<u64> = txs.iter().flat_map(|t| t.first..=t.last).collect();
        let records: Vec<LogRecord> = txs.into_iter().flat_map(|t| t.records).collect();
        let through = rows[rows.len() - 1];
        let segment = crate::segment::encode(1, 1, through, &rows, &[], &records).unwrap();
        let now = b.clk();
        b.core
            .apply_incoming(now, seq, &segment, &b.meta, &mut Vec::new())
            .unwrap();
        assert_eq!(b.meta.backup_tail(1).unwrap(), [create_at(8, 108)]);
    }
    assert_eq!(aside_of_node_1(&b, &[3, 108]), [3]);
}

/// Of `requests`, those of node 1 that `b` keeps aside.
fn aside_of_node_1(b: &Harness, requests: &[u64]) -> Vec<u64> {
    let kept = b.meta.aside_rids_for_tests().unwrap();
    let rid = |seq| Rid {
        node: 1,
        incarnation: 1,
        seq,
    };
    let there = |seq: &u64| kept.contains(&rid(*seq));
    requests.iter().copied().filter(there).collect()
}

/// Node 1 says that it shipped 3 and 4 again. That hides none of the old rows, though node 2
/// can't count them by what it stored in this bring-up: only they tell, once the segment is here,
/// that the old 5 is of the journal that node 1 lost.
#[test]
fn the_holders_word_hides_no_old_row_that_is_not_counted() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Case {
        /// Not shown yet that the tail continues the log.
        Unproven,
        /// The old 5 lies past a gap between the stored rows.
        PastGap,
        /// The new 5 waits for 3 and 4, and node 2, which leaves, will not store it.
        Leaves,
        /// An append with a lower word arrives after it. Only the old 2 tells: 3 and 4 were a
        /// hole.
        Overtaken,
    }
    use crate::core::backup::HoldProof::{Joined, Unproven};
    for (case, numbers, hold) in [
        (Case::Unproven, vec![3, 4, 5], Unproven),
        (Case::PastGap, vec![1, 2, 3, 5], Joined),
        (Case::Leaves, vec![1, 2, 3, 4, 5], Joined),
        (Case::Overtaken, vec![1, 2, 5], Joined),
    ] {
        let mut b = Harness::new(2);
        let mut old: Vec<BackupTx> = numbers.iter().map(|n| create_at(*n, *n)).collect();
        if case == Case::Overtaken {
            old.insert(2, hole(3, 4));
        }
        b.meta.backup_append(1, &old).unwrap();
        let role = constellation_meta::BackupRole {
            holder: 1,
            epoch: 1,
            config_version: 2,
        };
        b.meta.set_backup_role(role).unwrap();
        restart(&mut b);
        assert_eq!(b.core.bk.hold, hold, "{case:?}: setup");
        if case == Case::Leaves {
            send(&mut b, 2, 5, vec![create_at(5, 105)], 0);
            assert_eq!(b.core.bk.held.len(), 1, "setup: 5 waits");
            b.core.dl.unmounting = true;
        }
        send(&mut b, 2, 5, Vec::new(), 4);
        let mut new = [1, 2, 103, 104];
        if case == Case::Overtaken {
            new[1] = 102;
            send(&mut b, 2, 3, vec![create_at(3, 103)], 2);
        }
        let txs = (1..).zip(new).map(|(n, request)| create_at(n, request));
        let records: Vec<LogRecord> = txs.flat_map(|t| t.records).collect();
        let segment = crate::segment::encode(1, 1, 4, &[1, 2, 3, 4], &[], &records).unwrap();
        let now = b.clk();
        b.core
            .apply_incoming(now, 1, &segment, &b.meta, &mut Vec::new())
            .unwrap();
        assert_eq!(b.meta.backup_tail(1).unwrap(), [], "{case:?}");
        let lost: Vec<u64> = numbers.into_iter().filter(|n| !new.contains(n)).collect();
        assert_eq!(aside_of_node_1(&b, &[1, 2, 3, 4, 5]), lost, "{case:?}");
    }
}

/// What is stored above a row that the log merely lacks stays: the segment has no change under
/// its number, which a later segment, `drop-held` or a hole in the journal explains.
#[test]
fn rows_above_a_number_the_segment_does_not_have_stay() {
    for retired in [false, true] {
        let mut b = Harness::new(2);
        let held: Vec<BackupTx> = (1..=7).map(|n| create_at(n, n)).collect();
        b.step(Event::Peer {
            from: 1,
            msg: PeerMsg::BackupAppend {
                req: OpId(1),
                epoch: 1,
                holder: 1,
                config_version: 2,
                candidacy: 1,
                from: 1,
                txs: held.clone(),
                through: 0,
                sent_ms: 0,
                expires_ms: 0,
                clock: 0,
            },
        });
        // Number 5 is passed: held back above the segment's end, or given up by `drop-held`.
        let mut records: Vec<LogRecord> =
            (held[..4].iter()).flat_map(|t| t.records.clone()).collect();
        // (One number for each record.)
        let mut rows: Vec<u64> = (held[..4].iter())
            .flat_map(|t| t.records.iter().map(|_| t.first))
            .collect();
        if retired {
            rows.push(8);
            records.push(LogRecord::DropHeld {
                ino: 1005,
                chunks: Vec::new(),
                rolled_back: vec![((1, 5), None)],
                fills: Vec::new(),
                queued: Vec::new(),
            });
        }
        let segment = crate::segment::encode(1, 1, 5, &rows, &[], &records).unwrap();
        let now = b.clk();
        b.core
            .apply_incoming(now, 1, &segment, &b.meta, &mut Vec::new())
            .unwrap();
        assert_eq!(
            b.meta.backup_tail(1).unwrap(),
            held[5..],
            "retired {retired}"
        );
        assert_eq!(b.core.stats.numbers_given_again, 0);
    }
}

// A holder that lost the end of its journal in a power cut takes its own lease again in the
// same epoch and gives the same numbers again. Its backup answers only for what this bring-up
// sent it. The cells below set up, in this order:
// - node 1 holds epoch 1 and node 2 is its listed backup; node 2 has node 1's rows;
// - "the power cut": a new process for node 1 whose journal ends below node 2's tail, with the
//   same lease, which already lists node 2 (so every row it has is one of that configuration),
//   and a later candidacy (the daemon mints it from the wall clock);
// - what node 1 says it shipped (`through`) is in the log;
// - node 2 is in node 1's roster and linked to it (a holder drops a listed backup that is
//   neither).

/// Node 2 is in the roster and linked, as far as node 1 knows.
fn link_up(h: &mut Harness) -> Vec<Action> {
    h.step(roster_ev(vec![1, 2], WaitMs(i64::MAX)));
    link(h, true)
}

/// What node 1 learns of its link to node 2.
fn link(h: &mut Harness, connected: bool) -> Vec<Action> {
    let link = crate::event::PeerLink {
        node: 2,
        connected,
        last_seen: Some(w(h.now)),
        rtt_ms: Some(1),
        since: connected.then_some(WaitMs(0)),
    };
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![link],
        lapses: 0,
    })
}

/// Node 1 holds epoch 1 with rows `shipped` (in the log) and `rest` (not uploaded), and node 2
/// is its listed backup with all of them. Each name is a change of its own request `seq` (its
/// place in the list, from 1).
fn backed_holder(shipped: &[&str], rest: &[&str]) -> Pair {
    let mut b = Harness::new(2);
    b.core.cfg.takeover_promise_check = false;
    let mut p = Pair {
        h: holder(1),
        b,
        second: None,
        answered: Vec::new(),
        swaps: Vec::new(),
        logged: (0, Vec::new()),
    };
    link_up(&mut p.h);
    p.journal_on_holder(shipped, rest);
    let out = reconfigure(&mut p.h, vec![2], Ok(()));
    p.exchange(out);
    p
}

impl Pair {
    /// Journals `shipped` and `rest` on node 1 and says that `shipped` is in the log.
    fn journal_on_holder(&mut self, shipped: &[&str], rest: &[&str]) {
        let mut tip = 0;
        for (seq, name) in (1..).zip(shipped.iter().chain(rest)) {
            let end = c1_journal(&self.h, name, seq);
            if seq <= shipped.len() as u64 {
                tip = end;
            }
        }
        if tip > 0 {
            let rows: Vec<u64> = (1..=tip).collect();
            self.h.core.note_shipped(&rows, tip);
            let txs = self.h.meta.journal_txs_from(1, usize::MAX).unwrap();
            let shipped = txs.into_iter().filter(|t| t.last <= tip);
            self.logged = (tip, shipped.flat_map(|t| t.records).collect());
        }
    }

    /// Node 1 is back after a power cut with `shipped` and `kept` only. It streams to node 2,
    /// which its lease lists, under `candidacy`.
    fn holder_restarts(&mut self, shipped: &[&str], kept: &[&str], candidacy: u64) {
        self.restart_holder(candidacy, |p| p.journal_on_holder(shipped, kept));
    }

    /// Node 1's process restarts with its journal whole: what it streams again is what it sent.
    fn holder_restarts_whole(&mut self, candidacy: u64) {
        let journal = std::mem::replace(&mut self.h, holder(2)).meta;
        self.restart_holder(candidacy, |p| {
            p.h.meta = journal;
            let rows: Vec<u64> = (1..=p.logged.0).collect();
            p.h.core.note_shipped(&rows, p.logged.0);
        });
    }

    /// The peer's `listed_at`, `committed` and candidacy are set here as
    /// `reconcile_peers_with_lease` sets them for a backup the lease lists.
    fn restart_holder(&mut self, candidacy: u64, journal: impl FnOnce(&mut Self)) {
        self.h = holder(2);
        self.answered.clear();
        // (Before the lease lists node 2: either of the two alone would drop it.)
        link_up(&mut self.h);
        self.h.core.ack.candidate = None;
        let lease = &mut self.h.core.lease.held.as_mut().unwrap().0;
        lease.backups = vec![2];
        lease.ack_policy = AckPolicy::Backup;
        let peer = self.h.core.ack.peers.get_mut(&2).unwrap();
        peer.candidacy = candidacy;
        peer.listed_at = Some(2);
        peer.committed = true;
        peer.sent_through = 0;
        peer.inflight.clear();
        // (The new configuration is seen before anything is journaled: no older one, without
        // node 2, stays open over the rows.)
        let _ = self.h.step(Event::Control {
            op: OpId(699),
            req: Control::Journaled,
        });
        let peer = self.h.core.ack.peers.get_mut(&2).unwrap();
        peer.sent_through = 0;
        peer.inflight.clear();
        journal(self);
        let out = self.h.step(Event::Control {
            op: OpId(700),
            req: Control::Journaled,
        });
        self.exchange(out);
        // (A heartbeat goes out and is answered before node 1 writes anything new.)
        self.h.advance(self.h.core.cfg.backup_heartbeat_ms);
        let out = self.h.step(Event::Control {
            op: OpId(701),
            req: Control::Journaled,
        });
        self.exchange(out);
    }

    /// S3 takes every lease write node 1 has out.
    fn answer_swaps(&mut self) {
        while let Some(op) = self.swaps.pop() {
            self.h.advance(10);
            let out = self.h.step(Event::S3 {
                op,
                result: S3Result::LeasePut(Ok(tag())),
            });
            self.note(&out);
            self.exchange(out);
        }
    }

    /// Everything node 1 journaled is in the log.
    fn upload(&mut self) {
        let tip = self.h.meta.journal_tip().unwrap();
        let rows: Vec<u64> = (1..=tip).collect();
        self.h.core.note_shipped(&rows, tip);
        let out = self.h.step(Event::Control {
            op: OpId(703),
            req: Control::Journaled,
        });
        self.note(&out);
        self.exchange(out);
    }

    /// Whether node 2's tail has a row of request `seq` of node 1.
    fn backup_has(&self, seq: u64) -> bool {
        let rid = self.h.rid(seq);
        let tail = self.b.meta.backup_tail(1).unwrap();
        tail.iter()
            .flat_map(|t| &t.records)
            .any(|r| matches!(r, LogRecord::Completed { rid: r } if *r == rid))
    }
}

/// b1. Node 1 is back with `a`, `b` (shipped) only and writes under the numbers of `x3`..`x5`,
/// which node 2 still holds: the new change is not confirmed before node 2 has it.
#[test]
fn a_change_under_a_reused_number_is_confirmed_only_if_the_backup_holds_it() {
    let mut p = backed_holder(&["a", "b"], &["x3", "x4", "x5"]);
    p.holder_restarts(&["a", "b"], &[], 2);
    let out = p.submit(13);
    let confirmed = p.answered.contains(&p.h.rid(13));
    assert!(
        !confirmed || p.backup_has(13),
        "confirmed, and node 2 does not have it"
    );
    p.exchange(out);
    assert!(p.answered.contains(&p.h.rid(13)), "confirmed");
    assert!(p.backup_has(13), "node 2 has it");
}

/// b2. Node 1 is back with `a`, `b` (shipped) and gives the numbers of `x3`..`x5`, which node 2
/// holds, to `f13` and `f14`. Then it is gone and node 2 takes over: `f13` and `f14` are in
/// force, none of `x3`..`x5` is, and node 2 keeps them aside. Node 2's single backup of the
/// epoch: the kept fetch (skipped here, `kept_fetch_skipped`) would ask it for copies only it
/// has.
#[test]
fn a_number_given_again_leaves_the_old_rows_out_of_a_takeover() {
    let mut p = backed_holder(&["a", "b"], &["x3", "x4", "x5"]);
    p.holder_restarts(&["a", "b"], &[], 2);
    for seq in [13, 14] {
        let out = p.submit(seq);
        p.exchange(out);
        assert!(p.answered.contains(&p.h.rid(seq)), "f{seq} is confirmed");
        assert!(p.backup_has(seq), "and node 2 has it");
    }
    assert_eq!(p.b.core.stats.numbers_given_again, 1, "said once");
    let note = p.b.meta.given_again_note().unwrap().expect("noted");
    assert_eq!((note.epoch, note.times), (1, 1));
    let watch = p.b.core.bk.watch_timer.expect("watching node 1");
    p.fail_over(watch);
    let here = |name: &str| p.b.meta.lookup(ROOT_INO, name).unwrap().is_some();
    for name in ["f13", "f14"] {
        assert!(here(name), "{name} is in force");
    }
    for name in ["x3", "x4", "x5"] {
        assert!(!here(name), "{name} is not applied over what came after it");
    }
    let aside = p.b.meta.aside_rids_for_tests().unwrap();
    for seq in [3, 4, 5] {
        assert!(aside.contains(&p.h.rid(seq)), "request {seq} is kept aside");
    }
}

/// b2, but `f13`'s append does not arrive: the way between the two nodes is cut after node 1 has
/// started again, or the append is lost. Node 1 uploads `f13` all the same and is gone before it
/// could take node 2 out of the lease, so node 2 is still the listed backup with all its rows.
/// The log takes `x3`'s number away from it, and `x4` and `x5` go with it. So it is if node 1 can
/// still say that it shipped the number before node 2 reads the log. What node 1 has sent after
/// `f13` stays, whether it arrives before or after that word, and if node 2 starts again.
#[test]
fn old_rows_above_a_number_the_log_has_for_another_change_are_not_shipped() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Heard {
        Nothing,
        Shipped,
        ShippedThenMore,
        MoreThenShipped,
    }
    use Heard::*;
    for heard in [Nothing, Shipped, ShippedThenMore, MoreThenShipped] {
        for restarts in [false, true] {
            let case = format!("{heard:?}, restarts {restarts}");
            let mut p = backed_holder(&["a", "b"], &["x3", "x4", "x5"]);
            p.holder_restarts(&["a", "b"], &[], 2);
            for seq in [3, 4, 5] {
                assert!(p.backup_has(seq), "node 2 has it still");
            }
            p.submit(13);
            assert!(!p.answered.contains(&p.h.rid(13)), "nothing is confirmed");
            let journal = p.h.meta.journal_txs_from(1, usize::MAX).unwrap();
            let tip = journal.last().unwrap().last;
            p.logged = (tip, journal.into_iter().flat_map(|t| t.records).collect());
            if heard == MoreThenShipped {
                // (Its answer is lost: with it, node 1 would send f13 again.)
                for (_, msg) in backup_traffic(&p.submit(14)) {
                    p.give_backup(msg);
                }
                assert!(!p.backup_has(14), "{case}: it waits for f13");
            }
            if heard != Nothing {
                p.h.core.note_shipped(&[tip], tip);
                p.h.core.ack.peers.get_mut(&2).unwrap().inflight.clear();
                p.h.advance(400);
                let out = p.h.step(Event::Control {
                    op: OpId(701),
                    req: Control::Journaled,
                });
                p.exchange(out);
            }
            if heard == ShippedThenMore {
                let out = p.submit(14);
                p.exchange(out);
            }
            let more = matches!(heard, ShippedThenMore | MoreThenShipped);
            assert_eq!(p.backup_has(14), more, "{case}");
            assert_eq!(p.answered.contains(&p.h.rid(14)), more, "{case}");
            let watch = match restarts {
                true => p.restart_backup(),
                false => p.b.core.bk.watch_timer.expect("watching node 1"),
            };
            p.fail_over(watch);
            let here = |name: &str| p.b.meta.lookup(ROOT_INO, name).unwrap().is_some();
            assert!(here("f13"), "{case}: what the log has is in force");
            assert_eq!(here("f14"), more, "{case}: confirmed, so it is in force");
            for name in ["x3", "x4", "x5"] {
                assert!(!here(name), "{case}: {name} is applied over a later one");
            }
            let aside = p.b.meta.aside_rids_for_tests().unwrap();
            for seq in [3, 4, 5] {
                assert!(aside.contains(&p.h.rid(seq)), "{case}: {seq} is kept aside");
            }
            // (Said by the process that finds it.)
            let found = p.b.core.stats.numbers_given_again;
            assert_eq!(found, u64::from(!(more && restarts)), "{case}");
        }
    }
}

/// b3. The same, with what node 1 sends again being what node 2 holds: nothing is kept aside,
/// nothing is said, and confirmations go on.
#[test]
fn a_resend_of_the_same_rows_is_no_number_given_again() {
    let mut p = backed_holder(&["a", "b"], &["x3", "x4"]);
    p.holder_restarts_whole(2);
    let out = p.submit(13);
    p.exchange(out);
    assert!(p.answered.contains(&p.h.rid(13)), "confirmed");
    assert!(p.backup_has(13) && p.backup_has(3) && p.backup_has(4));
    assert_eq!(p.b.core.stats.numbers_given_again, 0);
    assert_eq!(p.b.meta.given_again_note().unwrap(), None);
    assert!(p.b.meta.aside_rids_for_tests().unwrap().is_empty());
}

/// b1 with node 1's link to node 2 down when it writes: it removes node 2 from the lease, then
/// confirms once its change is in the log (node 2 is in the roster: no confirmation on node 1's
/// disk alone), and lists node 2 again once the link is back, which confirms from there on.
#[test]
fn a_change_after_a_power_cut_is_confirmed_with_the_link_down_and_back() {
    let mut p = backed_holder(&["a", "b"], &["x3", "x4", "x5"]);
    p.holder_restarts(&["a", "b"], &[], 2);
    p.h.advance(100);
    let out = link(&mut p.h, false);
    p.note(&out);
    let out = p.submit(13);
    p.exchange(out);
    assert!(
        !p.answered.contains(&p.h.rid(13)),
        "the removal is not in S3 yet, and node 2 does not have it"
    );
    p.answer_swaps();
    assert!(p.h.core.lease.backups().is_empty(), "node 2 removed");
    p.upload();
    assert!(p.answered.contains(&p.h.rid(13)), "confirmed by the log");

    // (Node 2 is brought up again once its link has been up for a while, and listed on a later
    // pass, when its answer is in.)
    for _ in 0..8 {
        if p.h.core.lease.backups() == [2] {
            break;
        }
        p.h.advance(1_000);
        let out = link(&mut p.h, true);
        p.note(&out);
        p.exchange(out);
        p.h.advance(100);
        let out = p.h.step(Event::Control {
            op: OpId(702),
            req: Control::Journaled,
        });
        p.note(&out);
        p.exchange(out);
        p.answer_swaps();
    }
    assert_eq!(p.h.core.lease.backups(), [2], "node 2 listed again");
    let out = p.submit(14);
    p.exchange(out);
    assert!(p.answered.contains(&p.h.rid(14)), "confirmed by node 2");
    assert!(p.backup_has(14), "node 2 has it");
}

/// A row of seq `seq` for request `rid` (only the request tells two apart).
fn change(seq: u64, rid: u64) -> BackupTx {
    BackupTx {
        first: seq,
        last: seq,
        records: row(rid).records,
        origin: (0, 0),
    }
}

fn hole(first: u64, last: u64) -> BackupTx {
    BackupTx {
        first,
        last,
        records: Vec::new(),
        origin: (0, 0),
    }
}

/// Node 1's append under `candidacy`; node 2's `(acked, fresh)`, `None` without an answer.
fn send(
    b: &mut Harness,
    candidacy: u64,
    from: u64,
    txs: Vec<BackupTx>,
    through: u64,
) -> Option<(u64, bool)> {
    let out = b.step(Event::Peer {
        from: 1,
        msg: PeerMsg::BackupAppend {
            req: OpId(1),
            epoch: 1,
            holder: 1,
            config_version: 2,
            candidacy,
            from,
            txs,
            through,
            sent_ms: 0,
            expires_ms: 0,
            clock: 0,
        },
    });
    sends(&out).into_iter().find_map(|(_, m)| match m {
        PeerMsg::BackupAck {
            acked,
            sealed: false,
            fresh,
            ..
        } => Some((*acked, *fresh)),
        _ => None,
    })
}

fn contents(b: &Harness) -> Vec<BackupTx> {
    b.meta.backup_tail(1).unwrap()
}

/// b4. The restarted holder's second append overtakes its first: its row is not counted
/// before the first is there.
#[test]
fn a_new_bring_up_counts_its_rows_in_order() {
    let mut b = Harness::new(2);
    let old = (1..=5).map(|s| change(s, s)).collect();
    assert_eq!(send(&mut b, 1, 1, old, 0), Some((5, true)));
    assert_eq!(
        send(&mut b, 2, 4, vec![change(4, 14)], 2),
        Some((2, true)),
        "row 3 of this bring-up is not there"
    );
    assert_eq!(send(&mut b, 2, 3, vec![change(3, 13)], 2), Some((4, false)));
    assert_eq!(contents(&b), [change(3, 13), change(4, 14)]);
}

/// b5. A row of the old process that waits for a gap is not stored by the new bring-up, and a
/// late append of the old bring-up is not answered.
#[test]
fn a_waiting_row_of_an_old_bring_up_is_not_stored() {
    let mut b = Harness::new(2);
    let old = (1..=3).map(|s| change(s, s)).collect();
    assert_eq!(send(&mut b, 1, 1, old, 0), Some((3, true)));
    assert_eq!(send(&mut b, 1, 5, vec![change(5, 5)], 0), Some((3, false)));
    assert_eq!(send(&mut b, 2, 4, vec![change(4, 14)], 3), Some((4, false)));
    assert_eq!(contents(&b), [change(4, 14)]);
    assert_eq!(send(&mut b, 1, 4, vec![change(4, 4)], 0), None, "late");
    assert_eq!(contents(&b), [change(4, 14)]);
}

/// b6. A hole of the old bring-up does not cover a row of the new one.
#[test]
fn a_new_row_is_stored_inside_a_hole_of_an_old_bring_up() {
    let mut b = Harness::new(2);
    let old = vec![change(1, 1), change(2, 2), hole(3, 5)];
    assert_eq!(send(&mut b, 1, 1, old, 0), Some((5, true)));
    let answer = send(&mut b, 2, 4, vec![change(4, 14)], 3);
    assert_eq!(
        contents(&b),
        [hole(3, 3), change(4, 14), hole(5, 5)],
        "the row is stored"
    );
    assert_eq!(answer, Some((4, false)));
    assert_eq!(seal(&mut b), Some((vec![3, 4, 5], 5)));
}

/// b7. Node 2 alone restarts while node 1 writes on: it is caught up again without being
/// dropped, every change is confirmed and nothing is kept aside; also when its first answer
/// is lost.
#[test]
fn a_restarted_backup_is_caught_up_again() {
    for lose_first in [false, true] {
        let mut p = Pair::new();
        for seq in [2, 3] {
            let out = p.submit(seq);
            p.exchange(out);
        }
        let _watch = p.restart_backup();
        let changes = p.swaps.len();
        if lose_first {
            let append = p.row(4);
            let answers = p.give_backup(append);
            assert!(!answers.is_empty(), "premise: answered");
            let out = p.submit(5);
            p.exchange(out);
        } else {
            let out = p.submit(4);
            p.exchange(out);
            let out = p.submit(5);
            p.exchange(out);
        }
        for seq in 2..=5 {
            let what = format!("lose_first {lose_first}: change {seq}");
            assert!(p.answered.contains(&p.h.rid(seq)), "{what} is confirmed");
            assert!(p.backup_has(seq), "{what} is at node 2");
        }
        assert_eq!(p.swaps.len(), changes, "node 2 is not dropped");
        assert_eq!(p.b.core.stats.numbers_given_again, 0);
        assert!(p.b.meta.aside_rids_for_tests().unwrap().is_empty());
    }
}

/// b8. Node 1's clock is behind after its restart, so its candidacy is smaller: node 2 follows
/// it.
#[test]
fn a_smaller_candidacy_is_followed() {
    let mut b = Harness::new(2);
    let rows = vec![change(1, 1), change(2, 2)];
    assert_eq!(send(&mut b, 3_600_000, 1, rows.clone(), 0), Some((2, true)));
    assert_eq!(send(&mut b, 10, 1, rows, 0), Some((2, false)));
    assert_eq!(send(&mut b, 10, 3, vec![change(3, 3)], 0), Some((3, false)));
    assert_eq!(contents(&b).len(), 3);
}
