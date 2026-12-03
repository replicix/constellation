//! W2 C3: the renewal's re-read runs beside the job slot, and the slot ships
//! meanwhile (ADR-64's liveness under slow lease reads).
//!
//! Fixture: a holder whose renewal swap lost the race for the lease object
//! (a waiter's `wanted_by` edit); the re-read of the object is out beside
//! the slot. A child of `tests` (it uses its `Harness` and helpers).

use super::*;
use crate::core::jobs::{JobReq, RenewLane};

/// An own create, submitted to the holder (journaled, unshipped).
fn submit_held(h: &mut Harness, seq: u64, name: &str) -> Vec<Action> {
    h.step(Event::Submit {
        policy: Policy::Client,
        rid: h.rid(seq),
        op: h.create(name),
        tag: Default::default(),
    })
}

/// [`submit_held`], answered at once.
fn submit(h: &mut Harness, seq: u64, name: &str) -> Vec<Action> {
    let out = submit_held(h, seq, name);
    assert!(
        matches!(
            replies(&out)[0].1,
            ClientReply::Outcome(MutateOutcome::Accepted { .. })
        ),
        "{out:?}"
    );
    out
}

/// The held tenure's body as a waiter's `wanted_by` edit leaves it: the
/// object the lost swap lost to, under another tag.
fn edited(h: &Harness) -> Lease {
    let mut l = h.core.lease.held.as_ref().expect("held").0.clone();
    l.wanted_by = vec![2];
    l
}

/// Node 2's claim of the lease at epoch 2.
fn successor(h: &Harness) -> Lease {
    let mut l = h.core.lease.held.as_ref().expect("held").0.clone();
    l.holder = 2;
    l.epoch = 2;
    l.config_version += 1;
    l
}

/// A holder with `rows` unshipped creates whose renewal swap, due after
/// `ms`, lost: the re-read is out beside the slot. Returns the re-read's op
/// and the actions of the conflict's step.
fn lose_after(h: &mut Harness, rows: u64, ms: u64) -> (OpId, Vec<Action>) {
    h.hold(1, None);
    for i in 1..=rows {
        submit(h, i, &format!("r{i}"));
    }
    h.advance(ms);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let poll = timers(&out, TimerKind::Poll)[0];
    let mut out = h.step(Event::Timer { id: poll });
    if let Some(op) = upload_in(&out) {
        out = h.step(Event::UploadsDone {
            op,
            result: UploadResult::Done { held: 0 },
        });
    }
    let (swap, _) = swap_in(&out).unwrap_or_else(|| panic!("no renewal swap in {out:?}"));
    let out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Err(CasFailure::Conflict)),
    });
    let reread = get_in(&out).expect("the lost swap is re-read");
    assert!(h.core.renew_lane_out(), "the lane is out: {out:?}");
    assert_eq!(h.core.stats.renew_rereads_beside_slot, 1);
    (reread, out)
}

fn lose(h: &mut Harness, rows: u64) -> (OpId, Vec<Action>) {
    lose_after(h, rows, 6_000)
}

fn upload_in(out: &[Action]) -> Option<OpId> {
    out.iter().find_map(|a| match a {
        Action::UploadDirtyChunks { op, .. } => Some(*op),
        _ => None,
    })
}

fn round(h: &mut Harness, out: &[Action]) -> Vec<Action> {
    poll_round(h, out)
}

/// Answer the S3 ops of `out` other than the re-read, empty (tails and gap
/// checks), until `stop` finds one it wants; the re-read stays unanswered.
/// Returns that op and every action seen.
fn until(
    h: &mut Harness,
    mut out: Vec<Action>,
    reread: OpId,
    stop: impl Fn(&S3Op) -> bool,
) -> (OpId, S3Op, Vec<S3Op>) {
    let mut seen: Vec<S3Op> = s3_ops(&out).into_iter().map(|(_, r)| r.clone()).collect();
    for _ in 0..12 {
        let next = s3_ops(&out)
            .into_iter()
            .find(|(op, r)| *op != reread && !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()));
        let Some((op, req)) = next else {
            break;
        };
        if stop(&req) {
            return (op, req, seen);
        }
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            other => panic!("unexpected {other:?} beside the re-read: {seen:?}"),
        };
        out = h.step(Event::S3 { op, result });
        seen.extend(s3_ops(&out).into_iter().map(|(_, r)| r.clone()));
    }
    panic!("the round never reached the wanted op: {seen:?}");
}

fn is_put(r: &S3Op) -> bool {
    matches!(r, S3Op::SegmentPut { .. })
}

fn count(out: &[Action], f: impl Fn(&S3Op) -> bool) -> usize {
    s3_ops(out).into_iter().filter(|(_, r)| f(r)).count()
}

fn count_ops(ops: &[S3Op], f: impl Fn(&S3Op) -> bool) -> usize {
    ops.iter().filter(|r| f(r)).count()
}

fn is_swap(r: &S3Op) -> bool {
    matches!(r, S3Op::LeaseSwap { .. })
}

fn is_get(r: &S3Op) -> bool {
    matches!(r, S3Op::LeaseGet)
}

/// T1. A row journaled while the re-read is out ships before the re-read's
/// answer: the segment PUT leaves beside it; the lane still reserves the
/// slot (no second swap, no second read) and the node stays the holder.
/// Fails on the parent: the round waits in `RenewReread`, nothing ships.
#[test]
fn a_round_ships_while_the_renewal_reread_is_out() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 1);
    let (put, _, seen) = until(&mut h, out, reread, is_put);
    assert_eq!(h.core.stats.ships_during_renew_reread, 1, "{seen:?}");
    assert_eq!(
        count_ops(&seen, is_swap),
        0,
        "a second swap beside the lane"
    );
    assert_eq!(count_ops(&seen, is_get), 1, "a second read beside the lane");
    assert!(h.core.renew_lane_out());
    let out = h.step(Event::S3 {
        op: put,
        result: S3Result::SegmentPut(Ok(())),
    });
    assert_eq!(
        constellation_meta::MetaStore::journal_len(&h.meta).unwrap(),
        0,
        "the row is in the log"
    );
    assert!(h.core.renew_lane_out(), "the PUT's landing ends nothing");
    assert_eq!(count(&out, is_swap), 0, "{out:?}");
    assert!(!h.core.lease().lost);
}

/// T1b (the shape of seed 427). A row journaled after the lane went out, with
/// no job in the slot: the round the row nudges starts, runs no renewal of
/// its own (single flight), and ships the row before the answer comes.
#[test]
fn a_row_journaled_beside_the_lane_ships_in_a_round_of_its_own() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    assert_eq!(h.core.job(), None);
    let out = submit(&mut h, 1, "late");
    let out = round(&mut h, &out);
    let (put, _, seen) = until(&mut h, out, reread, is_put);
    assert_eq!(count_ops(&seen, is_swap), 0, "a second swap: {seen:?}");
    assert_eq!(h.core.stats.ships_during_renew_reread, 1);
    h.step(Event::S3 {
        op: put,
        result: S3Result::SegmentPut(Ok(())),
    });
    assert_eq!(
        constellation_meta::MetaStore::journal_len(&h.meta).unwrap(),
        0,
        "the row is in the log before the re-read is answered"
    );
    assert!(h.core.renew_lane_out());
}

/// T2a. The re-read names another holder while that PUT is out: deposed;
/// the PUT's landing is the row's place in the log, and nothing is
/// acknowledged to a client after the abort.
#[test]
fn a_reread_that_finds_a_successor_deposes_with_a_put_out() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 1);
    let (put, _, _) = until(&mut h, out, reread, is_put);
    let theirs = successor(&h);
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((theirs, tag2())))),
    });
    assert!(h.core.lease().lost, "{out:?}");
    assert_eq!(h.core.stats.renew_lane_deposed, 1);
    assert!(
        !h.core.renew_lane_out(),
        "a deposed tenure reserves nothing"
    );
    let out = h.step(Event::S3 {
        op: put,
        result: S3Result::SegmentPut(Ok(())),
    });
    assert!(
        !out.iter().any(|a| matches!(
            a,
            Action::Reply {
                reply: ClientReply::Outcome(MutateOutcome::Accepted { .. }),
                ..
            }
        )),
        "an acknowledgement left after the deposition: {out:?}"
    );
}

/// T2b. The same with the PUT losing to the successor's marker: no retry
/// of the segment; the round ends and the round that recovers follows at
/// once (a poll armed for now), not at the idle poll.
#[test]
fn a_deposition_beside_a_conflicting_put_recovers_at_once() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 1);
    let (put, _, _) = until(&mut h, out, reread, is_put);
    let theirs = successor(&h);
    h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((theirs, tag2())))),
    });
    assert!(h.core.lease().lost);
    let mut out = h.step(Event::S3 {
        op: put,
        result: S3Result::SegmentPut(Err(CasFailure::Conflict)),
    });
    for _ in 0..6 {
        let Some((op, req)) = s3_ops(&out).first().map(|(o, r)| (*o, (*r).clone())) else {
            break;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            S3Op::SegmentPut { .. } => panic!("the lost segment is tried again: {out:?}"),
            other => panic!("unexpected {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
    }
    assert_eq!(h.core.job(), None, "the round ended: {out:?}");
    let poll = h.core.poll_timer.expect("a poll is armed");
    let (_, at) = h.core.timers[&poll];
    assert!(
        matches!(at, TimerAt::Wait(m) if m.0 <= h.clk().wait.0),
        "the recovery waits for the idle poll"
    );
    // That round recovers.
    let out = round(&mut h, &out);
    let (tail, req) = s3_ops(&out)[0];
    assert!(matches!(req, S3Op::SegmentRun { .. }), "{out:?}");
    h.step(Event::S3 {
        op: tail,
        result: S3Result::SegmentRun(Ok(Vec::new())),
    });
}

/// T2c. A deposition found with no job in the slot (the round ended before
/// the answer): a round is nudged at once.
#[test]
fn a_deposition_found_with_no_job_nudges_a_round() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    assert_eq!(h.core.job(), None, "the round ended beside the re-read");
    let theirs = successor(&h);
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((theirs, tag2())))),
    });
    assert!(h.core.lease().lost);
    assert!(
        !timers(&out, TimerKind::Poll).is_empty(),
        "no round nudged after the deposition: {out:?}"
    );
}

/// Answer the round's tails until it ends (the re-read stays out).
fn until_idle(h: &mut Harness, mut out: Vec<Action>, reread: OpId) {
    for _ in 0..12 {
        let next = s3_ops(&out)
            .into_iter()
            .find(|(op, r)| *op != reread && !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()));
        let Some((op, req)) = next else {
            return;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            other => panic!("unexpected {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
    }
}

/// T3. What waited behind the old `Phase::RenewReread` keeps waiting while
/// the lane is out, in order: no acquisition, handoff, flush or tail-to-head
/// starts, the lease CAS lanes of the backup set see a CAS in flight, and no
/// other lease op leaves. When the retry swap has landed they start.
/// Fails on the parent: nothing reserves the slot (the lane did not exist;
/// the equivalent is the phase, and these jobs started in the gaps).
#[test]
fn the_lane_keeps_every_other_job_waiting_in_order() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    assert_eq!(h.core.job(), None);
    assert!(
        h.core.lease_cas_in_flight(),
        "reconfigurations race the lane"
    );
    let queue = |h: &mut Harness, req: JobReq| {
        let mut out = Vec::new();
        h.core.enqueue_job(h.clk(), req, &h.meta, &mut out);
        out
    };
    let mut all = Vec::new();
    all.extend(queue(
        &mut h,
        JobReq::Acquire {
            reason: "fuse-acquire",
            ask_handoff: false,
        },
    ));
    let at = h.clk().wait;
    all.extend(queue(
        &mut h,
        JobReq::Handoff {
            req: OpId(41),
            from: 2,
            at,
        },
    ));
    all.extend(queue(&mut h, JobReq::TailToHead { control: OpId(42) }));
    all.extend(queue(
        &mut h,
        JobReq::Flush {
            control: OpId(43),
            stop: false,
        },
    ));
    assert_eq!(h.core.job(), None, "a job started beside the lane: {all:?}");
    assert_eq!(h.core.queued_jobs.len(), 4);
    assert!(
        s3_ops(&all).is_empty(),
        "an S3 op left beside the lane: {all:?}"
    );
    // The re-read shows our tenure and the swap is to be retried: the jobs
    // still wait for it, and a round (not them) goes first.
    let cur = edited(&h);
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((cur, tag2())))),
    });
    assert_eq!(h.core.job(), None, "{out:?}");
    assert!(h.core.renew_lane_out(), "the retry swap is still to come");
    assert!(matches!(h.core.renew_lane, Some(RenewLane::Retry { .. })));
    assert_eq!(h.core.queued_jobs.len(), 4);
    let out = round(&mut h, &out);
    let (swap, lease) = swap_in(&out).expect("the round's first op is the retry swap");
    assert!(!lease.released);
    assert!(h.core.lease_cas_in_flight());
    assert_eq!(h.core.queued_jobs.len(), 4);
    // The swap lands: the round ends, and the jobs start in order.
    let out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Ok(tag())),
    });
    assert!(!h.core.renew_lane_out());
    let started = h.core.job();
    assert!(
        started.is_some() || h.core.queued_jobs.len() < 4,
        "the held jobs never started: {out:?}"
    );
}

/// T3b. No marker, drain or gate opening while the lane is out: a takeover
/// gate with its marker still to ship waits for the lane's answer.
#[test]
fn no_gate_step_runs_beside_the_lane() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.core.lease.gate = Some(PendingGate {
        epoch: 1,
        takeover: true,
        marker_shipped: false,
        drained: false,
        fast_prev: false,
        backup_tail_epoch: None,
        shippable: false,
        fence_only: false,
    });
    // The lease is renewed at half its TTL; the swap loses.
    h.advance(6_000);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let mut out = round(&mut h, &out);
    let (swap, _) = swap_in(&out).unwrap_or_else(|| panic!("no renewal in {out:?}"));
    out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Err(CasFailure::Conflict)),
    });
    let reread = get_in(&out).expect("the lost swap is re-read");
    let mut seen: Vec<S3Op> = s3_ops(&out).into_iter().map(|(_, r)| r.clone()).collect();
    for _ in 0..8 {
        let next = s3_ops(&out)
            .into_iter()
            .find(|(op, r)| *op != reread && !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()));
        let Some((op, req)) = next else {
            break;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            other => panic!("a gate step beside the lane: {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
        seen.extend(s3_ops(&out).into_iter().map(|(_, r)| r.clone()));
    }
    assert!(
        h.core.lease.gate.is_some_and(|g| !g.marker_shipped),
        "the gate moved beside the lane: {seen:?}"
    );
    assert_eq!(
        count_ops(&seen, |r| matches!(r, S3Op::InboxDrain { .. })),
        0
    );
    assert_eq!(count_ops(&seen, is_put), 0, "a marker left beside the lane");
}

/// T3c. No idle release or handoff beside the lane: the idle holder a node
/// has wanted for long keeps the lease while the lane is out, and releases
/// once it ended.
#[test]
fn no_idle_release_beside_the_lane() {
    let mut h = Harness::new(1);
    let long_ago = WaitMs(h.now.0 - 1_000_000);
    h.hold(1, None);
    h.core.lease.wanted = vec![2];
    if let Some((held, _)) = h.core.lease.held.as_mut() {
        held.wanted_by = vec![2];
    }
    h.core.lease.wanted_since = Some(long_ago);
    h.core.lease.held_since = Some(long_ago);
    h.core.lease.last_write = long_ago;
    assert!(h.core.lease.wants_handoff(h.clk(), h.core.config()));
    h.advance(6_000);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let out = round(&mut h, &out);
    let (swap, _) = swap_in(&out).expect("the renewal swap");
    let mut out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Err(CasFailure::Conflict)),
    });
    let reread = get_in(&out).expect("re-read");
    let mut released = h.core.lease.releasing;
    for _ in 0..12 {
        let next = s3_ops(&out)
            .into_iter()
            .find(|(op, r)| *op != reread && !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()));
        let Some((op, req)) = next else {
            break;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            S3Op::LeaseSwap { lease, .. } => {
                released |= lease.released;
                S3Result::LeasePut(Ok(tag()))
            }
            other => panic!("unexpected {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
        released |= h.core.lease.releasing;
    }
    assert!(!released, "the round released beside the lane");
    assert!(h.core.renew_lane_out());
}

/// T5. The own-tenure answer makes the retry swap the slot's next op, on
/// the tag the answer adopted and flagged as the retry; its loss ends in the
/// final probe, whose answer is adopted and followed by no third swap. A
/// parked stale-lease answer is released at that adoption and nowhere
/// before.
#[test]
fn the_retry_swap_is_the_next_op_and_the_final_probe_ends_the_chain() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    // An answer held for a lease a fresh reading finds over (ADR-52); the
    // lease would release it as soon as it is renewed.
    let late = {
        let mut late = h.clk();
        late.wall = Ms(late.wall.0 + 20_000);
        late.honour = HonourMs(late.honour.0 + 20_000);
        late.wait = WaitMs(late.wait.0 + 20_000);
        late.boot.raw_ms += 20_000;
        late
    };
    h.core.set_clock(std::sync::Arc::new(move || late));
    let out = submit_held(&mut h, 1, "a");
    assert!(
        h.core.has_stale_lease_parks(),
        "no answer was held: {out:?}"
    );
    // A quarter of the TTL or less is left when the renewal goes out: no
    // segment starts beside the lane, so the row (and its park) stays.
    h.advance(7_600);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let out = round(&mut h, &out);
    let (swap, _) = swap_in(&out).expect("the renewal");
    let out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Err(CasFailure::Conflict)),
    });
    let reread = get_in(&out).expect("re-read");
    until_idle(&mut h, out, reread);
    assert_eq!(h.core.job_phase().as_deref(), Some("RenewLaneWait"));
    assert!(
        h.core.has_stale_lease_parks(),
        "the park was released at the lane's issue"
    );
    // Own tenure, a fresh tag: the swap is retried, the round's next op.
    let cur = edited(&h);
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((cur.clone(), tag2())))),
    });
    assert!(
        h.core.has_stale_lease_parks(),
        "the park was released early"
    );
    let (swap2, sent2) = s3_ops(&out)
        .first()
        .map(|(op, r)| (*op, (*r).clone()))
        .expect("the retry swap is the round's first op");
    let S3Op::LeaseSwap { tag: on, .. } = &sent2 else {
        panic!("not the retry swap: {sent2:?}");
    };
    assert_eq!(*on, tag2(), "the retry is on the tag the re-read adopted");
    assert!(h.core.renew_lane.is_none(), "the retry was issued");
    // The retry loses too: the final probe, then no third swap.
    let out = h.step(Event::S3 {
        op: swap2,
        result: S3Result::LeasePut(Err(CasFailure::Conflict)),
    });
    let probe = get_in(&out).expect("the second loss is probed");
    assert!(matches!(
        h.core.renew_lane,
        Some(RenewLane::Reread {
            final_probe: true,
            ..
        })
    ));
    until_idle(&mut h, out, probe);
    assert!(h.core.has_stale_lease_parks());
    // (The object the final probe reads is a longer lease than the held
    // one: what releases the park is its adoption.)
    let mut cur2 = cur;
    cur2.wanted_by = vec![2, 3];
    cur2.expires_unix_ms = h.now.plus(60_000).0;
    cur2.holder_expires_ms = h.now.plus(60_000).0;
    cur2.holder_wait_ms = h.now.plus(60_000).0;
    let out = h.step(Event::S3 {
        op: probe,
        result: S3Result::LeaseGet(Ok(Some((cur2, tag3())))),
    });
    assert_eq!(count(&out, is_swap), 0, "a third swap: {out:?}");
    assert!(h.core.renew_lane.is_none());
    assert_eq!(h.core.lease.held.as_ref().unwrap().1, tag3());
    assert!(
        !h.core.has_stale_lease_parks(),
        "the final probe's adoption releases the park"
    );
    assert_eq!(h.core.stats.renew_rereads_beside_slot, 2);
}

/// A third version of the lease object's tag.
fn tag3() -> replicix_objcas::LeaseTag {
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    rt.block_on(async {
        let store = std::sync::Arc::new(object_store::memory::InMemory::new());
        let leases = LeaseStore::new(store, "p0", LeaseMode::Cas);
        let first = Lease::granted("p0", 1, 1, 1000);
        let t = leases.try_create(&first).await.unwrap();
        let t = leases.try_swap(&first, &t).await.unwrap();
        leases.try_swap(&first, &t).await.unwrap()
    })
}

/// T6 (seed 458's shape). A reconfiguration's CAS landed beside the lane:
/// the read, served before it, is read again, and adopted only when it was
/// sent after the held body was taken.
#[test]
fn a_reread_served_before_a_landed_cas_is_read_again_beside_the_slot() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.core.lease.held.as_mut().unwrap().0.config_version = 5;
    let older = h.core.lease.held.as_ref().unwrap().0.clone();
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    let mut newer = older.clone();
    newer.config_version = 6;
    h.core.lease.renewed(h.clk(), newer, tag2());
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((older.clone(), tag())))),
    });
    assert_eq!(count(&out, is_swap), 0, "renewed on an older body: {out:?}");
    let again = get_in(&out).expect("read again");
    assert_eq!(h.core.stats.renew_lane_stale_reads, 1);
    assert_eq!(h.core.lease.held.as_ref().unwrap().0.config_version, 6);
    assert!(h.core.renew_lane_out());
    // Sent after the held body was taken and still older: that body was not
    // S3's; adopted, and the swap goes on.
    h.step(Event::S3 {
        op: again,
        result: S3Result::LeaseGet(Ok(Some((older, tag())))),
    });
    assert_eq!(h.core.lease.held.as_ref().unwrap().0.config_version, 5);
    assert!(matches!(h.core.renew_lane, Some(RenewLane::Retry { .. })));
}

/// T7. A late answer of a lane whose tenure ended is dropped: the node was
/// deposed by another path and re-acquired at a higher epoch; the old
/// epoch's body (this node, epoch 1) neither adopts nor deposes.
#[test]
fn a_late_lane_answer_after_a_new_tenure_is_dropped() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    let mut out = Vec::new();
    h.core.deposed(h.clk(), 2, 2, 1, &h.meta, &mut out);
    assert!(
        !h.core.renew_lane_out(),
        "a deposed tenure reserves nothing"
    );
    // Recovered, and held again at epoch 3.
    h.core.lease.lost = false;
    h.hold(3, None);
    assert!(
        !h.core.renew_lane_out(),
        "the new tenure inherits the old lane"
    );
    let gen = h.core.lease.held_gen();
    let old = {
        let mut l = h.core.lease.held.as_ref().unwrap().0.clone();
        l.epoch = 1;
        l
    };
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((old, tag2())))),
    });
    assert_eq!(h.core.lease.held_gen(), gen, "the late body was adopted");
    assert_eq!(h.core.lease.held.as_ref().unwrap().0.epoch, 3);
    assert!(!h.core.lease().lost, "the late body deposed the new tenure");
    assert_eq!(h.core.stats.renew_lane_late_answers, 1, "{out:?}");
    assert_eq!(h.core.stats.renew_lane_deposed, 0);
}

/// T8. A quarter of the TTL or less left with the lane out: no segment
/// starts beside the re-read (the retry swap must not wait behind a slow
/// PUT); the round waits for the answer, and then the retry swap is its
/// first op, before the segment.
#[test]
fn no_segment_starts_beside_the_reread_inside_the_last_quarter() {
    let mut h = Harness::new(1);
    let (reread, out) = lose_after(&mut h, 1, 7_600);
    let left = h
        .core
        .lease
        .honour_left_ms(h.clk(), h.core.config())
        .unwrap();
    assert!(left <= (h.core.config().ttl_ms / 4) as i64, "{left}");
    let mut seen: Vec<S3Op> = s3_ops(&out).into_iter().map(|(_, r)| r.clone()).collect();
    let mut out = out;
    for _ in 0..8 {
        let next = s3_ops(&out)
            .into_iter()
            .find(|(op, r)| *op != reread && !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()));
        let Some((op, req)) = next else {
            break;
        };
        let result = match req {
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            other => panic!("a segment beside the re-read in the last quarter: {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
        seen.extend(s3_ops(&out).into_iter().map(|(_, r)| r.clone()));
    }
    assert_eq!(count_ops(&seen, is_put), 0);
    assert_eq!(h.core.stats.renew_ships_held_by_quarter, 1, "{seen:?}");
    assert_eq!(h.core.job_phase().as_deref(), Some("RenewLaneWait"));
    let cur = edited(&h);
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((cur, tag2())))),
    });
    let ops = s3_ops(&out);
    assert!(
        matches!(ops.first().map(|(_, r)| r), Some(S3Op::LeaseSwap { .. })),
        "the retry swap is not the round's next op: {out:?}"
    );
}

/// T4. A takeover gate waiting for its inbox drain, the renewal due, the
/// swap lost, the lane out: the drain's renewal clock (`GateDrainRenew`)
/// issues no second swap and the pair does not spin at zero delay; the gate
/// stays pending and the drain is not read again. When the lane has landed,
/// the clock is armed again.
#[test]
fn the_gate_drain_renewal_clock_honours_the_lane() {
    let mut h = Harness::new(1);
    let ttl = h.core.cfg.ttl_ms;
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        JobReq::Acquire {
            reason: "test",
            ask_handoff: false,
        },
        &h.meta,
        &mut out,
    );
    let (get, _) = s3_ops(&out)[0];
    let out = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(None)),
    });
    let (create, _) = s3_ops(&out)[0];
    let out = h.step(Event::S3 {
        op: create,
        result: S3Result::LeasePut(Ok(tag())),
    });
    let (drain, req) = s3_ops(&out)[0];
    assert!(
        matches!(req, S3Op::InboxDrain { below_epoch: 1 }),
        "{req:?}"
    );
    let fire_due = |h: &mut Harness| -> Vec<Action> {
        let now = h.clk();
        let due: Vec<TimerId> = h
            .core
            .timers
            .iter()
            .filter(|(_, (_, at))| match at {
                TimerAt::Honour(m) => m.0 <= now.honour.0,
                TimerAt::Wait(m) => m.0 <= now.wait.0,
            })
            .map(|(id, _)| *id)
            .collect();
        let mut all = Vec::new();
        for id in due {
            all.extend(h.step(Event::Timer { id }));
        }
        all
    };
    let mut swaps = 0;
    let mut drains = 0;
    let mut actions = 0;
    let mut lane_read = None;
    let mut elapsed = 0;
    while elapsed < ttl * 9 / 10 {
        h.advance(100);
        elapsed += 100;
        let mut pending = fire_due(&mut h);
        for _ in 0..20 {
            actions += pending.len();
            drains += count(&pending, |r| matches!(r, S3Op::InboxDrain { .. }));
            if let Some(op) = upload_in(&pending) {
                pending = h.step(Event::UploadsDone {
                    op,
                    result: UploadResult::Done { held: 0 },
                });
                continue;
            }
            if let Some(read) = get_in(&pending) {
                lane_read = Some(read);
            }
            let Some((op, _)) = swap_in(&pending) else {
                // Other S3 ops of the round (tails, gap checks): empty.
                let next = s3_ops(&pending)
                    .into_iter()
                    .find(|(o, r)| Some(*o) != lane_read && !matches!(r, S3Op::HeartbeatRead))
                    .map(|(o, r)| (o, r.clone()));
                let Some((op, req)) = next else {
                    break;
                };
                let result = match req {
                    S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                    S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                    S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
                    S3Op::InboxDrain { .. } => break,
                    other => panic!("unexpected {other:?}"),
                };
                pending = h.step(Event::S3 { op, result });
                continue;
            };
            swaps += 1;
            pending = h.step(Event::S3 {
                op,
                result: S3Result::LeasePut(Err(CasFailure::Conflict)),
            });
        }
        assert!(
            h.core.lease.gate.is_some(),
            "the gate opened before its drain ran"
        );
    }
    assert_eq!(swaps, 1, "a second swap beside the lane");
    assert_eq!(drains, 0, "the drain was read again");
    assert!(
        lane_read.is_some() && h.core.renew_lane_out(),
        "no lane was out"
    );
    assert!(actions < 200, "the renewal clock spins: {actions} actions");
    assert!(
        h.core.gate_drain_renew_in_ms(h.clk()).is_none(),
        "the drain's renewal clock ignores the lane"
    );
    // The lane lands (own tenure): the clock answers again, and the gate
    // still waits for its drain.
    let cur = edited(&h);
    h.step(Event::S3 {
        op: lane_read.unwrap(),
        result: S3Result::LeaseGet(Ok(Some((cur, tag2())))),
    });
    assert!(h.core.gate_drain_renew_in_ms(h.clk()).is_some());
    assert!(h.core.lease.gate.is_some());
    let _ = drain;
}

/// T9. A retry swap the round did not issue (it ended first) is not kept:
/// the lane ends with that round, and the jobs it held back start.
#[test]
fn a_retry_the_round_did_not_issue_does_not_hold_the_jobs_back() {
    let mut h = Harness::new(1);
    let (reread, out) = lose(&mut h, 0);
    until_idle(&mut h, out, reread);
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        JobReq::TailToHead { control: OpId(42) },
        &h.meta,
        &mut out,
    );
    let cur = edited(&h);
    h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Ok(Some((cur, tag2())))),
    });
    assert!(matches!(h.core.renew_lane, Some(RenewLane::Retry { .. })));
    // The round that follows ends at its upload pass, with no renewal.
    let poll = h.core.poll_timer.expect("a poll is armed");
    let out2 = h.step(Event::Timer { id: poll });
    let upload = upload_in(&out2).expect("the round uploads first");
    let out = h.step(Event::UploadsDone {
        op: upload,
        result: UploadResult::Skip,
    });
    assert!(
        h.core.renew_lane.is_none(),
        "the unissued retry is kept: {out:?}"
    );
    assert_eq!(
        h.core.job(),
        Some(JobKind::TailToHead),
        "the held job did not start: {out:?}"
    );
}

/// S1 (review). The lane's re-read fails with the round waiting in
/// `RenewLaneWait` near the margin: as when the slot's own read failed, the
/// round ends reporting the failure (`RoundDone { failed }`, the driver's S3
/// away signal) and a round follows at once, which swaps again; the renewal
/// does not wait for an idle poll. Fails on the parent of the fix: the round
/// ends with no failure and no round is nudged.
#[test]
fn a_failed_lane_read_fails_the_round_and_renews_at_once() {
    let mut h = Harness::new(1);
    let (reread, out) = lose_after(&mut h, 1, 7_600);
    until_idle(&mut h, out, reread);
    assert_eq!(h.core.job_phase().as_deref(), Some("RenewLaneWait"));
    let out = h.step(Event::S3 {
        op: reread,
        result: S3Result::LeaseGet(Err(crate::event::S3Failure("timed out".into()))),
    });
    // The round goes on shipping what it held back; the failure is
    // reported when it ends.
    let (put, _) = s3_ops(&out)
        .into_iter()
        .find(|(_, r)| is_put(r))
        .map(|(op, r)| (op, r.clone()))
        .expect("the held segment goes out");
    let out = h.step(Event::S3 {
        op: put,
        result: S3Result::SegmentPut(Ok(())),
    });
    // The renewal goes out in that same round, with no wait for a poll.
    let (swap, _) =
        swap_in(&out).unwrap_or_else(|| panic!("no swap after the failed read: {out:?}"));
    assert_eq!(h.core.stats.renew_lane_read_errors, 1);
    let out = h.step(Event::S3 {
        op: swap,
        result: S3Result::LeasePut(Ok(tag2())),
    });
    // The round ends reporting the failed read (the driver's S3-away
    // signal), and a round follows at once.
    assert!(
        out.iter()
            .any(|a| matches!(a, Action::RoundDone { failed: Some(_) })),
        "the round did not report the failure: {out:?}"
    );
    assert!(
        out.iter().any(|a| matches!(
            a,
            Action::SetTimer {
                after_ms: 0,
                kind: TimerKind::Poll,
                ..
            }
        )),
        "no round follows at once: {out:?}"
    );
}
