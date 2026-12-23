//! Q-STICKY-LEAVE-HANG: the root of a sticky stream left and released the
//! lease, and nothing told the holder. A stream that never lapses sends no op
//! to a holder to learn it, and its unacknowledged rows wait for a root that
//! nobody acquires (`sticky-leave-root-self+settle+s3ack` seeds 1062, 1338).
//! A child of `tests`.

use super::ackfix::{accepted_to, forward, holder, log_carries, reply};
use super::*;
use constellation_meta::SubtreeKind;

/// The node-3 holder of a sticky stream whose root is node 1, with one row it
/// executed that the root never acknowledged, when `unacked`.
fn sticky_holder(unacked: bool) -> Harness {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    if unacked {
        let _ = forward(&mut h, dir, 2, (1, 500), "f");
        let d = &h.core.dl.mine[&7];
        assert!(
            d.executed > d.streamed_through,
            "no row waits for the root ({} executed, {} acknowledged)",
            d.executed,
            d.streamed_through
        );
    }
    h
}

/// The renewal timer of generation 7 fires and the renewal it sends fails at
/// the transport (the root is gone). The actions of both steps.
fn renewal_fails(h: &mut Harness) -> Vec<Action> {
    let id = h.core.dl.mine[&7].renew_timer.expect("no renewal timer");
    let mut out = h.step(Event::Timer { id });
    out.extend(poke(h));
    let req = renew_req(&out, 7).expect("no renewal sent");
    out.extend(h.step(Event::PeerFailed {
        req,
        to: 1,
        outage: true,
    }));
    out
}

/// The answer to lease read `op`: the lease of node 1, released when `freed`.
fn lease_read(h: &mut Harness, op: OpId, freed: bool) -> Vec<Action> {
    let mut body = lease_of(1, 1, h.now.0 + 30_000);
    body.released = freed;
    h.step(Event::S3 {
        op,
        result: S3Result::LeaseGet(Ok(Some((body, tag())))),
    })
}

/// The segments shipped in `seen`, decoded: the creates they carry.
fn shipped_creates(seen: &[S3Op]) -> usize {
    seen.iter()
        .filter_map(|r| match r {
            S3Op::SegmentPut { payload, .. } => {
                Some(crate::segment::decode(payload).expect("a segment").records)
            }
            _ => None,
        })
        .flatten()
        .filter(|r| matches!(r, LogRecord::Create { .. }))
        .count()
}

/// A holder of a stream that never lapses whose renewal fails at the
/// transport reads the lease, and one that finds the lease released, with a
/// row the root never acknowledged, acquires it.
#[test]
fn a_sticky_holder_with_an_unacknowledged_row_acquires_the_released_lease() {
    let mut h = sticky_holder(true);
    let reads = lease_gets(&renewal_fails(&mut h));
    assert_eq!(reads.len(), 1, "the failed renewal did not read the lease");
    lease_read(&mut h, reads[0], true);
    assert!(
        h.core.acquiring_for("delegate-rootless"),
        "no acquisition for the stranded row"
    );
}

/// The lease still names a live root: that is the root's to answer.
#[test]
fn a_sticky_holder_leaves_a_live_roots_lease_alone() {
    let mut h = sticky_holder(true);
    let reads = lease_gets(&renewal_fails(&mut h));
    assert_eq!(reads.len(), 1, "the failed renewal did not read the lease");
    lease_read(&mut h, reads[0], false);
    assert!(!h.core.acquiring());
}

/// No row waits for a root: the failed renewal reads nothing.
#[test]
fn a_sticky_holder_with_every_row_acknowledged_reads_no_lease() {
    let mut h = sticky_holder(false);
    let out = renewal_fails(&mut h);
    assert!(
        lease_gets(&out).is_empty(),
        "a stream with no row waiting for the root read the lease"
    );
}

/// A stealable stream lapses and its ops forward: the failed renewal reads
/// nothing.
#[test]
fn a_stealable_holders_failed_renewal_reads_no_lease() {
    let (mut h, _dir) = holder(SubtreeKind::Placed);
    let out = renewal_fails(&mut h);
    assert!(
        lease_gets(&out).is_empty(),
        "a stealable stream read the lease"
    );
}

/// A stopped stream (the root refused it, or its grant lapsed) is not the one
/// whose rows a new root could acknowledge: the lease read is not for it.
#[test]
fn a_stopped_sticky_stream_does_not_acquire_the_released_lease() {
    let mut h = sticky_holder(true);
    let reads = lease_gets(&renewal_fails(&mut h));
    assert_eq!(reads.len(), 1, "the failed renewal did not read the lease");
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    lease_read(&mut h, reads[0], true);
    assert!(!h.core.acquiring());
}

/// A stealable stream lapses and its ops forward and acquire as ops do: a
/// lease read it makes for want of a root, finding the lease released, does
/// not acquire for its rows.
#[test]
fn a_stealable_holder_does_not_acquire_for_its_rows() {
    let (mut h, dir) = holder(SubtreeKind::Placed);
    let _ = forward(&mut h, dir, 2, (1, 500), "f");
    let d = &h.core.dl.mine[&7];
    assert!(d.executed > d.streamed_through, "no row waits for the root");
    // The node knows no root: its stream tick reads the lease for one.
    h.core.lease.cached_holder = None;
    h.core.lease.last_seen = None;
    let reads = lease_gets(&poke(&mut h));
    assert_eq!(reads.len(), 1, "no lease read for want of a root");
    lease_read(&mut h, reads[0], true);
    assert!(!h.core.acquiring());
}

/// A renewal that fails after its stream stopped (the root refused it) reads
/// nothing: no new root could acknowledge its rows.
#[test]
fn a_stopped_sticky_streams_failed_renewal_reads_no_lease() {
    let mut h = sticky_holder(true);
    let id = h.core.dl.mine[&7].renew_timer.expect("no renewal timer");
    let mut out = h.step(Event::Timer { id });
    out.extend(poke(&mut h));
    let req = renew_req(&out, 7).expect("no renewal sent");
    h.core.dl.mine.get_mut(&7).expect("the stream").stopped = true;
    let out = h.step(Event::PeerFailed {
        req,
        to: 1,
        outage: true,
    });
    assert!(
        lease_gets(&out).is_empty(),
        "a stopped stream read the lease"
    );
}

/// Answers each S3 request in `out` the way a store holding `lease` would
/// (the acquisition's reads and its claim), until none is left. The requests
/// seen and every action taken.
fn drive_s3(h: &mut Harness, lease: &Lease, mut out: Vec<Action>) -> (Vec<S3Op>, Vec<Action>) {
    let (mut seen, mut all) = (Vec::new(), Vec::new());
    for _ in 0..40 {
        let upload = out.iter().find_map(|a| match a {
            Action::UploadDirtyChunks { op, .. } => Some(*op),
            _ => None,
        });
        if let Some(op) = upload {
            all.append(&mut out);
            out = h.step(Event::UploadsDone {
                op,
                result: UploadResult::Done { held: 0 },
            });
            continue;
        }
        let Some((op, req)) = s3_ops(&out)
            .into_iter()
            .find(|(_, r)| !matches!(r, S3Op::HeartbeatRead))
            .map(|(op, r)| (op, r.clone()))
        else {
            all.append(&mut out);
            return (seen, all);
        };
        all.append(&mut out);
        seen.push(req.clone());
        let result = match req {
            S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((lease.clone(), tag())))),
            S3Op::LeaseSwap { .. } | S3Op::LeaseCreate { .. } => S3Result::LeasePut(Ok(tag())),
            S3Op::SegmentPut { .. } => S3Result::SegmentPut(Ok(())),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            S3Op::InboxDrain { .. } => S3Result::InboxDrain(Ok(Vec::new())),
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected request: {other:?}"),
        };
        out = h.step(Event::S3 { op, result });
    }
    panic!("the acquisition never finished: {out:?}");
}

/// The released lease of node 1, as the store holds it after its leave.
fn released_lease(h: &Harness) -> Lease {
    let mut body = lease_of(1, 1, h.now.0 + 30_000);
    body.released = true;
    body
}

/// A holder whose renewal failed and whose lease read found the lease
/// released: the actions of the answer, which start the acquisition.
fn acquisition_started(h: &mut Harness) -> Vec<Action> {
    let reads = lease_gets(&renewal_fails(h));
    assert_eq!(reads.len(), 1, "the failed renewal did not read the lease");
    lease_read(h, reads[0], true)
}

/// The node a renewal of generation 7 sent in `out` goes to.
fn renewal_target(out: &[Action]) -> Option<NodeId> {
    sends(out).into_iter().find_map(|(to, m)| match m {
        PeerMsg::DelegRenew { gen: 7, .. } => Some(to),
        _ => None,
    })
}

/// Seeds 1062 and 1338, end to end: the acquisition claims the lease on a
/// fresh read of the store (a claim at epoch 2), the held row ships in the
/// node's own segment, and the peer's op waiting for it is answered as
/// committed; the stream ends with the claim.
#[test]
fn a_stranded_sticky_holder_takes_the_lease_ships_its_row_and_answers() {
    let mut h = sticky_holder(true);
    let freed = released_lease(&h);
    let out = acquisition_started(&mut h);
    let (seen, mut all) = drive_s3(&mut h, &freed, out);
    assert!(
        seen.iter().any(
            |r| matches!(r, S3Op::LeaseSwap { lease, .. } if lease.holder == 3 && lease.epoch == 2)
        ),
        "no claim of the lease: {seen:?}"
    );
    assert!(h.core.lease.held.is_some(), "the lease is not held");
    let (mut shipped, mut answered) = (0, false);
    let mine = lease_of(3, 2, h.now.0 + 10_000);
    for _ in 0..6 {
        let polls: Vec<TimerId> = all
            .iter()
            .filter_map(|a| match a {
                Action::SetTimer {
                    id,
                    kind: TimerKind::Poll,
                    ..
                } => Some(*id),
                _ => None,
            })
            .collect();
        h.advance(1000);
        let mut out = Vec::new();
        for id in polls {
            out.extend(h.step(Event::Timer { id }));
        }
        out.extend(poke(&mut h));
        let (seen, a) = drive_s3(&mut h, &mine, out);
        shipped += shipped_creates(&seen);
        answered |= matches!(reply(&a, 2, 500), Some((MutateOutcome::Accepted { .. }, _)));
        all = a;
    }
    assert!(answered, "the waiting op was never answered");
    assert_eq!(shipped, 1, "the row did not ship once");
    assert!(
        !h.core.dl.mine.contains_key(&7),
        "the stream outlived the claim"
    );
}

/// A peer takes the lease between this holder's read and its claim: the
/// acquisition reads the store itself (it does not trust the read that
/// started it), finds the lease live and claims nothing; the renewals go to
/// the winner (two stranded holders: the one that lost follows the other).
#[test]
fn a_holder_that_loses_the_race_for_the_lease_renews_with_the_winner() {
    let mut h = sticky_holder(true);
    let out = acquisition_started(&mut h);
    let winner = lease_of(2, 2, h.now.0 + 30_000);
    let (seen, _) = drive_s3(&mut h, &winner, out);
    // (It may ask the winner to hand the lease over: a write on the lease
    // the winner holds, still the winner's.)
    assert!(
        !seen.iter().any(|r| matches!(
            r,
            S3Op::LeaseSwap { lease, .. } | S3Op::LeaseCreate { lease } if lease.holder == 3
        )),
        "a claim against a live lease: {seen:?}"
    );
    assert!(
        seen.contains(&S3Op::LeaseGet),
        "no read of its own: {seen:?}"
    );
    assert!(h.core.lease.held.is_none());
    assert!(!h.core.acquiring());
    assert_eq!(h.core.root_node(), Some(2), "the winner is not the root");
    let id = h.core.dl.mine[&7].renew_timer.expect("no renewal timer");
    let mut out = h.step(Event::Timer { id });
    out.extend(poke(&mut h));
    assert_eq!(renewal_target(&out), Some(2), "the renewal goes elsewhere");
}

/// The old root had logged the row before it released the lease and the
/// answer to the peer never left this holder: the acquisition's tail reads
/// the log, whose segment carries the row as row `(7, 1)` of the stream and
/// answers the peer once (the row is not the holder's to ship again), and
/// the claim then ships nothing and answers nothing more.
#[test]
fn a_row_the_old_root_logged_is_answered_once_and_not_shipped_again() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let (_, ino) = forward(&mut h, dir, 2, (1, 500), "f");
    let freed = released_lease(&h);
    let out = acquisition_started(&mut h);
    let carried = log_carries(&mut h, 2, (dir, "f", ino), 1);
    assert!(accepted_to(&carried, 2, 500), "the log did not answer");
    let (_, mut all) = drive_s3(&mut h, &freed, out);
    let (mut shipped, mut again) = (0, 0);
    let mine = lease_of(3, 2, h.now.0 + 10_000);
    for _ in 0..6 {
        let polls: Vec<TimerId> = all
            .iter()
            .filter_map(|a| match a {
                Action::SetTimer {
                    id,
                    kind: TimerKind::Poll,
                    ..
                } => Some(*id),
                _ => None,
            })
            .collect();
        h.advance(1000);
        let mut out = Vec::new();
        for id in polls {
            out.extend(h.step(Event::Timer { id }));
        }
        out.extend(poke(&mut h));
        let (seen, a) = drive_s3(&mut h, &mine, out);
        shipped += shipped_creates(&seen);
        again += usize::from(reply(&a, 2, 500).is_some());
        all = a;
    }
    assert!(h.core.lease.held.is_some(), "the lease is not held");
    assert_eq!(again, 0, "the peer was answered twice");
    assert_eq!(shipped, 0, "the logged row shipped again");
}

/// The holder's process restarted after it wrote the row: it has executed
/// nothing since, and knows no root to stream to. A row that the log lacks
/// waits for a root all the same; with none, no lease is taken.
#[test]
fn a_restarted_sticky_holder_acquires_the_released_lease_for_a_row_the_log_lacks() {
    for logged in [false, true] {
        let mut h = sticky_holder(true);
        if logged {
            h.meta
                .note_log_idx(7, h.meta.delegate_idx(7).unwrap())
                .unwrap();
        }
        h.core = Core::new(h.core.config().clone());
        let mut out = Vec::new();
        h.core.delegation_sync(h.clk(), &h.meta, &mut out);
        out.extend(poke(&mut h));
        let d = &h.core.dl.mine[&7];
        assert!(d.non_stealable && !d.stopped, "setup: the stream goes on");
        let reads = lease_gets(&out);
        assert_eq!(reads.len(), 1, "a holder without a root reads the lease");
        lease_read(&mut h, reads[0], true);
        assert_eq!(
            h.core.acquiring_for("delegate-rootless"),
            !logged,
            "logged {logged}"
        );
    }
}

/// A failed acquisition (the store errs on its read) is asked for again by
/// the next failed renewal's read, a stream tick later.
#[test]
fn a_failed_acquisition_is_tried_again_by_a_later_read() {
    let mut h = sticky_holder(true);
    let out = acquisition_started(&mut h);
    let job_read = lease_gets(&out);
    assert_eq!(job_read.len(), 1, "the acquisition did not read the store");
    h.step(Event::S3 {
        op: job_read[0],
        result: S3Result::LeaseGet(Err(crate::event::S3Failure("timed out".into()))),
    });
    assert!(!h.core.acquiring(), "the failed acquisition goes on");
    h.advance(h.core.cfg.delegation_stream_tick_ms + 1);
    let reads = lease_gets(&renewal_fails(&mut h));
    assert_eq!(reads.len(), 1, "no later read of the lease");
    lease_read(&mut h, reads[0], true);
    assert!(h.core.acquiring_for("delegate-rootless"));
}

/// A root that crashed (its lease expired, not released): the read finds the
/// lease held, and a later read, once this node has watched it for a
/// lease's length, finds it claimable.
#[test]
fn an_expired_lease_is_acquired_once_its_ttl_has_passed() {
    let mut h = sticky_holder(true);
    let body = lease_of(1, 1, h.now.0 + 1_000);
    let read = |h: &mut Harness, op| {
        h.step(Event::S3 {
            op,
            result: S3Result::LeaseGet(Ok(Some((body.clone(), tag())))),
        })
    };
    let reads = lease_gets(&renewal_fails(&mut h));
    read(&mut h, reads[0]);
    assert!(!h.core.acquiring(), "a live lease was claimed");
    h.advance(h.core.cfg.ttl_ms * 2);
    let reads = lease_gets(&renewal_fails(&mut h));
    assert_eq!(reads.len(), 1, "no later read of the lease");
    read(&mut h, reads[0]);
    assert!(h.core.acquiring_for("delegate-rootless"));
}

/// A departed root that still answers, refusing the renewal without ending
/// the generation (it is not the lease holder any more): the refusal reads
/// the lease, and the read finds it released.
#[test]
fn a_refusing_departed_root_does_not_strand_the_holder() {
    let mut h = sticky_holder(true);
    let id = h.core.dl.mine[&7].renew_timer.expect("no renewal timer");
    let mut out = h.step(Event::Timer { id });
    out.extend(poke(&mut h));
    let req = renew_req(&out, 7).expect("no renewal sent");
    let mut refusal = renewed(&h, req, 7, 0);
    if let Event::Peer {
        msg: PeerMsg::DelegRenewed { ends, .. },
        ..
    } = &mut refusal
    {
        *ends = false;
    }
    let reads = lease_gets(&h.step(refusal));
    assert_eq!(reads.len(), 1, "the refusal did not read the lease");
    lease_read(&mut h, reads[0], true);
    assert!(h.core.acquiring_for("delegate-rootless"));
}

/// No lease object (a store that answers `None`): nothing to claim by this
/// path, and nothing breaks; a leave never removes the object (it marks it
/// released).
#[test]
fn a_store_with_no_lease_object_is_not_claimed_by_the_holder() {
    let mut h = sticky_holder(true);
    let reads = lease_gets(&renewal_fails(&mut h));
    h.step(Event::S3 {
        op: reads[0],
        result: S3Result::LeaseGet(Ok(None)),
    });
    assert!(!h.core.acquiring());
}

/// The answer of an unmount, S3 answering nothing: none of these nodes has a
/// lease to ship under, so nothing is asked of it.
fn unmount(h: &mut Harness) -> Result<(), String> {
    flush(h, Control::Shutdown)
}

fn flush(h: &mut Harness, req: Control) -> Result<(), String> {
    let stop = OpId(905);
    let mut out = h.step(Event::Control { op: stop, req });
    let uploads = out.iter().find_map(|a| match a {
        Action::UploadDirtyChunks { op, .. } => Some(*op),
        _ => None,
    });
    if let Some(op) = uploads {
        out = h.step(Event::UploadsDone {
            op,
            result: UploadResult::Done { held: 0 },
        });
    }
    out.iter()
        .find_map(|a| match a {
            Action::ControlDone { op, result } if *op == stop => Some(result.clone().map(|_| ())),
            _ => None,
        })
        .expect("not answered")
}

/// A node without the lease that still has rows the log lacks is not cleanly
/// unmounted: a sticky holder whose root is gone, a deposed root before its
/// recovery, and one after it, its rows queued for replay.
#[test]
fn an_unmount_that_leaves_rows_the_log_lacks_does_not_answer_clean() {
    let _lone = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
    let nodes = [
        ("a sticky holder without a root", sticky_holder(true)),
        ("deposed", op_submitted_while_deposed().0),
        (
            "deposed and recovered",
            deposed_with_stranded_rows(["x", "y"]).0,
        ),
    ];
    let mut clean = Vec::new();
    for (name, mut h) in nodes {
        let answer = unmount(&mut h);
        let left = h.meta.unshipped().unwrap();
        assert!(!left.own_is_empty(), "{name}: nothing left (vacuous)");
        if answer.is_ok() {
            clean.push(format!("{name}: {left}"));
        }
    }
    assert!(clean.is_empty(), "answered clean: {clean:#?}");
}

/// A leave's flush in the same state goes on: `leave` looks at the store after
/// every one and asks again.
#[test]
fn a_leaves_flush_without_the_lease_is_no_failure() {
    let mut h = sticky_holder(true);
    assert_eq!(flush(&mut h, Control::Flush), Ok(()));
    assert!(!h.meta.unshipped().unwrap().own_is_empty());
}

/// With nothing of its own left the answer is clean, lease or not; with a
/// journal or a replay queue that cannot be read it is not.
#[test]
fn an_unmount_without_the_lease_is_clean_when_nothing_is_left() {
    assert_eq!(unmount(&mut sticky_holder(false)), Ok(()));
    let mut h = sticky_holder(false);
    h.meta.fail_journal_emptiness_reads_for_tests(u32::MAX);
    assert!(unmount(&mut h).is_err(), "the journal cannot be read");
    let mut h = sticky_holder(false);
    constellation_meta::fail_reads_on_this_thread_for_tests("replay queue", 0, u32::MAX);
    let answer = unmount(&mut h);
    constellation_meta::fail_reads_on_this_thread_for_tests("replay queue", 0, 0);
    assert!(answer.is_err(), "the replay queue cannot be read");
}

/// What a holder did after `before` over `ms` in which nothing answers at the root (its
/// messages vanish: no transport failure) and no operation comes: every timer
/// fires when due, and the store holds `lease` at each time. An fsync that
/// waits for the bucket, when `waits`, is asked again a second after it
/// failed, as its caller does. The times (from the start) of the lease reads, and
/// of the first acquisition.
fn alone_with_a_silent_root(
    h: &mut Harness,
    mut before: Vec<Action>,
    waits: bool,
    ms: u64,
    lease: impl Fn(u64) -> Lease,
) -> (Vec<u64>, Option<u64>) {
    let (mut reads, mut asked, mut streamed) = (Vec::new(), 0, 0);
    for t in (0..ms).step_by(100) {
        let mut out = std::mem::take(&mut before);
        if waits && t % 1_000 == 0 && h.core.barriers.is_empty() {
            asked += 1;
            out.extend(h.step(Event::Control {
                op: OpId((1 << 50) + asked),
                req: Control::Barrier {
                    ino: None,
                    forwarded: true,
                },
            }));
        }
        let due: Vec<TimerId> = h
            .core
            .timers
            .iter()
            .filter(|(_, (_, at))| match at {
                TimerAt::Wait(w) => *w <= h.clk().wait,
                TimerAt::Honour(w) => *w <= h.clk().honour,
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            out.extend(h.step(Event::Timer { id }));
        }
        while !out.is_empty() {
            let mut next = Vec::new();
            for action in &out {
                match action {
                    Action::UploadDirtyChunks { op, .. } => {
                        next.extend(h.step(Event::UploadsDone {
                            op: *op,
                            result: UploadResult::Done { held: 0 },
                        }));
                    }
                    Action::SyncDelegStream { gen, through } => {
                        next.extend(h.step(Event::DelegStreamSynced {
                            gen: *gen,
                            through: *through,
                            ok: true,
                        }));
                    }
                    Action::Send {
                        msg: PeerMsg::DelegateStream { .. },
                        ..
                    } => streamed += 1,
                    Action::S3 { op, req } => {
                        let result = match req {
                            S3Op::LeaseGet => {
                                reads.push(t);
                                assert!(reads.len() < 1_000, "reads without a pause");
                                S3Result::LeaseGet(Ok(Some((lease(t), tag()))))
                            }
                            S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
                            other => panic!("unexpected request at {t}: {other:?}"),
                        };
                        next.extend(h.step(Event::S3 { op: *op, result }));
                    }
                    _ => {}
                }
            }
            if h.core.acquiring() {
                return (reads, Some(t));
            }
            out = next;
        }
        h.advance(100);
    }
    let rows = h.meta.delegate_idx(7).unwrap() > 0;
    assert_eq!(streamed > 1, rows, "{streamed} batches offered to the root");
    (reads, None)
}

/// The root died without a word, and its messages are lost, not refused: the
/// holder's rows wait for a root, an fsync waits for the rows, and no
/// operation comes that would look for one. The lease is seen once, and again
/// when it has run out. Without the fsync nothing is read.
#[test]
fn an_fsync_alone_finds_the_root_dead() {
    for kind in [SubtreeKind::Sticky, SubtreeKind::Placed] {
        for waits in [true, false] {
            let (mut h, dir) = holder(kind);
            let (out, _) = forward(&mut h, dir, 2, (1, 500), "f");
            let ttl = h.core.cfg.ttl_ms;
            let dead = lease_of(1, 1, h.now.0 + ttl as i64);
            let (reads, acquired) =
                alone_with_a_silent_root(&mut h, out, waits, 10 * ttl, |_| dead.clone());
            let what = format!("{kind:?}, waits {waits}: reads at {reads:?}");
            assert_eq!(acquired.is_some(), waits, "{what}");
            assert_eq!(reads.len(), if waits { 2 } else { 0 }, "{what}");
        }
    }
}

/// The root gave its lease back before it was gone: nothing has to run out, and
/// the fsync alone has its node take the lease at the first look.
#[test]
fn an_fsync_alone_takes_a_released_lease() {
    let (mut h, dir) = holder(SubtreeKind::Placed);
    let (out, _) = forward(&mut h, dir, 2, (1, 500), "f");
    let ttl = h.core.cfg.ttl_ms;
    let free = Lease {
        released: true,
        ..lease_of(1, 1, h.now.0 + ttl as i64)
    };
    let (reads, acquired) = alone_with_a_silent_root(&mut h, out, true, 10 * ttl, |_| free.clone());
    assert_eq!(reads.len(), 1, "reads at {reads:?}");
    assert!(acquired.is_some_and(|t| t < ttl), "acquired {acquired:?}");
}

/// A root that lives and renews its lease, out of this node's reach, keeps
/// it: one read per ttl. With every row acknowledged the fsync reads nothing.
#[test]
fn an_fsync_leaves_a_live_root_its_lease() {
    for unacked in [true, false] {
        let (mut h, dir) = holder(SubtreeKind::Sticky);
        let mut out = Vec::new();
        if unacked {
            out = forward(&mut h, dir, 2, (1, 500), "f").0;
        }
        let (start, ttl) = (h.now.0, h.core.cfg.ttl_ms);
        let (reads, acquired) = alone_with_a_silent_root(&mut h, out, true, 10 * ttl, |t| {
            lease_of(1, 1, start + (t + ttl) as i64)
        });
        assert_eq!(acquired, None, "claimed a lease that is renewed");
        let most = if unacked { 10 } else { 0 };
        assert!(reads.len() <= most, "unacked {unacked}: reads at {reads:?}");
        assert_eq!(reads.is_empty(), !unacked);
    }
}

/// As [`an_fsync_alone_finds_the_root_dead`] and
/// [`an_fsync_leaves_a_live_root_its_lease`], for an fsync that waits for a
/// write the root answered this node for, and whose row it never shipped.
#[test]
fn an_fsync_of_a_write_the_dead_root_answered_finds_it_dead() {
    for lives in [false, true] {
        let (mut h, _) = super::ackfix_barrier::requester_with_shadows(&["a"]);
        h.core.cfg.p2p = true;
        h.core.lease.cached_holder = Some(1);
        let (start, ttl) = (h.now.0, h.core.cfg.ttl_ms);
        let (reads, acquired) = alone_with_a_silent_root(&mut h, Vec::new(), true, 10 * ttl, |t| {
            lease_of(1, 1, start + (if lives { t } else { 0 } + ttl) as i64)
        });
        let what = format!("lives {lives}: reads at {reads:?}");
        assert_eq!(acquired.is_none(), lives, "{what}");
        assert!((2..=10).contains(&reads.len()), "{what}");
    }
}

/// The root took the holder's rows into its journal and died before it shipped
/// them: no row is unanswered, and the fsync waits for the log all the same.
#[test]
fn an_fsync_of_rows_the_dead_root_took_finds_it_dead() {
    let (mut h, dir) = holder(SubtreeKind::Sticky);
    let mut out = forward(&mut h, dir, 2, (1, 500), "f").0;
    out.extend(poke(&mut h));
    let mut offered = None;
    while offered.is_none() {
        let gen = 7;
        let through = h.meta.delegate_idx(gen).unwrap();
        out = h.step(Event::DelegStreamSynced {
            gen,
            through,
            ok: true,
        });
        offered = sends(&out).into_iter().find_map(|(_, m)| match m {
            PeerMsg::DelegateStream { req, round, .. } => Some((*req, *round, through)),
            _ => None,
        });
    }
    let (req, round, through) = offered.unwrap();
    out = h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::DelegateStreamAck {
            req,
            gen: 7,
            round,
            through,
            committed: 0,
            refused: false,
            archive_bound: false,
            committed_on_group: 0,
        },
    });
    assert_eq!(h.core.dl.mine[&7].streamed_through, through, "setup");
    let ttl = h.core.cfg.ttl_ms;
    let dead = lease_of(1, 1, h.now.0 + ttl as i64);
    let (reads, acquired) = alone_with_a_silent_root(&mut h, out, true, 10 * ttl, |_| dead.clone());
    assert!(acquired.is_some(), "reads at {reads:?}");
}

/// A read for an fsync that found the root alive is no demand of a later read:
/// with the fsync given up, a stealable holder leaves the released lease free.
#[test]
fn a_read_for_an_fsync_counts_once() {
    let (mut h, dir) = holder(SubtreeKind::Placed);
    let _ = forward(&mut h, dir, 2, (1, 500), "f");
    let mut out = Vec::new();
    h.core.fsync_seeks_root(h.clk(), &mut out);
    let reads = lease_gets(&out);
    assert_eq!(reads.len(), 1, "no read for the fsync");
    lease_read(&mut h, reads[0], false);
    h.core.lease.cached_holder = None;
    h.core.lease.last_seen = None;
    h.advance(h.core.cfg.ttl_ms);
    let reads = lease_gets(&poke(&mut h));
    assert_eq!(reads.len(), 1, "no lease read for want of a root");
    lease_read(&mut h, reads[0], true);
    assert!(!h.core.acquiring());
}

/// The root itself, and a node that is becoming it, look for no root, whatever
/// their fsyncs wait for.
#[test]
fn an_fsync_reads_no_lease_at_the_root_or_its_successor() {
    let mut root = Harness::new(1);
    let ttl = root.core.cfg.ttl_ms;
    let lease = lease_of(1, 1, root.now.plus(ttl).0);
    root.core.lease.adopt(root.clk(), lease, tag(), None);
    let mut successor = sticky_holder(true);
    let reads = lease_gets(&renewal_fails(&mut successor));
    lease_read(&mut successor, reads[0], true);
    assert!(root.core.lease.held.is_some() && successor.core.acquiring());
    for h in [&mut root, &mut successor] {
        h.advance(ttl);
        let mut out = Vec::new();
        h.core.fsync_seeks_root(h.clk(), &mut out);
        assert!(lease_gets(&out).is_empty());
    }
}
