//! A requester that was away for longer than the outcomes are kept: the
//! answer it had is not in its log yet, its floor covers the rid, and the
//! holder has dropped the outcome. A child of `tests` (its `Harness`).

use super::*;

/// How the requester was away.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Away {
    /// Suspended: its wait clock stood still.
    Asleep,
    /// Awake, with neither peers nor S3: its timers ran.
    CutOff,
}

/// Where the requester has the op when it goes away.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Has {
    /// A shadow of the answer of a designee, whose generation it knows.
    Shadow,
    /// (With a floor from a version that did not pin it.) An acknowledged op of its own in the replay queue, which the holder
    /// has just run: the answer did not arrive. It was deposed while the op's
    /// row was held back (an upload was pending) and a later row of its floor
    /// had shipped.
    Queued,
}

/// Which of the requester's messages arrive, and whether answers come back.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Link {
    Cut,
    OneWay,
    Up,
}

/// Who holds the lease when the requester is back.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Holder {
    /// The one that ran the op.
    Same,
    /// Another node that applied the log and trimmed it: it never heard the
    /// requester, and knows the floor from the log alone.
    Tailed,
    /// A node that loaded a commit from after the trim.
    Bootstrapped,
}

/// The designee's generation.
const GEN: u64 = 7;

const HOUR: u64 = 3_600_000;

fn set(value: &str) -> MutateOp {
    MutateOp::SetXattr {
        ino: ROOT_INO,
        name: "user.v".into(),
        value: value.into(),
        mode: 0,
    }
}

fn value(h: &Harness) -> String {
    let value = h.meta.get_xattr(ROOT_INO, "user.v").unwrap().unwrap();
    String::from_utf8(value).unwrap()
}

/// `op` as the requester's `seq`, through the holder; its answer is not
/// committed yet, and with `gen` that of the generation's non-stealable
/// designee.
fn write(holder: &mut Harness, requester: &mut Harness, seq: u64, op: MutateOp, by: u64) {
    let rid = requester.rid(seq);
    let out = requester.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let sent = sends(&out);
    let [(1, request)] = sent.as_slice() else {
        panic!("expected one forward to node 1: {out:?}")
    };
    let answer = holder.step_archived(Event::Peer {
        from: 2,
        msg: (*request).clone(),
    });
    let mut reply = sends(&answer)
        .into_iter()
        .find(|(to, m)| *to == 2 && matches!(m, PeerMsg::MutateReply { .. }))
        .expect("a reply")
        .1
        .clone();
    if let PeerMsg::MutateReply {
        outcome,
        committed,
        gen,
        non_stealable,
        ..
    } = &mut reply
    {
        assert!(matches!(outcome, MutateOutcome::Accepted { .. }));
        *committed = false;
        *gen = by;
        *non_stealable = by != 0;
    }
    requester.step(Event::Peer {
        from: 1,
        msg: reply,
    });
}

trait Designated {
    fn make_designated(&mut self);
}

impl Designated for Harness {
    /// The log this node has applied designates a subtree under [`GEN`].
    fn make_designated(&mut self) {
        let ino = self.meta.allocate_ino(ROOT_INO).unwrap();
        let mkdir = LogRecord::Mkdir {
            parent: ROOT_INO,
            name: "designated".into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        let kind = constellation_meta::SubtreeKind::Designated;
        let records = [mkdir, LogRecord::delegate_one(3, GEN, ino, kind)];
        crate::replica::Replica::apply_segment(&self.meta, 1, 1, 0, &[], &[], &records).unwrap();
    }
}

/// Fire the requester's timers that are due, in the order of their
/// deadlines. Its S3 requests get no answer.
fn fire_due(holder: &mut Harness, requester: &mut Harness, link: Link, sent: &mut Vec<Rid>) {
    for _ in 0..200 {
        let clk = requester.clk();
        let due = requester
            .core
            .timers
            .iter()
            .filter_map(|(id, (_, at))| {
                let left = match at {
                    TimerAt::Wait(at) => at.since(clk.wait),
                    TimerAt::Honour(at) => at.since(clk.honour),
                };
                (left <= 0).then_some((left, *id))
            })
            .min();
        let Some((_, id)) = due else { return };
        let mut out = requester.step(Event::Timer { id });
        while !out.is_empty() {
            let mut answers = Vec::new();
            for (to, msg) in sends(&out) {
                if to != 1 || link == Link::Cut {
                    continue;
                }
                if let PeerMsg::MutateRequest { rid, .. } = msg {
                    sent.push(*rid);
                }
                let answer = holder.step_archived(Event::Peer {
                    from: 2,
                    msg: msg.clone(),
                });
                for (to, msg) in sends(&answer) {
                    if to == 2 && link == Link::Up {
                        answers.push(msg.clone());
                    }
                }
            }
            out.clear();
            for msg in answers {
                out.extend(requester.step(Event::Peer { from: 1, msg }));
            }
        }
    }
    panic!("the requester's timers never rest");
}

/// `tails`: the requester gets the log before anything else once it is back.
fn away_and_back(has: Has, away: Away, back: Holder, tails: bool) {
    let (mut holder, mut requester) = pair();
    requester.make_designated();
    let window = holder.core.dl_t().settle_window;
    let pass = |holder: &mut Harness, requester: &mut Harness, ms: u64| {
        holder.advance(ms);
        requester.advance(ms);
        holder.hold(1, None);
    };
    // A steady writer: the holder journals its floor once per window.
    let create = |r: &Harness, n: &str| r.create(n);
    let op = create(&requester, "a");
    write(&mut holder, &mut requester, 1, op, 0);
    let op = create(&requester, "b");
    write(&mut holder, &mut requester, 2, op, 0);
    pass(&mut holder, &mut requester, window + 1);
    let op = create(&requester, "c");
    write(&mut holder, &mut requester, 3, op, 0);
    pass(&mut holder, &mut requester, window - 1);
    let rid = requester.rid(4);
    if has == Has::Shadow {
        write(&mut holder, &mut requester, 4, set("one"), GEN);
    } else {
        requester.core.acked.mark_done(4);
        let floor = constellation_meta::FloorPins {
            floor: 4,
            pins: Vec::new(),
        };
        holder.meta.journal_requester_floor(2, 1, &floor).unwrap();
        requester
            .meta
            .queue_replay(rid, &set("one"), &Default::default())
            .unwrap();
    }
    pass(&mut holder, &mut requester, 2);
    if has == Has::Shadow {
        let op = create(&requester, "d");
        write(&mut holder, &mut requester, 5, op, 0);
    }
    // (Has::Shadow: no floor covers an answered op the log has not brought back.)
    let floor = holder.meta.requester_floor(2, 1).unwrap().unwrap();
    assert_eq!(floor.kills_rid(rid), has == Has::Queued, "{floor:?}");
    let mut sent = Vec::new();
    if has == Has::Queued {
        pass(&mut holder, &mut requester, 250);
        fire_due(&mut holder, &mut requester, Link::OneWay, &mut sent);
        assert_eq!(sent, [rid], "setup: the replay went out");
    }
    assert_eq!(value(&holder), "one", "setup: it ran");

    // The requester is away. Its op is in the log; another node's newer
    // value follows.
    let rows = MetaStore::take_journal(&holder.meta, usize::MAX).unwrap();
    let mut records: Vec<_> = rows.iter().map(|(_, r)| r.clone()).collect();
    let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
    holder.meta.ack_journal_rows_at(&seqs, 1).unwrap();
    let other = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    constellation_meta::execute_mutate(&holder.meta, &set("two"), Some(other)).unwrap();
    records.extend(
        MetaStore::take_journal(&holder.meta, usize::MAX)
            .unwrap()
            .into_iter()
            .map(|(_, r)| r),
    );
    sent.clear();
    match away {
        Away::Asleep => {
            requester.advance(HOUR);
            // It wakes as its next drain tick is due.
            requester.wait_off -= HOUR as i64 - 250;
        }
        Away::CutOff => {
            for _ in 0..HOUR / 1_000 {
                requester.advance(1_000);
                fire_due(&mut holder, &mut requester, Link::Cut, &mut sent);
            }
            requester.advance(1_000);
        }
    }
    holder.advance(HOUR);
    holder.hold(1, None);
    if back != Holder::Same {
        let next = Harness::new(1);
        if back == Holder::Bootstrapped {
            next.meta.begin_bootstrap().unwrap();
            next.meta.finish_bootstrap().unwrap();
            // (The commit has the state, without the outcomes.)
            records.retain(|r| !matches!(r, LogRecord::Completed { .. }));
        }
        crate::replica::Replica::apply_segment(&next.meta, 1, 1, 0, &[], &[], &records).unwrap();
        holder = next;
        holder.advance(HOUR);
        assert!(holder.meta.seen_requester_floor(2, 1).is_none());
    }
    holder.hold(1, None);
    // (The retention is over for the rows of an hour ago.)
    holder.meta.prune_completed(i64::MAX / 2, 0).unwrap();
    holder.meta.prune_recent_older_than(i64::MAX / 2, 0);
    let kept = holder.meta.completed_outcome(rid).unwrap().is_some();
    assert_eq!(
        kept,
        has == Has::Shadow,
        "the outcome of a pinned rid stays"
    );

    if tails {
        crate::replica::Replica::apply_segment(&requester.meta, 2, 1, 0, &[], &[], &records)
            .unwrap();
    }
    for _ in 0..40 {
        fire_due(&mut holder, &mut requester, Link::Up, &mut sent);
        requester.advance(250);
        holder.advance(250);
        holder.hold(1, None);
    }
    let case = format!("{has:?} {away:?} {back:?} tails {tails}: replayed {sent:?}");
    assert_eq!(value(&holder), "two", "{case}: an answered op ran again");
    if has == Has::Queued && !tails {
        // Kept whole, out of the way of what follows.
        assert!(sent.contains(&rid), "{case}");
        assert!(requester.meta.pending_replays().unwrap().is_empty());
        let aside = requester.meta.replays_set_aside().unwrap();
        assert_eq!(aside.len(), 1, "{case}");
        assert_eq!((aside[0].0, &aside[0].1), (rid, &set("one")));
        assert_eq!(requester.core.stats.replays_set_aside, 1);
        write(&mut holder, &mut requester, 6, set("three"), 0);
        assert_eq!(value(&holder), "three", "{case}: a later op goes on");
    }
}

#[test]
fn a_requester_that_slept_does_not_run_an_answered_op_again() {
    away_and_back(Has::Shadow, Away::Asleep, Holder::Same, false);
}

#[test]
fn a_requester_that_slept_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Same, false);
}

#[test]
fn a_requester_that_was_cut_off_does_not_run_an_answered_op_again() {
    away_and_back(Has::Shadow, Away::CutOff, Holder::Same, false);
}

#[test]
fn a_holder_that_knows_the_floor_from_the_log_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Tailed, false);
}

#[test]
fn a_holder_loaded_from_a_commit_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Bootstrapped, false);
}

/// The control: a requester that has the log first replays nothing.
#[test]
fn a_requester_that_tails_first_replays_nothing() {
    away_and_back(Has::Shadow, Away::Asleep, Holder::Same, true);
    away_and_back(Has::Shadow, Away::CutOff, Holder::Same, true);
}

/// The inbox path has the same answer, and it is logged with the position.
#[test]
fn an_inbox_replay_of_a_trimmed_rid_is_refused_in_the_log() {
    let mut holder = Harness::new(1);
    holder.hold(1, None);
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 4,
    };
    holder.meta.begin_bootstrap().unwrap();
    holder.meta.finish_bootstrap().unwrap();
    let floor = constellation_meta::FloorPins {
        floor: 4,
        pins: Vec::new(),
    };
    holder.meta.journal_requester_floor(2, 1, &floor).unwrap();
    constellation_meta::execute_mutate(&holder.meta, &set("two"), None).unwrap();
    let mut batch = inbox_batch(2, 0, rid.seq, &set("one"));
    batch.ops[0].from_journal = true;
    let _ = route_fence_root::drain_poll(&mut holder, batch);
    assert_eq!(value(&holder), "two");
    assert_eq!(
        holder.meta.refused_code(rid).unwrap(),
        Some(constellation_meta::OUTCOME_TRIMMED_CODE)
    );
}

/// The other side: a holder dies before it shipped an op it had answered.
/// The requester's floor passed the rid with the answer, and a later op of
/// another file brings that floor to the next holder ahead of the replay.
/// The op ran in no log that survived, so its replay has to run.
#[test]
fn an_answered_op_lost_with_its_holder_runs_at_the_next_holder() {
    let (mut dead, mut requester) = pair();
    let op = requester.create("a");
    write(&mut dead, &mut requester, 1, op, 0);
    write(&mut dead, &mut requester, 2, set("one"), 0);
    let rid = requester.rid(2);

    let (mut holder, _) = pair();
    assert!(holder.meta.completed_outcome(rid).unwrap().is_none());
    // The next tenure's first segment strands the answers of the old one.
    crate::replica::Replica::apply_segment(&requester.meta, 1, 2, 0, &[], &[], &[]).unwrap();
    let queued = requester.meta.pending_replays().unwrap();
    assert!(queued.iter().any(|q| q.rid == rid), "setup: {queued:?}");

    let later = requester.rid(3);
    // (Another file's: an op on the same keys waits behind the replay.)
    let op = MutateOp::SetXattr {
        ino: ROOT_INO + 1_000,
        name: "user.other".into(),
        value: "x".into(),
        mode: 0,
    };
    let out = requester.step(Event::Submit {
        policy: Policy::Client,
        rid: later,
        op,
        tag: Default::default(),
    });
    for (to, msg) in sends(&out) {
        if to == 1 {
            let msg = msg.clone();
            holder.step_archived(Event::Peer { from: 2, msg });
        }
    }
    let mut sent = Vec::new();
    for _ in 0..40 {
        fire_due(&mut holder, &mut requester, Link::Up, &mut sent);
        requester.advance(250);
        holder.advance(250);
        holder.hold(1, None);
    }
    assert!(sent.contains(&rid), "setup: the replay went out: {sent:?}");
    assert_eq!(value(&holder), "one", "an acknowledged write is gone");
}
