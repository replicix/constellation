//! A requester that was away for longer than the outcomes are kept: the
//! answer it had is not in its log yet, its floor covers the rid, and the
//! holder has dropped the outcome. A child of `tests` (its `Harness`).

use super::super::client::{AckTracker, Pin};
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
    /// (With a floor from a version that did not pin it.) An acknowledged op
    /// of its own in the replay queue, which the holder has just run: the
    /// answer did not arrive.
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

/// When the requester gets the log.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Log {
    /// Before anything else once it is back.
    First,
    /// After the holder answered its replay.
    Late,
    /// As [`Log::Late`], from a commit whose outcomes were trimmed.
    Pruned,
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

/// The rows of `h`'s journal, which are in the log from now on.
fn ship(h: &mut Harness) -> Vec<LogRecord> {
    let rows = MetaStore::take_journal(&h.meta, usize::MAX).unwrap();
    let seqs: Vec<u64> = rows.iter().map(|(seq, _)| *seq).collect();
    h.meta.ack_journal_rows_at(&seqs, 1).unwrap();
    rows.into_iter().map(|(_, r)| r).collect()
}

/// `(rid, what)`: the row an unvouched refusal leaves, and no outcome.
fn assert_unvouched(records: &[LogRecord], rid: Rid, case: &str) {
    let rows: Vec<_> = records
        .iter()
        .filter(|r| {
            matches!(r, LogRecord::Unvouched { rid: x } | LogRecord::Completed { rid: x }
                | LogRecord::Refused { rid: x, .. } if *x == rid)
        })
        .collect();
    assert!(
        matches!(rows[..], [LogRecord::Unvouched { .. }]),
        "{case}: {rows:?}"
    );
}

fn away_and_back(has: Has, away: Away, back: Holder, log: Log) {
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
    let mut records = ship(&mut holder);
    let other = Rid {
        node: 3,
        incarnation: 1,
        seq: 1,
    };
    constellation_meta::execute_mutate(&holder.meta, &set("two"), Some(other)).unwrap();
    records.extend(ship(&mut holder));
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

    let tail = |r: &Harness, seq, records: &[LogRecord]| {
        crate::replica::Replica::apply_segment(&r.meta, seq, 1, 0, &[], &[], records).unwrap();
    };
    let ran = records
        .iter()
        .any(|r| matches!(r, LogRecord::Completed { rid: x } if *x == rid));
    if log == Log::First {
        tail(&requester, 2, &records);
    }
    if log == Log::Pruned {
        records.retain(|r| !matches!(r, LogRecord::Completed { rid: x } if *x == rid));
    }
    let mut turns = |holder: &mut Harness, requester: &mut Harness| {
        for _ in 0..40 {
            fire_due(holder, requester, Link::Up, &mut sent);
            requester.advance(250);
            holder.advance(250);
            holder.hold(1, None);
        }
    };
    turns(&mut holder, &mut requester);
    let case = format!("{has:?} {away:?} {back:?} {log:?}");
    assert_eq!(value(&holder), "two", "{case}: an answered op ran again");
    let after = ship(&mut holder);
    if has == Has::Queued && log != Log::First {
        // The answer alone decides nothing: the log may know.
        assert_unvouched(&after, rid, &case);
        assert_eq!(requester.meta.pending_replays().unwrap().len(), 1, "{case}");
        assert!(requester.meta.replays_set_aside().unwrap().is_empty());
        tail(&requester, 2, &records);
        tail(&requester, 3, &after);
        turns(&mut holder, &mut requester);
        assert!(requester.meta.pending_replays().unwrap().is_empty());
        let aside = requester.meta.replays_set_aside().unwrap();
        if ran && log == Log::Late && back != Holder::Bootstrapped {
            assert!(aside.is_empty(), "{case}: it landed: {aside:?}");
        } else {
            // Kept whole, out of the way of what follows.
            assert_eq!(aside.len(), 1, "{case}");
            assert_eq!((aside[0].0, &aside[0].1), (rid, &set("one")));
            assert_eq!(requester.core.stats.replays_set_aside, 1);
        }
    }
    assert_eq!(value(&holder), "two", "{case}");
    if has == Has::Queued {
        write(&mut holder, &mut requester, 6, set("three"), 0);
        assert_eq!(value(&holder), "three", "{case}: a later op goes on");
    }
    if log == Log::First {
        assert!(sent.is_empty(), "{case}: replayed {sent:?}");
    } else if has == Has::Queued {
        assert!(sent.contains(&rid), "{case}: setup");
    }
}

#[test]
fn a_requester_that_slept_does_not_run_an_answered_op_again() {
    away_and_back(Has::Shadow, Away::Asleep, Holder::Same, Log::Late);
}

#[test]
fn a_requester_that_slept_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Same, Log::Late);
}

#[test]
fn a_requester_that_was_cut_off_does_not_run_an_answered_op_again() {
    away_and_back(Has::Shadow, Away::CutOff, Holder::Same, Log::Late);
}

#[test]
fn a_holder_that_knows_the_floor_from_the_log_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Tailed, Log::Late);
}

#[test]
fn a_holder_loaded_from_a_commit_does_not_run_a_queued_op_again() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Bootstrapped, Log::Late);
}

/// An outcome the log no longer brings: the op is kept aside.
#[test]
fn a_replay_nobody_can_vouch_for_is_kept_aside() {
    away_and_back(Has::Queued, Away::Asleep, Holder::Same, Log::Pruned);
    away_and_back(Has::Queued, Away::Asleep, Holder::Tailed, Log::Pruned);
}

#[test]
fn an_answered_op_does_not_run_again_at_another_holder() {
    away_and_back(Has::Shadow, Away::Asleep, Holder::Tailed, Log::Late);
}

/// The control: a requester that has the log first replays nothing.
#[test]
fn a_requester_that_tails_first_replays_nothing() {
    away_and_back(Has::Shadow, Away::Asleep, Holder::Same, Log::First);
    away_and_back(Has::Shadow, Away::CutOff, Holder::Same, Log::First);
}

/// The inbox path says the same, with the position answered.
#[test]
fn an_inbox_replay_of_a_trimmed_rid_is_logged_as_unvouched() {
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
    let records = ship(&mut holder);
    assert_unvouched(&records, rid, "inbox");
    let acked = |r: &LogRecord| matches!(r, LogRecord::InboxAck { node: 2, i: 0, .. });
    assert!(records.last().is_some_and(acked), "{records:?}");
}

/// A node's own queue, run by itself as the holder: content is copied, any
/// other op is kept aside.
#[test]
fn an_own_trimmed_replay_becomes_a_copy_or_is_kept_aside() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.meta.begin_bootstrap().unwrap();
    h.meta.finish_bootstrap().unwrap();
    let floor = constellation_meta::FloorPins {
        floor: 9,
        pins: Vec::new(),
    };
    h.meta.journal_requester_floor(1, 1, &floor).unwrap();
    let content = MutateOp::SetManifest {
        ino: ROOT_INO + 1_000,
        base_manifest: None,
        manifest: vec![1],
        size: 1,
        mtime_ns: None,
        ctime_ns: None,
    };
    let (with, without) = (h.rid(3), h.rid(4));
    let tag = Default::default();
    h.meta.queue_replay(with, &content, &tag).unwrap();
    h.meta.queue_replay(without, &set("one"), &tag).unwrap();
    let mut copied = Vec::new();
    for turn in 0..40 {
        h.advance(250);
        h.hold(1, None);
        if turn == 20 {
            assert!(copied.is_empty(), "before the log has the rows");
            ship(&mut h);
        }
        let clk = h.clk();
        let due: Vec<_> = h
            .core
            .timers
            .iter()
            .filter(|(_, (_, at))| match at {
                TimerAt::Wait(at) => at.since(clk.wait) <= 0,
                TimerAt::Honour(at) => at.since(clk.honour) <= 0,
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            for action in h.step(Event::Timer { id }) {
                if let Action::ConflictCopy { rid, queue_seq, .. } = action {
                    copied.push(rid);
                    h.step(Event::ConflictCopyDone {
                        queue_seq,
                        ok: true,
                    });
                }
            }
        }
    }
    assert_eq!(copied, [with], "{:?}", h.meta.pending_replays());
    let aside = h.meta.replays_set_aside().unwrap();
    assert_eq!(aside.len(), 1);
    assert_eq!(aside[0].0, without);
    assert!(h.meta.pending_replays().unwrap().is_empty());
    assert!(h.meta.get_xattr(ROOT_INO, "user.v").unwrap().is_none());
}

/// Changes whose programs were told they are done run again and are refused. One without a
/// file of its own is listed; a file, an empty one too, is copied. Nothing is said of a delete
/// of what is gone already, or of a change that nobody was told of.
#[test]
fn a_change_refused_as_it_runs_again_is_copied_or_listed() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let taken = MutateOp::Create {
        parent: ROOT_INO,
        name: "taken".into(),
        ino: h.meta.allocate_ino(ROOT_INO).unwrap(),
        mode: 0o600,
        uid: 0,
        gid: 0,
    };
    h.meta.create(ROOT_INO, "taken", 0o644, 0, 0).unwrap();
    let moved = |name: &str| MutateOp::Rename {
        parent: ROOT_INO,
        name: name.into(),
        new_parent: ROOT_INO,
        new_name: "new".into(),
        noreplace: false,
    };
    let gone = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "gone".into(),
    };
    let ops = [taken, moved("old"), gone, moved("untold")];
    let tag = Default::default();
    for (seq, op) in (3..).zip(&ops) {
        h.meta.queue_replay(h.rid(seq), op, &tag).unwrap();
    }
    let untold = h.rid(6);
    let queue = h.meta.pending_replays().unwrap();
    let untold = queue.iter().find(|q| q.rid == untold).unwrap();
    h.meta.mark_replay_unacked(untold.queue_seq).unwrap();
    // (Such a one is never run. The log may have refused it.)
    let (rid, asker) = (untold.rid, h.core.asker_of(1));
    let lapsed = super::super::client::LAPSED_CODE;
    assert!((h.core).record_refusal(rid, lapsed, None, asker, &h.meta));
    let mut copied = Vec::new();
    for _ in 0..40 {
        h.advance(250);
        h.hold(1, None);
        // (A refusal counts once the log has it.)
        ship(&mut h);
        let clk = h.clk();
        let due: Vec<_> = (h.core.timers.iter())
            .filter(|(_, (_, at))| match at {
                TimerAt::Wait(at) => at.since(clk.wait) <= 0,
                TimerAt::Honour(at) => at.since(clk.honour) <= 0,
            })
            .map(|(id, _)| *id)
            .collect();
        for id in due {
            for action in h.step(Event::Timer { id }) {
                if let Action::ConflictCopy { rid, queue_seq, .. } = action {
                    // (Its entry says that it was there until the copy does.)
                    let queue = h.meta.pending_replays().unwrap();
                    assert!(queue.iter().any(|q| q.rid == rid && q.refused.is_some()));
                    copied.push(rid);
                    h.step(Event::ConflictCopyDone {
                        queue_seq,
                        ok: true,
                    });
                }
            }
        }
    }
    let left = h.meta.pending_replays().unwrap();
    assert!(left.is_empty(), "{left:?}");
    assert!(copied.contains(&h.rid(3)) && !copied.contains(&h.rid(4)));
    let aside = h.meta.replays_set_aside().unwrap();
    let rids: Vec<_> = aside.iter().map(|(rid, ..)| *rid).collect();
    assert_eq!(rids, [h.rid(4)], "{aside:?}");
    let says = &aside[0].2.reason;
    assert!(says.starts_with("not carried out: refused: "), "{says}");
    assert!(says.contains("renamed /old to /new"), "{says}");
}

/// A node that takes over runs its queue itself. The refused op stays in it
/// for the drain, and a later one on its keys waits behind it.
#[test]
fn a_takeover_leaves_a_trimmed_replay_and_what_follows_it_to_the_drain() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.meta.begin_bootstrap().unwrap();
    h.meta.finish_bootstrap().unwrap();
    let floor = constellation_meta::FloorPins {
        floor: 3,
        pins: Vec::new(),
    };
    h.meta.journal_requester_floor(1, 1, &floor).unwrap();
    let (trimmed, later) = (h.rid(3), h.rid(4));
    let tag = Default::default();
    h.meta.queue_replay(trimmed, &set("one"), &tag).unwrap();
    h.meta.queue_replay(later, &set("two"), &tag).unwrap();
    let clk = h.clk();
    h.core
        .replay_queue_locally(clk, &h.meta, &mut Vec::new())
        .unwrap();
    let queued = h.meta.pending_replays().unwrap();
    let rids: Vec<Rid> = queued.iter().map(|q| q.rid).collect();
    assert_eq!(rids, [trimmed, later]);

    // What is kept aside is out of the queue for good.
    let seq = queued[0].queue_seq;
    let reason = "a test".to_string();
    crate::replica::Replica::set_replay_aside(&h.meta, seq, reason).unwrap();
    let left = h.meta.pending_replays().unwrap();
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(left[0].rid, later);
}

/// An op nobody was answered for is forgotten, as any refused one is: known so
/// from its queue row, or from this run's memory alone.
#[test]
fn an_unvouched_replay_nobody_was_answered_for_is_forgotten() {
    for marked in [true, false] {
        let mut r = Harness::new(2);
        let rid = r.rid(3);
        r.meta
            .queue_replay(rid, &set("one"), &Default::default())
            .unwrap();
        let queue_seq = r.meta.pending_replays().unwrap()[0].queue_seq;
        if marked {
            r.meta.mark_replay_unacked(queue_seq).unwrap();
        } else {
            r.core.replay.unacked.insert(rid);
        }
        let row = [LogRecord::Unvouched { rid }];
        crate::replica::Replica::apply_segment(&r.meta, 1, 1, 0, &[], &[], &row).unwrap();
        r.core.on_drain_tick(r.clk(), &r.meta, &mut Vec::new());
        assert!(r.meta.pending_replays().unwrap().is_empty(), "{marked}");
        assert!(r.meta.replays_set_aside().unwrap().is_empty(), "{marked}");
    }
}

/// A refusal of which the log would say nothing is no answer: the requester
/// asks again.
#[test]
fn a_refusal_that_cannot_be_journaled_is_not_given() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let rid = h.rid(3);
    constellation_meta::fail_journal_writes_on_this_thread_for_tests(1);
    let refuse = |h: &mut Harness| {
        let asker = super::Asker::Remote;
        h.core.refuse_unvouched(rid, asker, &h.meta)
    };
    assert_eq!(refuse(&mut h), MutateOutcome::Busy);
    assert_eq!(h.core.stats.unvouched_refusals, 0);
    let refused = MutateOutcome::Errno(constellation_meta::OUTCOME_TRIMMED_CODE);
    assert_eq!(refuse(&mut h), refused);
    assert!(h.meta.unvouched(rid).unwrap());
}

/// Whose row of the requester's is held back.
#[derive(Clone, Copy, Debug)]
enum Row {
    /// Its own as the lease holder, with before-images.
    Captured,
    /// The same without (no tenure when it was journaled).
    Uncaptured,
    /// Its own as a delegate.
    Delegate,
}

/// The defect's own shape: this node ran and answered ops 4 and 5; row 4 is
/// held back (its chunk uploads), row 5 ships with this node's floor. Row 4
/// goes down with its tenure and is replayed at a node that took over.
fn a_held_row_is_pinned(row: Row) {
    let mut h = Harness::new(2);
    let captured = !matches!(row, Row::Uncaptured);
    if captured {
        h.hold(1, None);
        h.meta.set_holder_epoch(1);
    }
    let mut journaled = Vec::new();
    for seq in 1..=5 {
        let rid = h.rid(seq);
        let op = set(&seq.to_string());
        if matches!(row, Row::Delegate) {
            let (deps, tag) = (Default::default(), Default::default());
            crate::replica::Replica::delegate_execute(
                &h.meta,
                &op,
                Some(rid),
                GEN,
                deps,
                &tag,
                h.clk(),
            )
            .unwrap();
        } else {
            let _before = (!captured).then(|| h.meta.before_the_core_for_tests());
            constellation_meta::execute_mutate(&h.meta, &op, Some(rid)).unwrap();
        }
        journaled.push(h.meta.journal_tip().unwrap());
        h.core.acked.mark_done(seq);
    }
    let held = journaled[2] + 1..=journaled[3];
    let rows = MetaStore::take_journal(&h.meta, usize::MAX).unwrap();
    let seqs = rows.iter().map(|(seq, _)| *seq);
    let shipped: Vec<u64> = seqs.filter(|seq| !held.contains(seq)).collect();
    h.meta.ack_journal_rows_at(&shipped, 1).unwrap();
    let floor = h.core.publish_floor(h.clk(), &h.meta);
    let case = format!("{row:?}: {floor:?}");
    assert_eq!(floor.floor, 5, "{case}");
    assert!(floor.pinned(4) && !floor.pinned(5), "{case}");

    let next = Harness::new(1);
    next.meta.begin_bootstrap().unwrap();
    next.meta.finish_bootstrap().unwrap();
    let before = next.meta.before_the_core_for_tests();
    next.meta.journal_requester_floor(2, 1, &floor).unwrap();
    constellation_meta::execute_mutate(&next.meta, &set("4"), Some(h.rid(4))).unwrap();
    drop(before);
    assert_eq!(value(&next), "4", "{case}");
}

#[test]
fn a_held_row_below_the_floor_is_pinned_and_runs_at_the_next_holder() {
    a_held_row_is_pinned(Row::Captured);
    a_held_row_is_pinned(Row::Uncaptured);
    a_held_row_is_pinned(Row::Delegate);
}

/// The ops in flight and the rows are named in any order, one in both.
#[test]
fn the_pins_of_ops_in_flight_and_of_rows_are_one_ascending_list() {
    let (_, mut r) = pair();
    for seq in [3, 7] {
        r.step(Event::Submit {
            policy: Policy::Client,
            rid: r.rid(seq),
            op: set("x"),
            tag: Default::default(),
        });
    }
    for seq in [9, 2, 3] {
        r.meta
            .queue_replay(r.rid(seq), &set("x"), &Default::default())
            .unwrap();
    }
    for seq in 1..=9 {
        r.core.acked.mark_done(seq);
    }
    let floor = r.core.publish_floor(r.clk(), &r.meta);
    assert_eq!((floor.floor, floor.pins), (9, vec![(2, 3), (7, 7), (9, 9)]));
}

/// A row that comes up after the rows were read, with no segment applied: a
/// late answer to an op decided in doubt.
#[test]
fn a_row_of_an_op_decided_before_it_is_pinned() {
    let mut r = Harness::new(2);
    r.meta
        .queue_replay(r.rid(1), &set("x"), &Default::default())
        .unwrap();
    for seq in 1..=3 {
        r.core.acked.mark_done(seq);
    }
    let before = r.core.publish_floor(r.clk(), &r.meta);
    assert_eq!((before.floor, before.pins), (3, vec![(1, 1)]));
    let records = [LogRecord::SetXattr {
        ino: ROOT_INO,
        name: "user.v".into(),
        value: "x".into(),
        time_ns: 1,
    }];
    let _ = r
        .meta
        .install_shadow(r.rid(2), 1, &set("x"), &records)
        .unwrap();
    let floor = r.core.publish_floor(r.clk(), &r.meta);
    assert_eq!((floor.floor, floor.pins), (3, vec![(1, 2)]));
}

/// What became of the op in doubt at the holder.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Doubt {
    NeverArrived,
    Ran,
    /// It ran, and the core was told, but its client had given up waiting.
    Unheard,
}

/// Node 2's op ends in doubt, and node 2 forwards another one afterwards,
/// whose floor passes the first. Its client asks for the first one then, the
/// holder of the time or the next: it hears what became of it. A rid the floor
/// had killed would be told nothing, however often it is asked for. Once the
/// client has reported the rid, nothing pins it any more.
#[test]
fn an_op_in_doubt_can_be_asked_for_until_its_client_reports_it() {
    for doubt in [Doubt::NeverArrived, Doubt::Ran, Doubt::Unheard] {
        for next_holder in [false, true] {
            let case = format!("{doubt:?}, next holder: {next_holder}");
            let (mut holder, mut requester) = pair();
            let rid = requester.rid(1);
            let out = requester.step(Event::Submit {
                policy: Policy::Client,
                rid,
                op: set("one"),
                tag: Default::default(),
            });
            if doubt != Doubt::NeverArrived {
                let (_, request) = sends(&out)[0];
                let msg = request.clone();
                let answer = holder.step_archived(Event::Peer { from: 2, msg });
                assert_eq!(value(&holder), "one", "setup");
                let reply = sends(&answer)
                    .into_iter()
                    .find(|(to, m)| *to == 2 && matches!(m, PeerMsg::MutateReply { .. }));
                if doubt == Doubt::Unheard {
                    let (_, reply) = reply.expect("a reply");
                    let msg = reply.clone();
                    let out = requester.step(Event::Peer { from: 1, msg });
                    assert_eq!(replies(&out).len(), 1, "setup: {out:?}");
                }
            }
            let mut seconds = 0;
            while requester.core.clients.contains_key(&rid) {
                seconds += 1;
                assert!(seconds < 600, "{case}: no end");
                requester.advance(1000);
                holder.advance(1000);
                fire_due(&mut holder, &mut requester, Link::Cut, &mut Vec::new());
            }
            // Past every copy of it.
            requester.advance(HOUR);
            holder.advance(HOUR);
            holder.hold(1, None);
            requester.core.lease.cached_holder = Some(1);
            let op = requester.create("f");
            write(&mut holder, &mut requester, 2, op, 0);
            let floor = holder.meta.seen_requester_floor(2, 1).unwrap();
            assert_eq!(floor.floor, 1, "{case}: setup: the floor passes it");
            // The outcome is kept past its retention.
            holder.meta.journal_requester_floor(2, 1, &floor).unwrap();

            if next_holder {
                let records = ship(&mut holder);
                let mut next = Harness::new(1);
                crate::replica::Replica::apply_segment(&next.meta, 1, 1, 0, &[], &[], &records)
                    .unwrap();
                next.hold(2, None);
                holder = next;
            } else {
                ship(&mut holder);
            }
            holder.meta.prune_completed(i64::MAX, 0).unwrap();
            let out = requester.step(Event::SubmitInDoubt {
                policy: Policy::Client,
                rid,
                op: set("one"),
                tag: Default::default(),
            });
            let told = match (replies(&out).first(), sends(&out).first()) {
                // (It knows the outcome from its own shadow.)
                (Some((_, ClientReply::Outcome(outcome))), _) => Some(outcome.clone()),
                (_, Some((_, request))) => {
                    let msg = (*request).clone();
                    let answer = holder.step_archived(Event::Peer { from: 2, msg });
                    sends(&answer).into_iter().find_map(|(to, msg)| match msg {
                        PeerMsg::MutateReply { outcome, .. } if to == 2 => Some(outcome.clone()),
                        _ => None,
                    })
                }
                _ => panic!("{case}: {out:?}"),
            };
            let ran = matches!(told, Some(MutateOutcome::Accepted { .. }));
            assert!(ran, "{case}: told {told:?}");
            assert_eq!(value(&holder), "one", "{case}");

            assert!(requester.core.acked.asked().contains(&1), "{case}");
            requester.step(Event::Activity {
                last_write: WaitMs(0),
                acked_seqs: vec![1, 2],
            });
            assert!(requester.core.acked.asked().is_empty(), "{case}");
        }
    }
}

/// A doubt whose client reported the rid before (it gave up waiting) is asked
/// for by nobody: no pin, which would have no end.
#[test]
fn a_doubt_reported_before_it_ends_is_not_pinned() {
    let mut acked = AckTracker::default();
    let nothing = Pin {
        until: None,
        inbox: false,
        asked: false,
    };
    acked.mark_reported(1);
    acked.mark_answered(1, nothing);
    // (Above the floor.)
    acked.mark_reported(3);
    acked.mark_answered(3, nothing);
    assert!(acked.asked().is_empty());
    acked.mark_answered(2, nothing);
    // (Decided again, with a pin for another reason.)
    let until = Some(WaitMs(1));
    acked.mark_answered(2, Pin { until, ..nothing });
    assert_eq!(acked.asked(), [2]);
    acked.mark_reported(2);
    assert!(acked.asked().is_empty());
    assert_eq!(acked.floor(), 3);
}

/// More doubts than one floor can list, each a range of its own: the floor
/// waits below the first one left out, and moves on with each report. All
/// that is above it stays live, so the holders keep those outcomes meanwhile.
#[test]
fn more_doubts_than_a_floor_lists_hold_it_back() {
    let nothing = Pin {
        until: None,
        inbox: false,
        asked: false,
    };
    let ranges = constellation_meta::MAX_PIN_RANGES as u64;
    let mut acked = AckTracker::default();
    // Every tenth op ends in doubt.
    let ops = 10 * (ranges + 44);
    for seq in 1..=ops {
        match seq % 10 {
            0 => acked.mark_answered(seq, nothing),
            _ => acked.mark_reported(seq),
        }
    }
    let floor = |acked: &mut AckTracker| {
        let published = acked.publish(WaitMs(0), [], None, |_| true);
        (published.floor, published.pins.len() as u64)
    };
    assert_eq!(floor(&mut acked), (10 * (ranges + 1) - 1, ranges));
    acked.mark_reported(10);
    assert_eq!(floor(&mut acked), (10 * (ranges + 2) - 1, ranges));
    for seq in (20..=ops).step_by(10) {
        acked.mark_reported(seq);
    }
    assert_eq!(floor(&mut acked), (ops, 0));
}

/// Rows that cannot be read let the floor pass nothing.
#[test]
fn a_floor_waits_for_rows_that_cannot_be_read() {
    let mut r = Harness::new(2);
    r.core.acked.mark_done(1);
    assert_eq!(r.core.publish_floor(r.clk(), &r.meta).floor, 1);
    r.core.acked.mark_done(2);
    constellation_meta::fail_forwarded_awaiting_log_on_this_thread_for_tests(1);
    assert_eq!(r.core.publish_floor(r.clk(), &r.meta).floor, 1);
    assert_eq!(r.core.publish_floor(r.clk(), &r.meta).floor, 2);
}

/// What the next holder knows of a requester whose op was lost.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Next {
    /// It applied the log from the start.
    Tailed,
    /// It loaded a commit; the log has the floor that pins the op.
    LoadedWithPin,
    /// It loaded a commit; the floor with the pin was lost as the op was, and
    /// the log has an older one.
    LoadedOlderFloor,
}

/// The other side: a holder dies before it shipped an op it had answered.
/// The requester's floor passed the rid with the answer, and a later op of
/// another file brings that floor to the next holder ahead of the replay.
/// The op ran in no log that survived, so its replay has to run.
fn lost_with_its_holder(next: Next) {
    let (mut dead, mut requester) = pair();
    let op = requester.create("a");
    write(&mut dead, &mut requester, 1, op, 0);
    write(&mut dead, &mut requester, 2, set("one"), 0);
    let rid = requester.rid(2);

    let (mut holder, _) = pair();
    // The next tenure's first segment strands the answers of the old one.
    crate::replica::Replica::apply_segment(&requester.meta, 1, 2, 0, &[], &[], &[]).unwrap();
    let queued = requester.meta.pending_replays().unwrap();
    assert!(queued.iter().any(|q| q.rid == rid), "setup: {queued:?}");

    if next != Next::Tailed {
        holder.meta.begin_bootstrap().unwrap();
        holder.meta.finish_bootstrap().unwrap();
        let mut floor = requester
            .core
            .publish_floor(requester.clk(), &requester.meta);
        assert_eq!((floor.floor, floor.pinned(2)), (2, true), "setup");
        if next == Next::LoadedOlderFloor {
            floor = constellation_meta::FloorPins {
                floor: 1,
                pins: Vec::new(),
            };
        }
        holder.meta.journal_requester_floor(2, 1, &floor).unwrap();
    }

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
    for turn in 0..80 {
        if turn == 40 {
            // The new holder's log reaches the requester.
            let log = ship(&mut holder);
            let tail = crate::replica::Replica::apply_segment;
            tail(&requester.meta, 2, 2, 0, &[], &[], &log).unwrap();
        }
        fire_due(&mut holder, &mut requester, Link::Up, &mut sent);
        requester.advance(250);
        holder.advance(250);
        holder.hold(1, None);
    }
    assert!(sent.contains(&rid), "setup: the replay went out: {sent:?}");
    assert_eq!(value(&holder), "one", "an acknowledged write is gone");
    // The older floor killed the op before it, in doubt since: it is kept,
    // and the next fsync of what it touched fails.
    let aside = requester.meta.replays_set_aside().unwrap();
    let aside: Vec<Rid> = aside.into_iter().map(|(rid, ..)| rid).collect();
    let doubted = (next == Next::LoadedOlderFloor).then(|| requester.rid(1));
    assert_eq!(aside, Vec::from_iter(doubted));
    let failed = requester
        .meta
        .take_fwd_diverged(Some(ROOT_INO), &[])
        .unwrap();
    assert_eq!(failed, doubted);
}

#[test]
fn an_answered_op_lost_with_its_holder_runs_at_the_next_holder() {
    lost_with_its_holder(Next::Tailed);
}

#[test]
fn an_answered_op_lost_with_its_holder_runs_at_a_holder_loaded_from_a_commit() {
    lost_with_its_holder(Next::LoadedWithPin);
    lost_with_its_holder(Next::LoadedOlderFloor);
}

/// What the pins and the trim check cost: the floor a forward carries, with
/// ops outstanding, and an execution at a store that knows no trims.
#[test]
#[ignore = "benchmark; run in release with --ignored --nocapture"]
fn floor_and_execute_cost() {
    let report = |what: &str, mut times: Vec<std::time::Duration>| {
        times.sort();
        let (n, p90) = (times.len(), times[times.len() * 9 / 10]);
        eprintln!("COST {what}: n={n} p50={:?} p90={p90:?}", times[n / 2]);
    };
    for (own, rows) in [
        (false, 0),
        (false, 100),
        (false, 4_000),
        (true, 100),
        (true, 4_000),
    ] {
        for applies in [false, true] {
            let mut r = Harness::new(2);
            for seq in 1..=rows {
                let rid = r.rid(seq);
                if own {
                    constellation_meta::execute_mutate(&r.meta, &set("x"), Some(rid)).unwrap();
                } else {
                    r.meta
                        .queue_replay(rid, &set("x"), &Default::default())
                        .unwrap();
                }
                r.core.acked.mark_done(seq);
            }
            let mut times = Vec::new();
            for i in 0..500 {
                if applies {
                    r.meta.set_applied_seq(i + 1).unwrap();
                }
                let now = r.clk();
                let t = std::time::Instant::now();
                let _ = r.core.publish_floor(now, &r.meta);
                times.push(t.elapsed());
            }
            report(
                &format!("floor own={own} rows={rows} applies={applies}"),
                times,
            );
        }
    }
    for loaded in [false, true] {
        let h = Harness::new(1);
        if loaded {
            h.meta.begin_bootstrap().unwrap();
            h.meta.finish_bootstrap().unwrap();
        }
        let floor = constellation_meta::FloorPins {
            floor: 5,
            pins: Vec::new(),
        };
        h.meta.journal_requester_floor(2, 1, &floor).unwrap();
        let mut times = Vec::new();
        for seq in 10..5_010 {
            let rid = Rid {
                node: 2,
                incarnation: 1,
                seq,
            };
            let t = std::time::Instant::now();
            constellation_meta::execute_mutate(&h.meta, &set("x"), Some(rid)).unwrap();
            times.push(t.elapsed());
        }
        report(&format!("execute loaded={loaded}"), times);
    }
}
