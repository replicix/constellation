//! Q-SETTLE-GATE-BUSY (ADR-79): a root in its takeover gate holds a settle
//! it cannot answer yet (`Held` with the gate's outwait, marked as a gate's),
//! instead of `Busy`, and a gated root holds its own settle the same way; the
//! requester names no holder and pins no ask on a gate's `Held`. A child of
//! `tests`: it uses its `Harness`, the gated roots of `c2g_settle` and the
//! settling requester of `qsla`.

use super::c2g_settle::{
    answer as final_answer, create_in, gated_root, gated_root_with_gen_at_4, reply_to_3, request,
};
use super::qsla::{
    answer, deliver_to_holder, fire_due, onto_the_lease_path, phase, settle_asks, settling,
    told_in_doubt, Settling,
};
use super::*;
use crate::core::client::Phase;

fn retry_of(h: &Harness) -> u64 {
    h.core.cfg.recall_hold_ms.max(50)
}

/// The quarantine the gate waits for ends `ms` from now.
fn quarantine_in(h: &Harness, ms: u64) {
    h.meta
        .read_delegations()
        .set_quarantine(h.clk().wait.plus(ms));
}

/// A root (node 1) in a takeover gate whose journal work is not done, with
/// `/d` delegated to node 4 as generation 7 (node 4 reachable): the gate
/// does not answer a settle on `/d` (`gate_settle` is `None`), and on the
/// parent it answers `Busy`.
fn fenced_gate() -> (Harness, constellation_fs_core::Ino) {
    gated_root_with_gen_at_4(false)
}

fn settle_on(h: &mut Harness, dir: constellation_fs_core::Ino, req: u64) -> Option<MutateOutcome> {
    let op = create_in(h, dir, "o");
    let out = h.step_archived(request(req, 1, op, true));
    reply_to_3(&out, req)
}

/// G1 (`delegated-designated+unsettled+s3ack` seeds 1808, 644: a gated root
/// answered the settle `Busy` for its whole window): the gate answers `Held`
/// with what is left of its quarantine, marked as a gate's, and journals
/// nothing; once the quarantine has passed (the drain still to come) the
/// outwait is 0. Fails on the parent: `Busy`.
#[test]
fn gbusy_g1_a_gate_holds_a_settle_it_cannot_answer_with_its_outwait() {
    let (mut h, dir) = fenced_gate();
    quarantine_in(&h, 2_000);
    let retry = retry_of(&h);
    assert_eq!(
        settle_on(&mut h, dir, 7),
        Some(MutateOutcome::gate_held(retry, 2_000))
    );
    assert_eq!(h.meta.completed_outcome(rid3_of(1)).unwrap(), None);
    assert_eq!(h.core.stats.gate_settles_held_outwait, 1);
    assert_eq!(h.core.stats.gate_settles_busy, 0);
    assert!(h.core.lease.gate.is_some());
    h.advance(2_500);
    assert_eq!(
        settle_on(&mut h, dir, 8),
        Some(MutateOutcome::gate_held(retry, 0))
    );
    assert_eq!(h.core.stats.gate_settles_held_outwait, 2);
}

fn rid3_of(seq: u64) -> Rid {
    Rid {
        node: 3,
        incarnation: 1,
        seq,
    }
}

/// G2 (controls, pass on the parent): the gate still answers `Busy` to a
/// forward that is not a settle, and to a settle when it cannot hold it: a
/// fence-only gate, a lost lease, a releasing one, a lease whose term ran
/// out, and a gate with no lease held (a restarted root's persisted gate).
/// A settle with no request id gets no answer and counts nothing.
#[test]
fn gbusy_g2_the_gate_answers_busy_where_it_cannot_hold_a_settle() {
    let busy = |h: &mut Harness, dir, req| {
        let got = settle_on(h, dir, req);
        assert_eq!(got, Some(MutateOutcome::Busy));
        assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
    };
    // Not a settle.
    let (mut h, dir) = fenced_gate();
    let op = create_in(&h, dir, "o");
    let out = h.step(request(7, 1, op, false));
    assert_eq!(reply_to_3(&out, 7), Some(MutateOutcome::Busy), "{out:?}");
    assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
    // A fence-only gate.
    let (mut h, dir) = fenced_gate();
    h.core.lease.gate.as_mut().expect("gate").fence_only = true;
    busy(&mut h, dir, 7);
    // A lost lease.
    let (mut h, dir) = fenced_gate();
    h.core.lease.lost = true;
    busy(&mut h, dir, 7);
    // Releasing: not the gate's hold (ADR-83's releasing hold instead).
    let (mut h, dir) = fenced_gate();
    h.core.lease.releasing = true;
    let got = settle_on(&mut h, dir, 7);
    assert_eq!(got, Some(MutateOutcome::releasing_held(retry_of(&h))));
    assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
    // The lease's term ran out (not marked lost yet).
    let (mut h, dir) = fenced_gate();
    h.advance(11_000);
    assert!(!h.core.lease.lost);
    busy(&mut h, dir, 7);
    // No lease held, the gate still standing.
    let (mut h, dir) = fenced_gate();
    h.core.lease.held = None;
    busy(&mut h, dir, 7);
    // A settle with no request id: no answer, nothing counted.
    let (mut h, dir) = fenced_gate();
    let op = create_in(&h, dir, "o");
    let out = h.step(request(0, 1, op, true));
    assert_eq!(reply_to_3(&out, 0), None, "{out:?}");
    assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
}

/// G2b (control, passes on the parent): a shippable gate that recalls the
/// generation on demand keeps its own `Held` for the settle (ADR-44), plain,
/// not the gate's outwait: the new answer comes after the recall, readopt
/// and release-doubt arms.
#[test]
fn gbusy_g2b_the_recall_hold_stays_first() {
    let mut h = gated_root(true);
    h.core.cfg.delegation = true;
    let dir = delegated_to_me(&h.meta, 4);
    let retry = retry_of(&h);
    let op = create_in(&h, dir, "o");
    let out = h.step_archived(request(7, 1, op, true));
    assert_eq!(
        reply_to_3(&out, 7),
        Some(MutateOutcome::held(retry)),
        "{out:?}"
    );
    assert_eq!(h.core.stats.deleg_gate_recalls, 1);
    assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
}

/// G7: a gate whose journal work is not done holds a settle on a key it owns
/// (`GateSettle::Held`) with its outwait, marked as a gate's. Fails on the
/// parent: a plain `Held`.
#[test]
fn gbusy_g7_the_gate_plan_hold_carries_the_outwait() {
    let mut h = gated_root(false);
    quarantine_in(&h, 1_500);
    let retry = retry_of(&h);
    let op = h.create("s");
    let out = h.step_archived(request(7, 1, op, true));
    assert_eq!(
        reply_to_3(&out, 7),
        Some(MutateOutcome::gate_held(retry, 1_500)),
        "{out:?}"
    );
    assert_eq!(h.core.stats.gate_settles_held, 1);
    assert_eq!(h.core.stats.gate_settles_held_outwait, 1);
    assert_eq!(final_answer(&out, 7), None);
}

// ---- the requester ----

fn deadline_at(h: &Harness, rid: Rid) -> i64 {
    let id = h.core.clients[&rid].deadline;
    match h.core.timer_at(id) {
        Some(TimerAt::Wait(at)) => at.0,
        other => panic!("no deadline timer: {other:?}"),
    }
}

fn window(h: &Harness) -> i64 {
    i64::try_from(Deadlines::new(&h.core.config().clone()).settle_window).expect("ms")
}

fn cap(h: &Harness, rid: Rid) -> i64 {
    h.core.clients[&rid].settle_cap.0
}

fn first_ask(s: &Settling, to: NodeId) -> OpId {
    let asks = settle_asks(&s.start);
    let Some((_, req)) = asks.iter().find(|(n, _)| *n == to) else {
        panic!("no settle ask of node {to}: {:?}", s.start);
    };
    *req
}

/// G3 (M1 of the review): a gate's `Held` holds the settle (no attempt spent,
/// not the lease path) and moves its second deadline to `now + d + w`,
/// capped, rolling with every answer; and it names no holder. Fails on the
/// parent: the gated node is cached as the lease holder.
#[test]
fn gbusy_g3_a_gate_held_holds_the_settle_and_names_no_holder() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let req = first_ask(&s, 1);
    s.r.core.lease.cached_holder = None;
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    answer(&mut s.r, 1, req, MutateOutcome::gate_held(retry, 100));
    let now = s.r.clk().wait.0;
    assert!(now + 100 + w < cap, "the case needs room under the cap");
    assert_eq!(deadline_at(&s.r, rid), now + 100 + w);
    assert_eq!(phase(&s.r, rid), Phase::Backoff);
    assert_eq!(s.r.core.clients[&rid].attempts, 0);
    assert_eq!(s.r.core.lease.cached_holder, None, "named the gate holder");
    // The retry asks node 1 again; a gate's `Held` with nothing known left
    // rolls the deadline one window from its answer.
    s.r.advance(retry);
    let out = fire_due(&mut s.r);
    let asks = settle_asks(&out);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {out:?}");
    };
    answer(&mut s.r, 1, *req, MutateOutcome::gate_held(retry, 0));
    let now = s.r.clk().wait.0;
    assert_eq!(deadline_at(&s.r, rid), now + w);
    assert_eq!(s.r.core.lease.cached_holder, None);
    // A long outwait stops at the cap.
    s.r.advance(retry);
    let out = fire_due(&mut s.r);
    let asks = settle_asks(&out);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {out:?}");
    };
    answer(
        &mut s.r,
        1,
        *req,
        MutateOutcome::gate_held(retry, 1_000_000),
    );
    assert_eq!(deadline_at(&s.r, rid), cap);
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
}

/// M1 of the review (`delegated-designated+unsettled+s3ack` seed 239 shape):
/// a requester whose settle asked a deposed root still in its gate, while it
/// knows the true root (node 1, open and reachable), goes on to the true root
/// and is answered. Fails on the parent: the gate's `Held` names node 3 the
/// holder and every retry goes back to it.
#[test]
fn gbusy_a_deposed_gated_root_does_not_capture_the_settle() {
    let mut s = settling(Policy::Client, Some(3));
    let rid = s.rid;
    let req = first_ask(&s, 3);
    // The requester has learned the true root meanwhile.
    s.r.core.lease.cached_holder = Some(1);
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let mut out = answer(&mut s.r, 3, req, MutateOutcome::gate_held(retry, 5_000));
    let mut asked = vec![3];
    for _ in 0..400 {
        for (to, req) in settle_asks(&out) {
            asked.push(to);
            if to == 1 {
                let done = deliver_to_holder(&mut s, req, &out);
                assert!(!told_in_doubt(&done, rid), "{done:?}");
                assert!(!s.r.core.clients.contains_key(&rid), "not settled");
                assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
                return;
            }
            out = answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 5_000));
        }
        s.r.advance(10);
        out = fire_due(&mut s.r);
    }
    panic!("the true root was never asked: {asked:?}");
}

/// G6 (M1, rule 3 of the spec): a tick probe on the lease path that hears a
/// gate's `Held` moves the deadline (capped) and leaves the phase, the cached
/// holder and the rotation alone (no `ask_hint`). Fails on the parent: the
/// hint is pinned and the deadline does not move.
#[test]
fn gbusy_g6_a_probe_hearing_a_gate_held_moves_the_deadline_only() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let cached = s.r.core.lease.cached_holder;
    let mut probe = None;
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            probe = Some(p);
            break;
        }
    }
    let (to, req) = probe.expect("no tick probe");
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 50));
    let now = s.r.clk().wait.0;
    assert!(now + 50 + w < cap);
    assert_eq!(deadline_at(&s.r, rid), now + 50 + w);
    assert_eq!(phase(&s.r, rid), Phase::WaitingLease);
    assert_eq!(s.r.core.clients[&rid].ask_hint, None, "pinned the gate");
    assert_eq!(s.r.core.lease.cached_holder, cached);
    // Capped.
    let mut probe = None;
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            probe = Some(p);
            break;
        }
    }
    let (to, req) = probe.expect("no second tick probe");
    answer(
        &mut s.r,
        to,
        req,
        MutateOutcome::gate_held(retry, 1_000_000),
    );
    assert_eq!(deadline_at(&s.r, rid), cap);
    assert_eq!(phase(&s.r, rid), Phase::WaitingLease);
}

/// Answer every settle ask with a gate's `Held` (nothing known left) until
/// the op is told; returns when, on the wait clock.
fn hold_until_told(s: &mut Settling, out: Vec<Action>, max_ms: u64) -> Option<i64> {
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    answer_until_told(s, out, max_ms, &MutateOutcome::gate_held(retry, 0))
}

/// Every ask of the settle hears `held`.
pub(super) fn answer_until_told(
    s: &mut Settling,
    mut out: Vec<Action>,
    max_ms: u64,
    held: &MutateOutcome,
) -> Option<i64> {
    let rid = s.rid;
    for _ in 0..max_ms / 10 {
        for (to, req) in settle_asks(&out) {
            out.extend(answer(&mut s.r, to, req, held.clone()));
        }
        if told_in_doubt(&out, rid) {
            return Some(s.r.clk().wait.0);
        }
        s.r.advance(10);
        out = fire_due(&mut s.r);
        if told_in_doubt(&out, rid) {
            return Some(s.r.clk().wait.0);
        }
    }
    None
}

/// G4 (S3 of the review): a gate that never opens holds the settle to its
/// cap, never longer: in `Backoff` at the cap the op is told then; on the
/// lease path ADR-78's final ask adds one forward timeout. (Passes on the
/// parent only in its second half, where the deadline never moved.)
#[test]
fn gbusy_g4_a_gate_that_never_opens_ends_the_settle_at_the_cap() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let at_cap = cap(&s.r, rid);
    let start = std::mem::take(&mut s.start);
    let told = hold_until_told(&mut s, start, 60_000).expect("never told");
    assert_eq!(told, at_cap, "Backoff at the cap");
    assert_eq!(s.r.core.stats.settles_in_doubt_at_cap, 1);
    // On the lease path, the probes hearing the gate's `Held`.
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let at_cap = cap(&s.r, rid);
    let f = i64::try_from(s.r.core.cfg.forward_timeout_ms).expect("ms");
    let told = hold_until_told(&mut s, Vec::new(), 60_000).expect("never told");
    assert_eq!(told, at_cap + f, "the lease path's final ask past the cap");
}

/// G5: a root in its own gate holds its own settle at the second deadline
/// (`now + d + w`, capped), rolling while the gate stands, and ends it in
/// doubt at the cap; fail-before on the parent (told at `settle_until`).
#[test]
fn gbusy_g5_a_gated_root_holds_its_own_settle() {
    let (mut h, rid, d1) = own_settle_at_second_deadline(|_| {});
    let (w, cap) = (window(&h), cap(&h, rid));
    quarantine_in(&h, 100);
    let out = h.step(Event::Timer { id: d1 });
    assert!(!told_in_doubt(&out, rid), "{out:?}");
    let now = h.clk().wait.0;
    assert_eq!(deadline_at(&h, rid), (now + 100 + w).min(cap));
    assert_eq!(h.core.stats.settles_held_for_own_gate, 1);
    // It rolls: the next deadline, the quarantine past, one window on.
    let mut held = 1;
    let mut told_at = None;
    for _ in 0..10 {
        let at = deadline_at(&h, rid);
        let ahead = u64::try_from(at - h.clk().wait.0).expect("ahead");
        h.advance(ahead);
        // (The tenure renewed, the gate standing: a lease whose term ran
        // out stops the hold, `gbusy_g5_the_own_hold_has_the_root_answers_guards`.)
        let gate = h.core.lease.gate;
        h.hold(2, gate);
        let id = h.core.clients[&rid].deadline;
        let out = h.step(Event::Timer { id });
        if told_in_doubt(&out, rid) {
            told_at = Some(h.clk().wait.0);
            break;
        }
        held += 1;
        let now = h.clk().wait.0;
        assert_eq!(deadline_at(&h, rid), (now + w).min(cap));
    }
    assert!(held >= 2, "the hold did not roll");
    assert_eq!(told_at, Some(cap));
}

/// G5 negatives: the own settle is not held by a fence-only gate, a lost or
/// releasing lease, or when the log already answers the rid.
#[test]
fn gbusy_g5_the_own_hold_has_the_root_answers_guards() {
    for (name, prep) in [
        (
            "fence-only",
            (|h: &mut Harness| {
                h.core.lease.gate.as_mut().expect("gate").fence_only = true;
            }) as fn(&mut Harness),
        ),
        ("lost", |h: &mut Harness| h.core.lease.lost = true),
        ("releasing", |h: &mut Harness| h.core.lease.releasing = true),
        ("expired", |h: &mut Harness| h.advance(11_000)),
        ("no lease held", |h: &mut Harness| h.core.lease.held = None),
    ] {
        let (mut h, rid, d1) = own_settle_at_second_deadline(|_| {});
        prep(&mut h);
        let out = h.step(Event::Timer { id: d1 });
        assert_eq!(h.core.stats.settles_held_for_own_gate, 0, "{name}: {out:?}");
        let _ = rid;
    }
    // The log answers the rid: told, not held.
    let (mut h, rid, d1) = own_settle_at_second_deadline(|_| {});
    let op = h.core.clients[&rid].op.clone();
    constellation_meta::execute_mutate(&h.meta, &op, Some(rid)).unwrap();
    let out = h.step(Event::Timer { id: d1 });
    assert_eq!(h.core.stats.settles_held_for_own_gate, 0, "{out:?}");
    assert!(!h.core.clients.contains_key(&rid), "not answered: {out:?}");
}

/// A gated root (node 1, journal work not done) with `/d` delegated to node
/// 4, unreachable: its own create in `/d` settles and reaches its second
/// deadline. Returns the harness, the rid and the second deadline's timer,
/// due now.
fn own_settle_at_second_deadline(prep: impl FnOnce(&mut Harness)) -> (Harness, Rid, TimerId) {
    let mut h = gated_root(false);
    h.core.cfg.delegation = true;
    let dir = delegated_to_me(&h.meta, 4);
    prep(&mut h);
    let gate = h.core.lease.gate;
    let rid = h.rid(1);
    let op = create_in(&h, dir, "own");
    h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    // To the first deadline, then the second, firing what is due.
    for _ in 0..2 {
        assert!(h.core.clients.contains_key(&rid), "answered early");
        let at = deadline_at(&h, rid);
        loop {
            let left = at - h.clk().wait.0;
            if left <= 0 {
                break;
            }
            h.advance(u64::try_from(left.min(100)).expect("ms"));
            let id = h.core.clients.get(&rid).map(|c| c.deadline);
            let due: Vec<TimerId> = h
                .core
                .timers
                .iter()
                .filter(|(t, (_, at))| {
                    Some(**t) != id && matches!(at, TimerAt::Wait(w) if *w <= h.clk().wait)
                })
                .map(|(t, _)| *t)
                .collect();
            for t in due {
                h.step(Event::Timer { id: t });
            }
        }
        let id = h.core.clients[&rid].deadline;
        if h.core.clients[&rid].settle {
            // (The harness's tenure is 10 s: renewed, the gate standing.)
            h.hold(2, gate);
            return (h, rid, id);
        }
        h.step(Event::Timer { id });
    }
    panic!("the own op did not reach its second deadline");
}

/// G8 (class A of the screen, `flex-tight+unsettled` seed 707 at lr): a tick
/// probe's gate `Held` heard while the settle waits on the lease, its claim
/// extension not yet taken, moves the deadline by the gate's hold and keeps
/// the one-shot claim extension: when the moved deadline fires after the
/// wait has ended (here in `Backoff`) with the lease claimable later, it
/// moves to the claim and one acquire retry, capped, once. Fails without the
/// cure: the op is told in doubt at the moved deadline.
#[test]
fn gbusy_g8_a_gate_held_keeps_the_lease_waits_claim_extension() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let mut probe = None;
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            probe = Some(p);
            break;
        }
    }
    let (to, req) = probe.expect("no tick probe");
    assert!(matches!(
        phase(&s.r, rid),
        Phase::WaitingLease | Phase::AcquireRetry
    ));
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    let moved = s.r.clk().wait.0 + w;
    assert_eq!(deadline_at(&s.r, rid), moved);
    // The wait ends (a forward is in its back-off), and a fresh read of node
    // 1's lease lets this node claim it later.
    let c = s.r.core.clients.get_mut(&rid).expect("op");
    c.phase = Phase::Backoff;
    let ttl = u64::try_from(w).expect("ms");
    let body = Lease {
        ttl_ms: ttl,
        ..lease_of(1, 1, s.r.now.0 + i64::try_from(ttl).expect("ms"))
    };
    let ahead = u64::try_from(moved - s.r.clk().wait.0 - 1).expect("ahead");
    s.r.advance(ahead);
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
    let due =
        s.r.core
            .lease
            .claim_due(&s.r.core.cfg)
            .expect("claimable later");
    let claim = due.plus(s.r.core.cfg.acquire_retry_max_ms).0.min(cap);
    assert!(
        claim > moved,
        "the case needs the claim after the moved deadline"
    );
    s.r.advance(1);
    let id = s.r.core.clients[&rid].deadline;
    let out = s.r.step(Event::Timer { id });
    assert!(
        !told_in_doubt(&out, rid),
        "the claim extension was lost: {out:?}"
    );
    assert_eq!(deadline_at(&s.r, rid), claim);
    assert!(s.r.core.clients[&rid].deadline_extended);
    assert!(
        !s.r.core.clients[&rid].claim_owed,
        "an owed claim is cleared when taken"
    );
    // Recorded: a later move can only lengthen it (review S1).
    assert_eq!(s.r.core.clients[&rid].settle_until.0, claim);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 1);
    // Once: the next firing ends the op, even with the lease claimable later
    // again (a fresh read).
    let ahead = u64::try_from(claim - s.r.clk().wait.0 - 1).expect("ahead");
    s.r.advance(ahead);
    let body = Lease {
        ttl_ms: ttl,
        ..lease_of(1, 2, s.r.now.0 + i64::try_from(ttl).expect("ms"))
    };
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
    s.r.advance(1);
    let id = s.r.core.clients[&rid].deadline;
    s.r.step(Event::Timer { id });
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 1);
    assert_eq!(s.r.core.stats.client_deadlines_extended, 1);
}

/// G9 (`flex-tight-late-applied-shortcut+unsettled` seed 700 at lr; ADR-83):
/// the same, with the lease claimable later than the gate's hold ends at the
/// time of the gate's `Held`: the deadline moves to the claim and one
/// acquire retry at once (the later of the two, capped), and the one-shot is
/// not spent (still owed to the moved deadline). Fails without the cure: the
/// deadline is the hold's.
#[test]
fn gbusy_g9_a_gate_held_takes_a_later_claim_at_once() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let ttl = u64::try_from(2 * w).expect("ms");
    let body = Lease {
        ttl_ms: ttl,
        ..lease_of(1, 1, s.r.now.0 + i64::try_from(ttl).expect("ms"))
    };
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
    let due =
        s.r.core
            .lease
            .claim_due(&s.r.core.cfg)
            .expect("claimable later");
    let claim = due.plus(s.r.core.cfg.acquire_retry_max_ms).0.min(cap);
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let mut probe = None;
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            probe = Some(p);
            break;
        }
    }
    let (to, req) = probe.expect("no tick probe");
    assert!(matches!(
        phase(&s.r, rid),
        Phase::WaitingLease | Phase::AcquireRetry
    ));
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    let now = s.r.clk().wait.0;
    assert!(claim > now + w, "the case needs the claim after the hold");
    assert_eq!(deadline_at(&s.r, rid), claim);
    assert!(
        !s.r.core.clients[&rid].deadline_extended,
        "spent at the move"
    );
    assert!(s.r.core.clients[&rid].claim_owed);
}

/// G8b/G9b: both ways of keeping the claim stay under the settle's cap (a
/// lease claimable only past it). Fail if the keep is uncapped.
#[test]
fn gbusy_g8b_the_kept_claim_never_passes_the_cap() {
    for owed in [false, true] {
        let mut s = settling(Policy::Client, Some(1));
        let rid = s.rid;
        onto_the_lease_path(&mut s);
        let (w, cap) = (window(&s.r), cap(&s.r, rid));
        let far = |s: &mut Settling| {
            let ttl = u64::try_from(cap - s.r.clk().wait.0 + 10 * w).expect("ms");
            let body = Lease {
                ttl_ms: ttl,
                ..lease_of(1, 1, s.r.now.0 + i64::try_from(ttl).expect("ms"))
            };
            let now = s.r.clk();
            s.r.core.lease.observe(now, Some(&(body, tag())));
        };
        if !owed {
            far(&mut s);
        }
        let retry = s.r.core.cfg.recall_hold_ms.max(50);
        let mut probe = None;
        for _ in 0..300 {
            s.r.advance(10);
            let out = fire_due(&mut s.r);
            if let Some(p) = settle_asks(&out).first().copied() {
                probe = Some(p);
                break;
            }
        }
        let (to, req) = probe.expect("no tick probe");
        answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
        if !owed {
            assert_eq!(deadline_at(&s.r, rid), cap, "moved at once");
            assert!(
                !s.r.core.clients[&rid].deadline_extended,
                "spent at the move"
            );
            continue;
        }
        let moved = deadline_at(&s.r, rid);
        s.r.core.clients.get_mut(&rid).expect("op").phase = Phase::Backoff;
        far(&mut s);
        let ahead = u64::try_from(moved - s.r.clk().wait.0).expect("ahead");
        s.r.advance(ahead);
        let id = s.r.core.clients[&rid].deadline;
        s.r.step(Event::Timer { id });
        assert_eq!(deadline_at(&s.r, rid), cap, "owed");
    }
}

/// G10 (inverted by ADR-83's review M1): a gate's `Held` to an ordinary
/// forward (the op not waiting on the lease) owes the claim extension too:
/// its moved deadline, fired in `Backoff` with the lease claimable later,
/// takes the claim (capped) instead of ending the settle (seed 1760 of
/// `sticky-s4-idle+unsettled+s3ack` at lr: the hold moved the deadline past
/// where plan 43 C7b would have fired in the lease wait).
#[test]
fn gbusy_g10_a_claim_is_owed_outside_the_lease_wait() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let asks = settle_asks(&s.start);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of node 1: {:?}", s.start);
    };
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    // (Later than the settle's start, so the hold moves the deadline.)
    s.r.advance(100);
    let before = deadline_at(&s.r, rid);
    answer(&mut s.r, 1, *req, MutateOutcome::gate_held(retry, 0));
    assert!(
        deadline_at(&s.r, rid) > before,
        "the hold did not move the deadline"
    );
    assert!(s.r.core.clients[&rid].claim_owed);
    let w = window(&s.r);
    let ttl = u64::try_from(2 * w).expect("ms");
    let body = Lease {
        ttl_ms: ttl,
        ..lease_of(1, 1, s.r.now.0 + i64::try_from(ttl).expect("ms"))
    };
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
    let moved = deadline_at(&s.r, rid);
    let ahead = u64::try_from(moved - s.r.clk().wait.0).expect("ahead");
    s.r.advance(ahead);
    s.r.core.clients.get_mut(&rid).expect("op").phase = Phase::Backoff;
    let id = s.r.core.clients[&rid].deadline;
    let out = s.r.step(Event::Timer { id });
    assert!(!told_in_doubt(&out, rid), "the claim was lost: {out:?}");
    let due = s.r.core.lease.claim_due(&s.r.core.cfg).expect("claim");
    let claim = due
        .plus(s.r.core.cfg.acquire_retry_max_ms)
        .0
        .min(cap(&s.r, rid));
    assert_eq!(deadline_at(&s.r, rid), claim);
    assert!(s.r.core.clients[&rid].deadline_extended);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 1);
}

/// The next settle probe of the tick (at most 3 s on).
fn next_probe(s: &mut Settling) -> (NodeId, OpId) {
    for _ in 0..300 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if let Some(p) = settle_asks(&out).first().copied() {
            return p;
        }
    }
    panic!("no tick probe");
}

/// Node 1's lease, first seen now, with `ttl_ms` of TTL.
fn see_lease(s: &mut Settling, ttl_ms: u64, epoch: u64) {
    let body = Lease {
        ttl_ms,
        ..lease_of(1, epoch, s.r.now.0 + i64::try_from(ttl_ms).expect("ms"))
    };
    let now = s.r.clk();
    s.r.core.lease.observe(now, Some(&(body, tag())));
}

/// G11 (review M1): an owed claim is capped by the settle's cap also when
/// the moved deadline fires while the settle still waits on the lease (the
/// gate's probes roll the deadline to the cap in `WaitingLease`), with a
/// fresh read of the lease claimable only far past the cap. Fails without
/// the cap: the plan 43 C7b extension runs to the claim.
#[test]
fn gbusy_g11_an_owed_claim_is_capped_while_still_waiting() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let (to, req) = next_probe(&mut s);
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    assert!(s.r.core.clients[&rid].claim_owed);
    let moved = deadline_at(&s.r, rid);
    assert!(moved < cap);
    let ahead = u64::try_from(moved - s.r.clk().wait.0 - 1).expect("ahead");
    s.r.advance(ahead);
    let far = u64::try_from(cap - s.r.clk().wait.0 + 10 * w).expect("ms");
    see_lease(&mut s, far, 1);
    s.r.advance(1);
    assert!(matches!(
        phase(&s.r, rid),
        Phase::WaitingLease | Phase::AcquireRetry
    ));
    let id = s.r.core.clients[&rid].deadline;
    s.r.step(Event::Timer { id });
    assert_eq!(deadline_at(&s.r, rid), cap);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 1);
}

/// G11b (review S2): a claim the cap leaves no room for moves nothing and is
/// not counted: the deadline fires at the cap and the settle ends there.
#[test]
fn gbusy_g11b_a_claim_at_the_cap_is_no_extension() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let (to, req) = next_probe(&mut s);
    answer(
        &mut s.r,
        to,
        req,
        MutateOutcome::gate_held(retry, 1_000_000),
    );
    assert_eq!(deadline_at(&s.r, rid), cap);
    assert!(s.r.core.clients[&rid].claim_owed);
    let ahead = u64::try_from(cap - s.r.clk().wait.0 - 1).expect("ahead");
    s.r.advance(ahead);
    let far = u64::try_from(10 * w).expect("ms");
    see_lease(&mut s, far, 1);
    s.r.advance(1);
    let id = s.r.core.clients[&rid].deadline;
    s.r.step(Event::Timer { id });
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
    assert!(!s
        .r
        .core
        .clients
        .get(&rid)
        .is_some_and(|c| c.deadline_extended));
}

/// Review S5a: a claim earlier than the gate's hold is not taken (it would
/// shorten the hold and spend the one-shot): the deadline is the hold's and
/// the claim stays owed.
#[test]
fn gbusy_g12_an_earlier_claim_is_not_taken_at_the_move() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let (w, cap) = (window(&s.r), cap(&s.r, rid));
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let (to, req) = next_probe(&mut s);
    // Claimable 100 ms from now; the gate's hold runs longer.
    see_lease(&mut s, 100, 1);
    let due = s.r.core.lease.claim_due(&s.r.core.cfg).expect("claim");
    let claim = due.plus(s.r.core.cfg.acquire_retry_max_ms).0;
    let d = u64::try_from(claim - s.r.clk().wait.0).expect("ms") + 1_000;
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, d));
    let now = s.r.clk().wait.0;
    let held = now + i64::try_from(d).expect("ms") + w;
    assert!(
        claim > now && claim < held && held < cap,
        "the case needs it"
    );
    assert_eq!(deadline_at(&s.r, rid), held);
    assert!(!s.r.core.clients[&rid].deadline_extended);
    assert!(s.r.core.clients[&rid].claim_owed);
}

/// Review S5b: a settle whose claim extension was already spent takes no
/// second one from a gate's `Held`.
#[test]
fn gbusy_g12b_a_spent_claim_is_not_taken_again() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let w = window(&s.r);
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    s.r.core
        .clients
        .get_mut(&rid)
        .expect("op")
        .deadline_extended = true;
    see_lease(&mut s, u64::try_from(2 * w).expect("ms"), 1);
    let (to, req) = next_probe(&mut s);
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    assert_eq!(deadline_at(&s.r, rid), s.r.clk().wait.0 + w);
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
    assert!(!s.r.core.clients[&rid].claim_owed);
}

/// Review S5c: a frozen-path probe (ADR-58 C2, not the tick's) hears a gate's
/// `Held` as it hears `Busy`: no adoption (the phase and `held_by` stay), the
/// deadline moves.
#[test]
fn gbusy_g6b_a_frozen_path_probe_hears_a_gate_held() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let w = window(&s.r);
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let (to, req) = next_probe(&mut s);
    s.r.core.clients.get_mut(&rid).expect("op").probe_tick = false;
    let before = phase(&s.r, rid);
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    assert_eq!(phase(&s.r, rid), before);
    assert_eq!(s.r.core.clients[&rid].held_by, None);
    assert_eq!(deadline_at(&s.r, rid), s.r.clk().wait.0 + w);
}

/// Review S5d: under `ack=s3`, a gated root's own settle that ADR-77's hold
/// applies to (it touched a holder's generation, the root alive and
/// undecided) is held by ADR-77 first (uncapped), not by the own-gate hold.
#[test]
fn gbusy_g5b_adr77s_hold_comes_before_the_own_gate_hold() {
    let (mut h, rid, d1) = own_settle_at_second_deadline(|_| {});
    h.core.cfg.ack_s3 = true;
    let now = h.clk().wait;
    let c = h.core.clients.get_mut(&rid).expect("op");
    c.ns_open_sends = 1;
    c.undecided_at = Some(now);
    let out = h.step(Event::Timer { id: d1 });
    assert!(!told_in_doubt(&out, rid), "{out:?}");
    assert_eq!(h.core.stats.unsettled_held_for_holder_commit, 1);
    assert_eq!(h.core.stats.settles_held_for_own_gate, 0);
}

/// Review S5e: inside its expiry margin but not expired, the gate still
/// holds the settle (`holds_unexpired`, not `usable`).
#[test]
fn gbusy_g2c_inside_the_expiry_margin_the_gate_still_holds() {
    let (mut h, dir) = fenced_gate();
    let margin = h.core.cfg.expiry_margin_ms;
    // (The harness's tenure is 10 s from the hold.)
    h.advance(10_000 - margin / 2);
    assert!(!h.core.lease.usable(h.clk(), &h.core.cfg));
    assert!(h.core.lease.holds_unexpired(h.clk(), &h.core.cfg));
    let got = settle_on(&mut h, dir, 7);
    assert!(
        matches!(
            got,
            Some(MutateOutcome::Held {
                kind: constellation_meta::HoldKind::Gate,
                ..
            })
        ),
        "{got:?}"
    );
}

/// Review S3: the plan's own hold (`GateSettle::Held`) carries the gate's
/// outwait only where the shared predicate holds: a fence-only gate or a
/// term run out answers the plain `Held` it did before.
#[test]
fn gbusy_g7b_the_gate_plan_hold_has_the_guard() {
    let retry = retry_of(&gated_root(false));
    for (name, prep) in [
        (
            "fence-only",
            (|h: &mut Harness| {
                h.core.lease.gate.as_mut().expect("gate").fence_only = true;
            }) as fn(&mut Harness),
        ),
        ("expired", |h: &mut Harness| h.advance(11_000)),
    ] {
        let mut h = gated_root(false);
        prep(&mut h);
        let op = h.create("s");
        let out = h.step_archived(request(7, 1, op, true));
        assert_eq!(
            reply_to_3(&out, 7),
            Some(MutateOutcome::held(retry)),
            "{name}: {out:?}"
        );
        assert_eq!(h.core.stats.gate_settles_held_outwait, 0, "{name}");
    }
}

/// Review S4: a requester with no cached holder whose settle a deposed gated
/// root holds asks only that root (its `held_by`; no rotation on the
/// forward path) until the root's term runs out; the settle then ends by its
/// last gate `Held` and a window (and one forward timeout), not later: the
/// root's own term bounds the capture.
#[test]
fn gbusy_a_deposed_gated_roots_term_bounds_the_capture() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    s.holder.core.lease.gate = Some(crate::core::lease::PendingGate {
        epoch: 1,
        takeover: true,
        marker_shipped: true,
        drained: false,
        fast_prev: false,
        backup_tail_epoch: None,
        shippable: false,
        fence_only: false,
    });
    s.r.core.lease.cached_holder = None;
    let w = window(&s.r);
    let f = i64::try_from(s.r.core.cfg.forward_timeout_ms).expect("ms");
    let mut out = std::mem::take(&mut s.start);
    let (mut last_gate, mut told_at, mut others) = (None, None, 0);
    for _ in 0..6_000 {
        for (to, req) in settle_asks(&out) {
            if to != 1 {
                others += 1;
                continue;
            }
            let done = deliver_to_holder(&mut s, req, &out);
            if s.holder
                .core
                .gate_settle_outwait(s.holder.clk(), &s.holder.meta)
                .is_some()
            {
                last_gate = Some(s.r.clk().wait.0);
            }
            if told_in_doubt(&done, rid) {
                told_at = Some(s.r.clk().wait.0);
            }
        }
        if told_at.is_some() || !s.r.core.clients.contains_key(&rid) {
            break;
        }
        s.r.advance(10);
        s.holder.advance(10);
        out = fire_due(&mut s.r);
        if told_in_doubt(&out, rid) {
            told_at = Some(s.r.clk().wait.0);
            break;
        }
    }
    let last = last_gate.expect("the gate never held the settle");
    assert!(
        !s.holder
            .core
            .lease
            .holds_unexpired(s.holder.clk(), &s.holder.core.cfg),
        "the root's term did not run out in the test"
    );
    let told = told_at.expect("never told");
    assert!(
        told <= last + w + f,
        "told at {told}, the last gate Held at {last}"
    );
    assert_eq!(others, 0, "a node other than the gated root was asked");
}

/// Review N1: an owed claim is owed to one firing. Forfeited there (no claim
/// then; the final ask keeps the settle one forward timeout), it is not
/// taken at a later firing when the lease becomes claimable.
#[test]
fn gbusy_g13_a_forfeited_owed_claim_is_not_taken_later() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let w = window(&s.r);
    let retry = s.r.core.cfg.recall_hold_ms.max(50);
    let (to, req) = next_probe(&mut s);
    answer(&mut s.r, to, req, MutateOutcome::gate_held(retry, 0));
    assert!(s.r.core.clients[&rid].claim_owed);
    let moved = deadline_at(&s.r, rid);
    let ahead = u64::try_from(moved - s.r.clk().wait.0).expect("ahead");
    s.r.advance(ahead);
    let id = s.r.core.clients[&rid].deadline;
    let out = s.r.step(Event::Timer { id });
    assert!(
        !told_in_doubt(&out, rid),
        "no final ask kept the settle: {out:?}"
    );
    assert!(!s.r.core.clients[&rid].claim_owed, "not forfeited");
    // Out of the lease wait, and the lease claimable later now.
    s.r.core.clients.get_mut(&rid).expect("op").phase = Phase::Backoff;
    see_lease(&mut s, u64::try_from(w).expect("ms"), 1);
    let at = deadline_at(&s.r, rid);
    let ahead = u64::try_from(at - s.r.clk().wait.0).expect("ahead");
    s.r.advance(ahead);
    let id = s.r.core.clients[&rid].deadline;
    s.r.step(Event::Timer { id });
    assert_eq!(s.r.core.stats.gate_outwait_claims_kept, 0);
    assert!(
        !s.r.core.clients.contains_key(&rid),
        "the settle did not end"
    );
}
