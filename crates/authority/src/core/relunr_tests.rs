//! relunr: ADR-85 (Q-RELEASE-UNRESOLVED-HELD: a root whose release is in
//! doubt holds a peer's settle's deadline). The root answers the plain `Held`
//! it always answered, with an outwait of 0, while its term has not run out;
//! the requester needs no change (ADR-82's plain-kind outwait). A child of
//! `tests`: it uses its `Harness`, the release-in-doubt helpers, the settle
//! requests of `c2g_settle` and the settling requester of `qsla`.

use super::c2g_settle::{reply_to_3, request};
use super::qsla::{
    answer, fire_due, onto_the_lease_path, phase, settle_asks, settling, told_in_doubt,
};
use super::*;
use crate::core::client::Phase;
use constellation_meta::HoldKind;

fn retry_of(h: &Harness) -> u64 {
    h.core.cfg.recall_hold_ms.max(50)
}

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

fn ms(v: i64) -> u64 {
    u64::try_from(v).expect("non-negative ms")
}

/// A root (node 1) holding the lease whose handoff release CAS got no answer
/// and whose re-read failed: `release_unresolved`, fenced. Returns the lease
/// the release replaced and the actions of the failed re-read.
fn in_doubt() -> (Harness, Lease, Vec<Action>) {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let (mine, out) = super::unresolved_release(&mut h);
    assert!(h.core.release_unresolved.is_some(), "not in doubt: {out:?}");
    assert!(h.core.lease.releasing, "the case needs the fence");
    (h, mine, out)
}

/// Node 3's settle (or op, `settle: false`) `req` reaches `h`; its answer.
fn ask(h: &mut Harness, req: u64, seq: u64, settle: bool) -> Option<MutateOutcome> {
    let op = h.create(&format!("s{seq}"));
    let out = h.step(request(req, seq, op, settle));
    reply_to_3(&out, req)
}

// ---- the root ----

/// R1 (`flex-tight-late-applied+unsettled` seed 1547 at lr, 1508, 1036): a
/// root in doubt about its release answers a peer's settle the plain `Held`
/// with an outwait of 0, counted per reply, and journals and refuses
/// nothing. Fails on the parent: `outwait_ms: None`.
#[test]
fn relunr_r1_a_release_in_doubt_holds_a_settle() {
    let (mut h, _, _) = in_doubt();
    let journaled = h.core.stats.refusals_journaled;
    let refused = h.core.stats.settles_refused;
    let got = ask(&mut h, 7, 1, true);
    assert_eq!(
        got,
        Some(MutateOutcome::held_outwait(retry_of(&h), 0)),
        "the settle's answer"
    );
    assert!(matches!(
        got,
        Some(MutateOutcome::Held {
            kind: HoldKind::Plain,
            outwait_ms: Some(0),
            ..
        })
    ));
    assert_eq!(h.core.stats.release_unresolved_held, 1);
    assert_eq!(h.core.stats.release_unresolved_settles_held, 1);
    assert_eq!(h.core.stats.settles_held_releasing, 0);
    assert_eq!(h.core.stats.gate_settles_held_outwait, 0);
    assert_eq!(h.core.stats.refusals_journaled, journaled);
    assert_eq!(h.core.stats.settles_refused, refused);
    assert!(
        h.core.release_unresolved.is_some(),
        "the hold ended the doubt"
    );
}

/// R1b (review S7): the same answer while the renewal CAS of a healed doubt
/// is in flight (`Phase::ReleaseRenew`), the state a node is in for most of
/// a doubt whose path to S3 came back.
#[test]
fn relunr_r1b_the_hold_stands_with_the_renewal_in_flight() {
    let (mut h, mine, out) = in_doubt();
    let timer = timers(&out, TimerKind::ReleaseReread)[0];
    let (_renew, _) = super::own_reread_keeps(&mut h, timer, &mine);
    assert!(h.core.lease.holds_unexpired(h.clk(), &h.core.cfg));
    let got = ask(&mut h, 7, 1, true);
    assert_eq!(got, Some(MutateOutcome::held_outwait(retry_of(&h), 0)));
    assert_eq!(h.core.stats.release_unresolved_settles_held, 1);
}

/// R2: an op that is not a settle keeps today's plain `Held` (no outwait),
/// and is not counted as a held settle.
#[test]
fn relunr_r2_a_non_settle_keeps_its_plain_held() {
    let (mut h, _, _) = in_doubt();
    let got = ask(&mut h, 7, 1, false);
    assert_eq!(
        got,
        Some(MutateOutcome::held(retry_of(&h))),
        "the op's answer"
    );
    assert_eq!(h.core.stats.release_unresolved_held, 1);
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0);
}

/// R3: a settle with no request to answer (`req` 0) gets nothing and is not
/// counted.
#[test]
fn relunr_r3_no_request_no_hold() {
    let (mut h, _, _) = in_doubt();
    let op = h.create("s");
    let out = h.step(request(0, 1, op, true));
    assert_eq!(reply_to_3(&out, 0), None, "{out:?}");
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0);
}

/// R4 (review M2): the guard is `holds_unexpired`. (i) The term ran out
/// before the reread timer fired: no outwait. (ii) The lease marked lost
/// with the fence still up: no outwait. (iii) Inside the expiry margin, the
/// term not run out: still the outwait. Each case kills a weaker guard.
#[test]
fn relunr_r4_the_hold_ends_with_the_term() {
    // (i)
    let (mut h, _, _) = in_doubt();
    let left = h
        .core
        .lease
        .honour_left_ms(h.clk(), &h.core.cfg)
        .expect("held");
    h.advance(ms(left + 1));
    assert!(!h.core.lease.holds_unexpired(h.clk(), &h.core.cfg));
    assert!(
        h.core.release_unresolved.is_some(),
        "the timer is not fired"
    );
    let got = ask(&mut h, 7, 1, true);
    assert_eq!(got, Some(MutateOutcome::held(retry_of(&h))), "expired");
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0, "expired");
    // (ii)
    let (mut h, _, _) = in_doubt();
    h.core.lease.lost = true;
    assert!(h.core.lease.releasing && h.core.lease.held.is_some());
    let got = ask(&mut h, 7, 1, true);
    assert_eq!(got, Some(MutateOutcome::held(retry_of(&h))), "lost");
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0, "lost");
    // (iii)
    let (mut h, _, _) = in_doubt();
    let left = h
        .core
        .lease
        .honour_left_ms(h.clk(), &h.core.cfg)
        .expect("held");
    let margin = i64::try_from(h.core.cfg.expiry_margin_ms).expect("ms");
    assert!(left > margin, "the case needs room before the margin");
    h.advance(ms(left - margin / 2));
    assert!(
        !h.core.lease.usable(h.clk(), &h.core.cfg),
        "not inside the margin"
    );
    assert!(h.core.lease.holds_unexpired(h.clk(), &h.core.cfg));
    let got = ask(&mut h, 7, 1, true);
    assert_eq!(
        got,
        Some(MutateOutcome::held_outwait(retry_of(&h), 0)),
        "inside the margin"
    );
    assert_eq!(h.core.stats.release_unresolved_settles_held, 1, "margin");
}

/// R5 (control): the doubt given up at the honour end (the reread timer):
/// the next settle is answered a plain `Held` with no outwait (not by this
/// arm: the doubt is over), not the hold. The hold ends with the doubt.
#[test]
fn relunr_r5_the_hold_ends_with_the_give_up() {
    let (mut h, _, out) = in_doubt();
    let timer = timers(&out, TimerKind::ReleaseReread)[0];
    let left = h
        .core
        .lease
        .honour_left_ms(h.clk(), &h.core.cfg)
        .expect("held");
    h.advance(ms(left));
    h.step(Event::Timer { id: timer });
    assert!(h.core.release_unresolved.is_none(), "not given up");
    assert_eq!(h.core.stats.release_unresolved_gave_up, 1);
    let got = ask(&mut h, 7, 1, true).expect("the settle is answered");
    assert_eq!(got, MutateOutcome::held(retry_of(&h)), "{got:?}");
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0);
}

/// R6 (control): a shutdown while in doubt gives up at once: the next
/// settle is answered the plain `Held` with no outwait, not the hold.
#[test]
fn relunr_r6_a_shutdown_ends_the_hold() {
    let (mut h, _, _) = in_doubt();
    h.step(Event::Control {
        op: OpId(902),
        req: Control::Shutdown,
    });
    assert!(h.core.release_unresolved.is_none());
    let got = ask(&mut h, 7, 1, true).expect("the settle is answered");
    assert_eq!(got, MutateOutcome::held(retry_of(&h)), "{got:?}");
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0);
}

/// R7 (review S7): the doubt resolved by a peer's read, as deposed (another
/// holder) and as landed (the release): the next settle is answered
/// `Busy` (deposed) or `NotHolder` (landed), not held.
#[test]
fn relunr_r7_a_resolved_doubt_holds_nothing() {
    for landed in [false, true] {
        let (mut h, mine, out) = in_doubt();
        let to = if landed { 4 } else { 2 };
        let req = super::probe_to(&out, to);
        let mut read = mine.clone();
        if landed {
            read.released = true;
        } else {
            read.holder = 3;
            read.epoch = 2;
        }
        h.step(super::probe_reply(
            to,
            req,
            crate::event::ProbedLease::Object(read),
        ));
        assert!(h.core.release_unresolved.is_none(), "landed {landed}");
        assert!(h.core.lease.held.is_none(), "landed {landed}");
        let got = ask(&mut h, 7, 1, true).expect("the settle is answered");
        // Deposed: `Busy` (the lease is lost); landed: `NotHolder` (no
        // lease held).
        let want = if landed {
            matches!(got, MutateOutcome::NotHolder { .. })
        } else {
            got == MutateOutcome::Busy
        };
        assert!(want, "landed {landed}: {got:?}");
        assert_eq!(
            h.core.stats.release_unresolved_settles_held, 0,
            "landed {landed}"
        );
    }
}

/// R8 (review S7): the doubt resolved as kept (its own renewal CAS landed):
/// the fence is lifted and the next settle is answered (refused for good),
/// not held.
#[test]
fn relunr_r8_a_kept_lease_answers_the_settle() {
    let (mut h, mine, out) = in_doubt();
    let timer = timers(&out, TimerKind::ReleaseReread)[0];
    let (renew, _) = super::own_reread_keeps(&mut h, timer, &mine);
    h.step(Event::S3 {
        op: renew,
        result: S3Result::LeasePut(Ok(tag())),
    });
    assert!(!h.core.lease.releasing, "the fence stayed");
    assert!(h.core.release_unresolved.is_none());
    let op = h.create("s");
    let out = h.step_archived(request(7, 1, op, true));
    assert_eq!(
        reply_to_3(&out, 7),
        Some(MutateOutcome::Abandoned),
        "{out:?}"
    );
    assert_eq!(h.core.stats.release_unresolved_settles_held, 0);
}

// ---- the requester (no code change: the bound of the chain) ----

/// R9 (review S7): a settle in `Backoff` on a root in doubt, answered the
/// held `Held` at every ask, rolls its deadline one window each time up to
/// its settle cap and never past it, and is told in doubt by the cap (no
/// final ask from `Backoff`, at most one forward timeout).
#[test]
fn relunr_r9_a_chain_of_holds_stops_at_the_cap() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    let retry = retry_of(&s.r);
    let w = window(&s.r);
    let cap = s.r.core.clients[&rid].settle_cap.0;
    let f = i64::try_from(s.r.core.cfg.forward_timeout_ms).expect("ms");
    let mut out = std::mem::take(&mut s.start);
    let mut held = 0;
    let mut told = None;
    for _ in 0..10_000 {
        if told_in_doubt(&out, rid) {
            told = Some(s.r.clk().wait.0);
            break;
        }
        for (to, req) in settle_asks(&out) {
            assert_eq!(to, 1, "asked another node: {out:?}");
            answer(&mut s.r, to, req, MutateOutcome::held_outwait(retry, 0));
            held += 1;
            let now = s.r.clk().wait.0;
            let c = &s.r.core.clients[&rid];
            assert_eq!(c.attempts, 0, "an attempt was spent");
            assert_eq!(phase(&s.r, rid), Phase::Backoff);
            let at = deadline_at(&s.r, rid);
            assert!(at <= cap, "past the cap: {at} > {cap}");
            assert!(at >= (now + w).min(cap), "not moved: {at}");
        }
        s.r.advance(10);
        out = fire_due(&mut s.r);
    }
    let told = told.expect("never told");
    assert!(held > 3, "the chain was not exercised ({held})");
    assert!(told >= cap, "told before the cap: {told} < {cap}");
    assert!(told <= cap + f, "told at {told}, the cap {cap}, f {f}");
}

/// R10 (review S7): on the lease path, ADR-78's tick probes hear the held
/// `Held` and roll the deadline to the cap; the final ask (one forward
/// timeout past it, uncapped and once) adopts the same answer, whose FX-3 (c)
/// grace and outwait then move nothing: neither later nor earlier.
#[test]
fn relunr_r10_a_final_asks_held_moves_nothing_at_the_cap() {
    let mut s = settling(Policy::Client, Some(1));
    let rid = s.rid;
    onto_the_lease_path(&mut s);
    let retry = retry_of(&s.r);
    let cap = s.r.core.clients[&rid].settle_cap.0;
    let mut final_ask = None;
    for _ in 0..10_000 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if told_in_doubt(&out, rid) {
            panic!("told before a final ask");
        }
        let asks = settle_asks(&out);
        if s.r.clk().wait.0 >= cap && !asks.is_empty() {
            final_ask = Some(asks[0]);
            break;
        }
        for (to, req) in asks {
            answer(&mut s.r, to, req, MutateOutcome::held_outwait(retry, 0));
            assert!(deadline_at(&s.r, rid) <= cap, "past the cap");
        }
    }
    let (to, req) = final_ask.expect("no final ask at the cap");
    assert!(s.r.core.clients[&rid].final_ask, "not the final ask");
    let armed = deadline_at(&s.r, rid);
    assert!(armed > cap, "the final ask's deadline: {armed}");
    answer(&mut s.r, to, req, MutateOutcome::held_outwait(retry, 0));
    assert_eq!(deadline_at(&s.r, rid), armed, "moved by the held answer");
}
