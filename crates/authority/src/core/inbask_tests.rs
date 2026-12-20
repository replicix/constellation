//! ADR-84 (Q-SETTLE-INBOX-ASK): a settle that the inbox reroute sent to the
//! holder beside the batches its own withdrawal owns, and that then reaches
//! the lease path, is probed by ADR-78's tick and final ask like a settle
//! with no batch. A child of `tests`: it uses its `Harness` and the helpers
//! of `qsla`. The requester (node 2) is driven through its real inbox route
//! and reroute; the answers of the holder (node 1) are written by hand.

use super::qsla::{answer, fire_due, phase, run_for, settle_asks};
use super::*;
use crate::core::client::Phase;

fn links(up: bool) -> Event {
    Event::Peers {
        registry_complete: true,
        links: [1, 3]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: up,
                last_seen: None,
                rtt_ms: up.then_some(1),
                since: up.then_some(WaitMs(0)),
            })
            .collect(),
        lapses: 0,
    }
}

/// How the bucket answers a lease read.
#[derive(Clone, Copy)]
enum LeaseIs {
    /// Node 1 holds it, live.
    Live,
    /// Released: nobody to forward to.
    Released,
}

/// Answer the S3 ops in `out`, and those their answers issue, as a
/// reachable bucket would: the lease as `lease`, batch numbering and batch
/// PUTs succeed. Tombstone PUTs are left open and collected in `tombs`.
/// Every action, in order.
fn pump(h: &mut Harness, out: Vec<Action>, lease: LeaseIs, tombs: &mut Vec<OpId>) -> Vec<Action> {
    let mut all = Vec::new();
    let mut out = out;
    for _ in 0..8 {
        let ops: Vec<(OpId, S3Op)> = s3_ops(&out)
            .into_iter()
            .map(|(o, r)| (o, r.clone()))
            .collect();
        all.extend(out);
        let mut next = Vec::new();
        for (op, req) in ops {
            let result = match req {
                S3Op::LeaseGet => {
                    let body = match lease {
                        LeaseIs::Live => lease_of(1, 1, h.now.plus(600_000).0),
                        LeaseIs::Released => Lease {
                            released: true,
                            ..lease_of(1, 1, h.now.0)
                        },
                    };
                    S3Result::LeaseGet(Ok(Some((body, tag()))))
                }
                S3Op::InboxLastN { .. } => S3Result::InboxLastN(Ok(None)),
                S3Op::InboxPut { .. } => S3Result::InboxPut(Ok(())),
                S3Op::InboxTombstone { .. } => {
                    tombs.push(op);
                    continue;
                }
                _ => continue,
            };
            next.extend(h.step(Event::S3 { op, result }));
        }
        if next.is_empty() {
            return all;
        }
        out = next;
    }
    all.extend(out);
    all
}

/// Advance the clock to the earliest timer (by 10 ms at least) and fire
/// what is due.
fn to_next_timer(h: &mut Harness) -> Vec<Action> {
    let now = h.clk().wait.0;
    let next = h
        .core
        .timers
        .values()
        .filter_map(|(_, at)| match at {
            TimerAt::Wait(w) => Some(w.0),
            _ => None,
        })
        .min()
        .unwrap_or(now);
    h.advance(u64::try_from(next - now).unwrap_or(0).max(10));
    fire_due(h)
}

/// Run on for one forward timeout: ADR-78's tick fires (its first probe is
/// due at once, or a delay after its last one). Every action, and the probes.
fn tick_on(s: &mut InboxSettle) -> (Vec<Action>, Vec<(NodeId, OpId)>) {
    let ms = s.h.core.cfg.forward_timeout_ms.max(10);
    let out = run_for(&mut s.h, ms);
    let asks = settle_asks(&out);
    (out, asks)
}

/// Cut node 2 off from 1 and 3 for longer than the P2P grace.
fn cut_links(h: &mut Harness) {
    h.step(links(false));
    for n in [1, 3] {
        h.core.note_p2p_result(h.clk(), n, false);
    }
    h.advance(h.core.cfg.inbox_p2p_grace_ms + 1);
    assert!(!h.core.reaches(h.clk(), 1));
}

fn inbox_asks(h: &Harness) -> u64 {
    h.core.stats.settle_lease_asks_inbox
}

/// Node 2's op; node 1 holds the lease and is unreachable, so the op waits
/// in an inbox batch. At its first deadline the settle begins with a
/// withdrawal owning that batch; its lease read names node 1, still
/// unreachable, and the settle waits on an inbox batch of its own.
/// `last_seen`: whether the requester keeps the lease body it read (without
/// it the inbox reroute has no holder to send to).
struct InboxSettle {
    h: Harness,
    rid: Rid,
    tombs: Vec<OpId>,
}

fn inbox_settle(last_seen: bool) -> InboxSettle {
    inbox_settle_with(last_seen, LeaseIs::Live)
}

/// [`inbox_settle`], the settle's own lease read answered as `settle_lease`:
/// `Live` leaves it waiting on an inbox batch, `Released` on the lease path.
fn inbox_settle_with(last_seen: bool, settle_lease: LeaseIs) -> InboxSettle {
    let mut h = Harness::new(2);
    h.core.cfg.inbox = true;
    h.step(links(false));
    for n in [1, 3] {
        h.core.note_p2p_result(h.clk(), n, false);
    }
    h.advance(h.core.cfg.inbox_p2p_grace_ms + 1);
    assert!(!h.core.reaches(h.clk(), 1));
    h.core.lease.cached_holder = Some(1);
    let rid = h.rid(1);
    let op = h.create("x");
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let mut tombs = Vec::new();
    pump(&mut h, out, LeaseIs::Live, &mut tombs);
    assert!(
        matches!(phase(&h, rid), Phase::InboxWaiting { .. }),
        "{:?}",
        phase(&h, rid)
    );
    let limit = 10_000;
    let mut waited = 0;
    loop {
        waited += 1;
        let out = to_next_timer(&mut h);
        let answer_with = if h.core.clients[&rid].settle {
            settle_lease
        } else {
            LeaseIs::Live
        };
        pump(&mut h, out, answer_with, &mut tombs);
        let c = &h.core.clients[&rid];
        if c.settle {
            break;
        }
        assert!(
            waited < limit,
            "no settle after {waited} timers: {:?} timers {:?}",
            h.core.clients[&rid].phase,
            h.core.timers
        );
    }
    let c = &h.core.clients[&rid];
    match settle_lease {
        LeaseIs::Live => {
            assert!(
                matches!(c.phase, Phase::InboxWaiting { .. }),
                "{:?}",
                c.phase
            );
            assert!(c.withdraw.is_some() && c.inbox_keys.len() == 2, "{c:?}");
        }
        LeaseIs::Released => {
            assert_eq!(c.phase, Phase::WaitingLease);
            assert!(c.withdraw.is_some() && !c.inbox_keys.is_empty(), "{c:?}");
        }
    }
    if !last_seen {
        h.core.lease.last_seen = None;
    }
    InboxSettle { h, rid, tombs }
}

/// The settle of `inbox_settle(true)`, rerouted: the link to node 1 comes
/// back and the inbox reroute forwards the settle there. Returns the
/// forward's request.
fn rerouted() -> (InboxSettle, OpId) {
    let mut s = inbox_settle(true);
    let out = s.h.step(links(true));
    let fwd = settle_asks(&out)
        .into_iter()
        .find(|(to, _)| *to == 1)
        .map(|(_, req)| req)
        .unwrap_or_else(|| panic!("the reroute sent nothing: {out:?}"));
    assert!(matches!(phase(&s.h, s.rid), Phase::Forwarded { .. }));
    assert!(!s.h.core.clients[&s.rid].inbox_keys.is_empty());
    assert_eq!(inbox_asks(&s.h), 0);
    (s, fwd)
}

/// Answer every settle request in `out` to node `to` with `outcome`, and
/// run the clock on for `ms`, answering later ones the same way. Every
/// action seen.
fn answer_all(
    s: &mut InboxSettle,
    out: Vec<Action>,
    to: NodeId,
    outcome: &MutateOutcome,
    ms: u64,
) -> Vec<Action> {
    let mut all = Vec::new();
    let mut out = out;
    let mut elapsed = 0;
    loop {
        let asks: Vec<OpId> = settle_asks(&out)
            .into_iter()
            .filter(|(n, _)| *n == to)
            .map(|(_, r)| r)
            .collect();
        all.extend(out);
        let mut next = Vec::new();
        for req in asks {
            if s.h.core.clients.contains_key(&s.rid) {
                next.extend(answer(&mut s.h, to, req, outcome.clone()));
            }
        }
        if elapsed >= ms {
            all.extend(next);
            return all;
        }
        s.h.advance(10);
        elapsed += 10;
        next.extend(fire_due(&mut s.h));
        out = next;
    }
}

/// Run the settle to its second deadline (and the final ask's timeout),
/// acknowledging every tombstone (so the F1 wait ends and the settle's own
/// batch stays), answering nothing else. Every action.
fn to_the_second_deadline(s: &mut InboxSettle) -> Vec<Action> {
    let mut all = Vec::new();
    let mut tombs = std::mem::take(&mut s.tombs);
    let mut guard = 0;
    while s.h.core.clients.contains_key(&s.rid) && guard < 60_000 {
        for op in std::mem::take(&mut tombs) {
            all.extend(s.h.step(Event::S3 {
                op,
                result: S3Result::InboxTombstone(Ok(())),
            }));
        }
        s.h.advance(10);
        guard += 10;
        let out = fire_due(&mut s.h);
        tombs.extend(
            s3_ops(&out)
                .into_iter()
                .filter(|(_, op)| matches!(op, S3Op::InboxTombstone { .. }))
                .map(|(o, _)| o),
        );
        all.extend(out);
        if s.h.core.stats.settle_final_asks_inbox > 0 {
            break;
        }
    }
    all
}

/// ADR-84 I1 (seed 1381's shape): the reroute's forward is answered
/// `NotHolder { 0 }`; the settle waits on the lease path with its batches
/// live and is probed within a forward timeout (the tick's armed timer),
/// beside them, with a settle that carries the
/// inbox fence. No tombstone is written for it. Fails on the parent: no
/// probe (ADR-78 skipped a settle with an inbox batch).
#[test]
fn inbask_i1_a_rerouted_settle_told_not_holder_is_probed() {
    let (mut s, fwd) = rerouted();
    let tombs_before = s.h.core.inbox.tombstones_in_flight_rids();
    let mut out = answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease, "{out:?}");
    out.extend(tick_on(&mut s).0);
    let probe = sends(&out)
        .into_iter()
        .find_map(|(to, m)| match m {
            PeerMsg::MutateRequest {
                settle: true,
                inbox_ever,
                routed_gen,
                ..
            } => Some((to, *inbox_ever, *routed_gen)),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no probe within a forward timeout: {out:?}"));
    assert!(probe.1, "the probe does not carry the inbox fence");
    assert_eq!(probe.2, 0);
    assert!(inbox_asks(&s.h) >= 1);
    assert!(
        !s3_ops(&out)
            .iter()
            .any(|(_, op)| matches!(op, S3Op::InboxTombstone { .. })),
        "{out:?}"
    );
    assert_eq!(s.h.core.inbox.tombstones_in_flight_rids(), tombs_before);
    assert!(!s.h.core.clients[&s.rid].inbox_keys.is_empty());
}

/// ADR-84 I0 (control): the same settle with nobody to forward to: its own
/// lease read finds the lease released and it goes to the lease path from
/// that read, never rerouted. Not probed. Passes on both trees.
#[test]
fn inbask_i0_a_settle_never_rerouted_is_not_probed() {
    let mut s = inbox_settle_with(true, LeaseIs::Released);
    let out = s.h.step(links(true));
    let mut all = out;
    all.extend(run_for(&mut s.h, 1_000));
    assert_eq!(inbox_asks(&s.h), 0, "{all:?}");
}

/// ADR-84 I0b (control): a settle forwarded beside its batches by its own
/// route, not by the inbox reroute (the requester keeps no lease body, so
/// no reroute; the link comes back and the settle's route forwards to the
/// cached holder), `Busy` until its attempts are spent and it takes the
/// lease path: not probed. Passes on both trees.
#[test]
fn inbask_i0b_an_ordinary_forward_beside_the_batches_does_not_open_the_probes() {
    let mut s = inbox_settle(false);
    let out = s.h.step(links(true));
    assert!(settle_asks(&out).is_empty(), "rerouted: {out:?}");
    // The settle's route forwards it to the cached holder, now reachable
    // (`send_forward` called as `settle_route` would; an approximation).
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.send_forward(now, s.rid, 1, 0, &s.h.meta, &mut out);
    assert!(!settle_asks(&out).is_empty(), "{out:?}");
    let busy = answer_all(&mut s, out, 1, &MutateOutcome::Busy, 5_000);
    assert!(
        s.h.core.stats.lease_path_taken > 0,
        "never reached the lease path: the control proves nothing"
    );
    assert_eq!(inbox_asks(&s.h), 0, "{busy:?}");
}

/// ADR-84 T-busy: the reroute's forward and the route's retries are
/// answered `Busy` until the attempts are spent; the settle then waits on
/// the lease path and is probed. Fails on the parent.
#[test]
fn inbask_t_busy_spent_attempts_open_the_probes() {
    let (mut s, fwd) = rerouted();
    let out = answer(&mut s.h, 1, fwd, MutateOutcome::Busy);
    let all = answer_all(&mut s, out, 1, &MutateOutcome::Busy, 5_000);
    assert!(inbox_asks(&s.h) > 0, "{all:?}");
}

/// ADR-84 T-timeout: the reroute's forward and the retries are never
/// answered; the forward timeouts spend the attempts, then the lease path,
/// and the settle is probed. Fails on the parent.
#[test]
fn inbask_t_timeout_spent_attempts_open_the_probes() {
    let (mut s, _fwd) = rerouted();
    let all = run_for(&mut s.h, 6_000);
    assert!(inbox_asks(&s.h) > 0, "{all:?}");
}

/// ADR-84 T-failed: as T-timeout with the driver's failure report for the
/// reroute's forward (`on_forward_failed`) in the chain. Fails on the parent.
#[test]
fn inbask_t_failed_forward_in_the_chain_opens_the_probes() {
    let (mut s, _fwd) = rerouted();
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.on_forward_failed(now, s.rid, &s.h.meta, &mut out);
    out.extend(run_for(&mut s.h, 6_000));
    assert!(inbox_asks(&s.h) > 0, "{out:?}");
}

/// ADR-84 T-releasing (ADR-83: a releasing root's `Held` is otherwise its
/// `Busy`): the attempts are spent on releasing `Held`s, each of which moves
/// the second deadline (capped); then the lease path, and the settle is
/// probed. Fails on the parent.
#[test]
fn inbask_t_releasing_held_spends_attempts_and_opens_the_probes() {
    let (mut s, fwd) = rerouted();
    let before = s.h.core.clients[&s.rid].settle_until;
    let held = MutateOutcome::releasing_held(50);
    let out = answer(&mut s.h, 1, fwd, held.clone());
    let after = s.h.core.clients[&s.rid].settle_until;
    assert!(after >= before, "the outwait moved the deadline earlier");
    assert!(after <= s.h.core.clients[&s.rid].settle_cap);
    let all = answer_all(&mut s, out, 1, &held, 5_000);
    assert!(inbox_asks(&s.h) > 0, "{all:?}");
}

/// ADR-84 T-redirect: the reroute's forward is answered `NotHolder { 3 }`,
/// the redirect to node 3 `NotHolder { 0 }`: the lease path, probed. Fails
/// on the parent.
#[test]
fn inbask_t_redirect_then_not_holder_opens_the_probes() {
    let (mut s, fwd) = rerouted();
    let out = answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 3 });
    let to3 = settle_asks(&out)
        .into_iter()
        .find(|(to, _)| *to == 3)
        .map(|(_, r)| r)
        .unwrap_or_else(|| panic!("no redirect: {out:?}"));
    let out = answer(&mut s.h, 3, to3, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease, "{out:?}");
    let (more, _) = tick_on(&mut s);
    assert!(inbox_asks(&s.h) > 0, "{out:?} {more:?}");
}

/// ADR-84 T-held (control, then positive): a plain `Held`, then a gate's,
/// from the reroute's forward keep the settle asking node 1 from `Backoff`:
/// not on the lease path, no probe. The next answer, `NotHolder { 0 }`,
/// sends it there and it is probed (the reroute's mark outlived the
/// holds). The positive half fails on the parent.
#[test]
fn inbask_t_held_keeps_the_mark_and_a_later_not_holder_opens_the_probes() {
    let (mut s, fwd) = rerouted();
    let out = answer(&mut s.h, 1, fwd, MutateOutcome::held(100));
    assert_eq!(phase(&s.h, s.rid), Phase::Backoff, "{out:?}");
    let mut out = run_for(&mut s.h, 150);
    let again = settle_asks(&out)
        .into_iter()
        .find(|(to, _)| *to == 1)
        .map(|(_, r)| r)
        .unwrap_or_else(|| panic!("no retry after the Held: {out:?}"));
    out = answer(&mut s.h, 1, again, MutateOutcome::gate_held(100, 0));
    assert_eq!(phase(&s.h, s.rid), Phase::Backoff, "{out:?}");
    assert_eq!(inbox_asks(&s.h), 0, "{out:?}");
    let out = run_for(&mut s.h, 150);
    let third = settle_asks(&out)
        .into_iter()
        .find(|(to, _)| *to == 1)
        .map(|(_, r)| r)
        .unwrap_or_else(|| panic!("no retry after the gate's Held: {out:?}"));
    assert_eq!(inbox_asks(&s.h), 0);
    let out = answer(&mut s.h, 1, third, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease, "{out:?}");
    let (more, _) = tick_on(&mut s);
    assert!(inbox_asks(&s.h) > 0, "{out:?} {more:?}");
}

/// ADR-84 T-learn (control): rerouted, `Busy` once; the retry's route has no
/// cached holder and reads the lease (`LearnHolder`, a lease-ish phase that
/// arms the tick). Not the lease path: not probed while the read is out.
/// Passes on both trees.
#[test]
fn inbask_t_learn_a_lease_read_after_the_reroute_is_not_probed() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::Busy);
    s.h.core.lease.cached_holder = None;
    let mut out = Vec::new();
    let mut seen_learn = false;
    for _ in 0..100 {
        s.h.advance(10);
        out.extend(fire_due(&mut s.h));
        if phase(&s.h, s.rid) == Phase::LearnHolder {
            seen_learn = true;
            let ms = s.h.core.cfg.forward_timeout_ms;
            out.extend(run_for(&mut s.h, ms));
            break;
        }
    }
    assert!(seen_learn, "the retry did not read the lease: {out:?}");
    assert_eq!(phase(&s.h, s.rid), Phase::LearnHolder, "{out:?}");
    assert_eq!(inbox_asks(&s.h), 0, "{out:?}");
}

/// ADR-84 T-presettle (control): the op (not yet a settle) is rerouted when
/// the link comes back: its forward withdraws the batch first. The settle
/// begins later, is forwarded beside the batches by its own route, and is
/// told `NotHolder { 0 }`: the lease path with keys and a withdrawal, never
/// rerouted as a settle. Not probed. Passes on both trees.
#[test]
fn inbask_t_presettle_a_non_settle_reroute_does_not_open_the_probes() {
    let mut h = Harness::new(2);
    h.core.cfg.inbox = true;
    h.step(links(false));
    for n in [1, 3] {
        h.core.note_p2p_result(h.clk(), n, false);
    }
    h.advance(h.core.cfg.inbox_p2p_grace_ms + 1);
    h.core.lease.cached_holder = Some(1);
    let rid = h.rid(1);
    let op = h.create("x");
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let mut tombs = Vec::new();
    pump(&mut h, out, LeaseIs::Live, &mut tombs);
    assert!(matches!(phase(&h, rid), Phase::InboxWaiting { .. }));
    let out = h.step(links(true));
    pump(&mut h, out, LeaseIs::Live, &mut tombs);
    assert!(
        matches!(phase(&h, rid), Phase::InboxWithdraw { .. }),
        "{:?}",
        phase(&h, rid)
    );
    assert!(!h.core.clients[&rid].settle);
    // The settle begins with that tombstone still in flight.
    let mut waited = 0;
    let mut all = Vec::new();
    while !h.core.clients[&rid].settle {
        waited += 1;
        let out = to_next_timer(&mut h);
        all.extend(pump(&mut h, out, LeaseIs::Live, &mut tombs));
        assert!(waited < 10_000, "no settle");
    }
    let mut s = InboxSettle { h, rid, tombs };
    let mut done = answer_all(
        &mut s,
        all,
        1,
        &MutateOutcome::NotHolder { holder: 0 },
        1_000,
    );
    done.extend(run_for(&mut s.h, 500));
    let c = s.h.core.clients.get(&rid);
    assert!(
        c.is_none_or(|c| !c.inbox_keys.is_empty()),
        "the batch went: the control proves nothing"
    );
    assert_eq!(inbox_asks(&s.h), 0, "{done:?}");
}

/// ADR-84 T-reinbox (control): rerouted, `Busy` once; the op goes back to an
/// inbox batch (the route's `inbox_enqueue`, called here as the route would),
/// then leaves the inbox wait by its route (phase `Backoff`) for the lease
/// path: the entry is not from an inbox wait, so only the mark that
/// `inbox_enqueue` cleared keeps the probes shut. Not probed. Passes on both
/// trees. (The route back into the inbox is called directly: an
/// approximation of the retry whose lease read finds the holder unreachable
/// again.)
#[test]
fn inbask_t_reinbox_a_settle_back_in_the_inbox_is_not_probed() {
    let (mut s, fwd) = rerouted();
    let mut out = answer(&mut s.h, 1, fwd, MutateOutcome::Busy);
    cut_links(&mut s.h);
    let now = s.h.clk();
    s.h.core.inbox_enqueue(now, s.rid, 1, &s.h.meta, &mut out);
    let mut tombs = Vec::new();
    pump(&mut s.h, out, LeaseIs::Live, &mut tombs);
    assert!(
        matches!(phase(&s.h, s.rid), Phase::InboxWaiting { .. }),
        "{:?}",
        phase(&s.h, s.rid)
    );
    // It leaves the inbox wait by its route's forward, not the reroute's
    // (phase set and the lease path called as the route would).
    s.h.core.clients.get_mut(&s.rid).expect("op").phase = Phase::Backoff;
    s.h.step(links(true));
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.lease_path(now, s.rid, &s.h.meta, &mut out);
    out.extend(run_for(&mut s.h, 1_000));
    assert_eq!(inbox_asks(&s.h), 0, "{out:?}");
}

/// ADR-84 T-sticky: probed once (rerouted, `NotHolder { 0 }`), the settle
/// goes back to an inbox batch and its inbox wait ends on the lease path:
/// the probes go on (what opened them stays). Fails on the parent.
#[test]
fn inbask_t_sticky_probes_go_on_after_a_return_from_the_inbox() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    tick_on(&mut s);
    let asked = inbox_asks(&s.h);
    assert!(asked > 0);
    cut_links(&mut s.h);
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.inbox_enqueue(now, s.rid, 1, &s.h.meta, &mut out);
    let mut tombs = Vec::new();
    pump(&mut s.h, out, LeaseIs::Live, &mut tombs);
    assert!(matches!(phase(&s.h, s.rid), Phase::InboxWaiting { .. }));
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.lease_path(now, s.rid, &s.h.meta, &mut out);
    out.extend(s.h.step(links(true)));
    out.extend(run_for(&mut s.h, 1_000));
    assert!(inbox_asks(&s.h) > asked, "{out:?}");
}

/// ADR-84 K9c (control): probes opened, then the batches lose their
/// withdrawal (`withdraw` taken: what is left is not the settle's to probe
/// beside): the lease path probes nobody. Passes on both trees.
#[test]
fn inbask_k9c_batches_without_the_withdrawal_are_never_probed() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    tick_on(&mut s);
    let asked = inbox_asks(&s.h);
    let c = s.h.core.clients.get_mut(&s.rid).expect("op");
    c.withdraw = None;
    c.phase = Phase::Backoff;
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.lease_path(now, s.rid, &s.h.meta, &mut out);
    out.extend(run_for(&mut s.h, 1_000));
    assert_eq!(inbox_asks(&s.h), asked, "{out:?}");
}

/// ADR-84 K9b: `send_forward` is unchanged by the rule: with the probes
/// open, a settle forward with the withdrawal goes beside the batches, and
/// without it the batch is withdrawn first, exactly as with them closed.
/// Passes on both trees.
#[test]
fn inbask_k9b_send_forward_does_not_read_the_probe_state() {
    for opened in [false, true] {
        for withdrawal in [true, false] {
            let (mut s, fwd) = rerouted();
            if opened {
                answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
            }
            let c = s.h.core.clients.get_mut(&s.rid).expect("op");
            if !withdrawal {
                c.withdraw = None;
            }
            c.phase = Phase::Backoff;
            let mut out = Vec::new();
            let now = s.h.clk();
            s.h.core.send_forward(now, s.rid, 1, 0, &s.h.meta, &mut out);
            let tomb = s3_ops(&out)
                .iter()
                .any(|(_, op)| matches!(op, S3Op::InboxTombstone { .. }));
            let sent = !settle_asks(&out).is_empty();
            assert_eq!(tomb, !withdrawal, "opened {opened}: {out:?}");
            assert_eq!(sent, withdrawal, "opened {opened}: {out:?}");
        }
    }
}

/// ADR-84 I3a: the probe is answered `Abandoned`: the op ends settled; no
/// S3 op, the tombstones in flight unchanged; counted as adopted beside a
/// live batch. Fails on the parent (no probe).
#[test]
fn inbask_i3a_an_abandoned_probe_answer_settles_the_op() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    let (out, asks) = tick_on(&mut s);
    let (to, probe) = asks
        .into_iter()
        .last()
        .unwrap_or_else(|| panic!("no probe: {out:?}"));
    let tombs = s.h.core.inbox.tombstones_in_flight_rids();
    let done = answer(&mut s.h, to, probe, MutateOutcome::Abandoned);
    assert!(!s.h.core.clients.contains_key(&s.rid), "{done:?}");
    assert!(replies(&done)
        .iter()
        .any(|(r, rep)| *r == s.rid && !matches!(rep, ClientReply::InDoubt)));
    assert!(s3_ops(&done).is_empty(), "{done:?}");
    assert!(s.h.core.inbox.tombstones_in_flight_rids() <= tombs);
    assert_eq!(s.h.core.stats.settle_inbox_asks_adopted, 1);
}

/// The M2 setup (review): probes open, the withdrawal's tombstone out and
/// unacknowledged, the route parked on it (`route_waiting`, set here as
/// `route` sets it for an unreachable holder: an approximation of the acquire
/// retry's route), a probe in flight answered `Accepted` from the dedup (no
/// records): adopted, the op awaits the log. Returns the open tombstones and
/// the op's phase after the adoption.
fn adopted_beside_a_parked_route(s: &mut InboxSettle) -> (Vec<OpId>, Phase) {
    // The withdrawal's tombstone goes out first (its freshness delay passes).
    let mut tombs = std::mem::take(&mut s.tombs);
    while tombs.is_empty() {
        s.h.advance(10);
        let out = fire_due(&mut s.h);
        pump(&mut s.h, out, LeaseIs::Live, &mut tombs);
        assert!(s.h.core.clients.contains_key(&s.rid));
    }
    let out = s.h.step(links(true));
    let fwd = settle_asks(&out)
        .into_iter()
        .find(|(to, _)| *to == 1)
        .map(|(_, req)| req)
        .unwrap_or_else(|| panic!("the reroute sent nothing: {out:?}"));
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    let (out, asks) = tick_on(s);
    let (to, probe) = asks
        .into_iter()
        .last()
        .unwrap_or_else(|| panic!("no probe: {out:?}"));
    let c = s.h.core.clients.get_mut(&s.rid).expect("op");
    let w = c.withdraw.as_mut().expect("withdrawal");
    assert!(w.unacked() && w.started);
    w.route_waiting = Some((1, 1));
    c.phase = Phase::Backoff;
    if let Some(t) = c.timer.take() {
        s.h.core.timers.remove(&t);
    }
    let out = answer(
        &mut s.h,
        to,
        probe,
        MutateOutcome::Accepted {
            epoch: 1,
            records: Vec::new(),
        },
    );
    assert!(s.h.core.clients.contains_key(&s.rid), "{out:?}");
    assert_eq!(
        s.h.core.stats.settle_inbox_asks_adopted, 1,
        "the answer was not adopted: {out:?}"
    );
    (tombs, phase(&s.h, s.rid))
}

/// ADR-84 M2 (review), the last acknowledgement: a probe adopted while the
/// settle's route waits for its tombstones. The tombstone is then
/// acknowledged: nothing re-routes the op (no forward, no batch), and the
/// withdrawal itself went on (its acknowledgement recorded). Fails without
/// the review's fix, and with the whole withdrawal dropped at the adoption
/// (and on the parent: no probe).
#[test]
fn inbask_m2_an_adopted_probe_drops_the_route_waiting_for_tombstones() {
    let mut s = inbox_settle(true);
    let (tombs, parked) = adopted_beside_a_parked_route(&mut s);
    let mut all = Vec::new();
    for op in tombs {
        all.extend(s.h.step(Event::S3 {
            op,
            result: S3Result::InboxTombstone(Ok(())),
        }));
    }
    assert!(settle_asks(&all).is_empty(), "re-routed: {all:?}");
    assert!(
        !s3_ops(&all)
            .iter()
            .any(|(_, op)| matches!(op, S3Op::InboxPut { .. })),
        "put back in the inbox: {all:?}"
    );
    let c = s.h.core.clients.get(&s.rid).expect("op");
    assert_eq!(c.phase, parked, "{all:?}");
    assert!(
        c.withdraw.is_some_and(|w| w.acked_at.is_some()),
        "the withdrawal did not go on: {c:?}"
    );
}

/// ADR-84 M2 (review), the give-up: the same adoption, then the withdrawal's
/// window ends with the tombstone unacknowledged (`on_withdraw_timer` ->
/// `settle_withdraw_gave_up`): the op is not sent round its route (no
/// forward, no batch) and stays where the adoption put it. Fails without the
/// review's fix (and on the parent: no probe).
#[test]
fn inbask_m2b_an_adopted_probe_is_not_rerouted_when_the_withdrawal_gives_up() {
    let mut s = inbox_settle(true);
    let (_tombs, parked) = adopted_beside_a_parked_route(&mut s);
    let w = s.h.core.clients[&s.rid].withdraw.expect("withdrawal");
    let retry = w.retry.expect("the withdrawal's timer");
    let now = s.h.clk().wait;
    s.h.advance(u64::try_from(w.deadline.0 - now.0).unwrap_or(0));
    assert!(s.h.core.timers.contains_key(&retry));
    let all = s.h.step(Event::Timer { id: retry });
    assert_eq!(
        s.h.core.stats.settle_withdraw_failed, 1,
        "the withdrawal did not give up: {all:?}"
    );
    assert!(settle_asks(&all).is_empty(), "re-routed: {all:?}");
    assert!(
        !s3_ops(&all)
            .iter()
            .any(|(_, op)| matches!(op, S3Op::InboxPut { .. })),
        "put back in the inbox: {all:?}"
    );
    assert_eq!(phase(&s.h, s.rid), parked, "{all:?}");
}

/// ADR-84 T-noholder (seed 1381's shape one `Busy` later): rerouted, `Busy`
/// once; the retry's route has no cached holder, reads the lease and finds
/// it released: nobody to forward to, the lease path from that read. Probed.
/// Fails on the parent.
#[test]
fn inbask_t_noholder_a_retry_finding_nobody_opens_the_probes() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::Busy);
    s.h.core.lease.cached_holder = None;
    let mut tombs = Vec::new();
    let mut seen = false;
    for _ in 0..200 {
        s.h.advance(10);
        let out = fire_due(&mut s.h);
        pump(&mut s.h, out, LeaseIs::Released, &mut tombs);
        if phase(&s.h, s.rid) == Phase::WaitingLease {
            seen = true;
            break;
        }
    }
    assert!(seen, "the retry never reached the lease path");
    let (out, _) = tick_on(&mut s);
    assert!(inbox_asks(&s.h) > 0, "{out:?}");
}

/// ADR-84 I5: the probes open, the settle's second deadline (past the F1
/// wait) asks once more beside the batches and waits a forward timeout; the
/// final ask's `Held` answer is adopted but not counted as an outcome.
/// Fails on the parent (no final ask: the guard).
#[test]
fn inbask_i5_the_final_ask_asks_beside_the_batches() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    let all = to_the_second_deadline(&mut s);
    assert_eq!(s.h.core.stats.settle_final_asks_inbox, 1, "{all:?}");
    // The final ask's answer is adopted whatever it is (but `NotHolder { 0 }`
    // and `Busy`); a `Held` beside the batches is not counted as an outcome.
    let (to, ask) = settle_asks(&all)
        .into_iter()
        .last()
        .unwrap_or_else(|| panic!("no final ask: {all:?}"));
    let out = answer(&mut s.h, to, ask, MutateOutcome::held(100));
    assert_eq!(phase(&s.h, s.rid), Phase::Backoff, "not adopted: {out:?}");
    assert_eq!(s.h.core.stats.settle_inbox_asks_adopted, 0);
}

/// ADR-84 I5 control: never rerouted (the requester keeps no lease body),
/// the same settle, forwarded beside its batches by its own route and told
/// `NotHolder { 0 }`, waits on the lease path with its batches and its
/// withdrawal up to its second deadline (past the F1 wait): no final ask
/// beside the batches, and it ends in doubt (nobody answered). Passes on both
/// trees.
#[test]
fn inbask_i5c_without_the_reroute_there_is_no_final_ask() {
    let mut s = inbox_settle(false);
    s.h.step(links(true));
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.send_forward(now, s.rid, 1, 0, &s.h.meta, &mut out);
    let fwd = settle_asks(&out)
        .into_iter()
        .next()
        .map(|(_, r)| r)
        .unwrap_or_else(|| panic!("{out:?}"));
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease);
    let mut all = Vec::new();
    let mut tombs = std::mem::take(&mut s.tombs);
    let mut last = None;
    let mut guard = 0;
    while s.h.core.clients.contains_key(&s.rid) && guard < 60_000 {
        let c = &s.h.core.clients[&s.rid];
        last = Some((
            c.phase.clone(),
            !c.inbox_keys.is_empty(),
            c.withdraw.is_some(),
        ));
        for op in std::mem::take(&mut tombs) {
            all.extend(s.h.step(Event::S3 {
                op,
                result: S3Result::InboxTombstone(Ok(())),
            }));
        }
        s.h.advance(10);
        guard += 10;
        let out = fire_due(&mut s.h);
        tombs.extend(
            s3_ops(&out)
                .into_iter()
                .filter(|(_, op)| matches!(op, S3Op::InboxTombstone { .. }))
                .map(|(o, _)| o),
        );
        all.extend(out);
    }
    assert!(
        !s.h.core.clients.contains_key(&s.rid),
        "never ended: {all:?}"
    );
    assert_eq!(
        last,
        Some((Phase::WaitingLease, true, true)),
        "it did not end on the lease path beside its batches"
    );
    assert!(
        replies(&all)
            .iter()
            .any(|(r, rep)| *r == s.rid && matches!(rep, ClientReply::InDoubt)),
        "{all:?}"
    );
    assert_eq!(s.h.core.stats.settle_final_asks_inbox, 0, "{all:?}");
    assert_eq!(inbox_asks(&s.h), 0);
}

/// ADR-84 and ADR-77: a held settle that withdraws its batches and sits on
/// the lease path is asked by the tick, the root only, beside the batches
/// (with the inbox fence) and no tombstone is written for it.
#[test]
fn inbask_i_held_a_held_withdrawing_settle_asks_the_root_only() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease);
    s.h.core.cfg.ack_s3 = true;
    s.h.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let (out, asks) = tick_on(&mut s);
    assert!(!asks.is_empty(), "no ask: {out:?}");
    assert!(asks.iter().all(|(to, _)| *to == 1), "{asks:?}");
    assert!(sends(&out).iter().all(|(_, m)| !matches!(
        m,
        PeerMsg::MutateRequest {
            inbox_ever: false,
            ..
        }
    )));
    assert!(s.h.core.stats.settle_held_asks >= 1);
    assert!(inbox_asks(&s.h) >= 1);
    assert!(
        !s3_ops(&out)
            .iter()
            .any(|(_, op)| matches!(op, S3Op::InboxTombstone { .. })),
        "{out:?}"
    );
    assert!(!s.h.core.clients[&s.rid].inbox_keys.is_empty());
}

/// Q-SETTLE-ASK-CAP on ADR-77's held settle: the tick asks the root every
/// forward backoff while it is reached, as the rotation's does. Fails on the
/// parent: the gaps grow.
#[test]
fn inbask_i_held_the_held_settle_asks_the_root_every_backoff() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.h, s.rid), Phase::WaitingLease);
    s.h.core.cfg.ack_s3 = true;
    s.h.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let backoff = s.h.core.cfg.forward_backoff_ms.max(10);
    let mut seen: Vec<(u64, NodeId)> = Vec::new();
    for t in 0..=(6 * backoff / 10) {
        let out = fire_due(&mut s.h);
        for (to, req) in settle_asks(&out) {
            seen.push((t * 10, to));
            answer(&mut s.h, to, req, MutateOutcome::Busy);
        }
        s.h.advance(10);
    }
    assert!(seen.len() >= 5, "too few asks: {seen:?}");
    assert!(seen.iter().all(|(_, to)| *to == 1), "{seen:?}");
    assert!(
        seen.windows(2).all(|w| w[1].0 - w[0].0 == backoff),
        "not one backoff apart: {seen:?}"
    );
}

/// Q-SETTLE-ASK-CAP: the held settle's root ask keeps the in-flight guard:
/// an ask not answered is not repeated within a forward timeout.
#[test]
fn inbask_i_held_an_unanswered_root_ask_is_not_repeated_within_a_forward_timeout() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    s.h.core.cfg.ack_s3 = true;
    s.h.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let timeout = s.h.core.cfg.forward_timeout_ms;
    let mut at = Vec::new();
    for t in 0..(timeout / 10) {
        let out = fire_due(&mut s.h);
        at.extend(settle_asks(&out).into_iter().map(|_| t * 10));
        s.h.advance(10);
    }
    assert_eq!(at.len(), 1, "asked again while in flight: {at:?}");
}

/// Q-SETTLE-ASK-CAP: a held settle whose root comes back after the tick had
/// backed off (none reached) is asked a backoff apart again, not at the
/// grown delay.
#[test]
fn inbask_i_held_a_returning_root_resets_the_delay_to_a_backoff() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    s.h.core.cfg.ack_s3 = true;
    s.h.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    cut_links(&mut s.h);
    let backoff = s.h.core.cfg.forward_backoff_ms.max(10);
    let out = run_for(&mut s.h, 8 * backoff);
    assert!(
        settle_asks(&out).is_empty(),
        "asked a node out of reach: {out:?}"
    );
    assert!(
        s.h.core.clients[&s.rid].ask_k >= 3,
        "the tick did not back off"
    );
    s.h.step(links(true));
    let mut seen: Vec<(u64, NodeId)> = Vec::new();
    for t in 0..(12 * backoff / 10) {
        let out = fire_due(&mut s.h);
        for (to, req) in settle_asks(&out) {
            seen.push((t * 10, to));
            answer(&mut s.h, to, req, MutateOutcome::Busy);
        }
        s.h.advance(10);
    }
    assert!(seen.len() >= 4, "{seen:?}");
    assert!(seen.iter().all(|(_, to)| *to == 1), "{seen:?}");
    assert!(
        seen.windows(2).skip(1).all(|w| w[1].0 - w[0].0 == backoff),
        "the delay stayed grown: {seen:?}"
    );
}

/// Review S5: a held settle whose first candidate (held-by) answers
/// `NotHolder { 0 }` asks the other reached one (the cached holder) until the
/// denial ends, not the first at a flat backoff.
#[test]
fn inbask_i_held_a_denied_candidate_gives_way_to_another_reached_one() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    s.h.core.cfg.ack_s3 = true;
    s.h.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    s.h.core.clients.get_mut(&s.rid).expect("op").held_by = Some((3, 0));
    s.h.core.lease.cached_holder = Some(1);
    s.h.core
        .clients
        .get_mut(&s.rid)
        .expect("op")
        .not_root
        .clear();
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let fwd_ms = s.h.core.cfg.forward_timeout_ms;
    let mut seen: Vec<(u64, NodeId)> = Vec::new();
    for t in 0..(fwd_ms / 10) {
        let out = fire_due(&mut s.h);
        for (to, req) in settle_asks(&out) {
            seen.push((t * 10, to));
            let outcome = if to == 3 {
                MutateOutcome::NotHolder { holder: 0 }
            } else {
                MutateOutcome::Busy
            };
            answer(&mut s.h, to, req, outcome);
        }
        s.h.advance(10);
    }
    assert_eq!(seen.first().map(|a| a.1), Some(3), "{seen:?}");
    assert!(seen.len() >= 3, "{seen:?}");
    assert!(seen.iter().skip(1).all(|(_, to)| *to == 1), "{seen:?}");
}

/// Review S4 on a held settle: a probe in flight to a node that is no longer
/// the root is dropped for the root's ask.
#[test]
fn inbask_i_held_an_in_flight_probe_to_another_node_is_superseded() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    s.h.core.cfg.ack_s3 = true;
    let c = s.h.core.clients.get_mut(&s.rid).expect("op");
    c.ns_open_sends = 1;
    c.held_by = Some((3, 0));
    c.not_root.clear();
    s.h.core.lease.cached_holder = Some(1);
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let out = fire_due(&mut s.h);
    assert_eq!(settle_asks(&out).first().map(|a| a.0), Some(3), "{out:?}");
    s.h.core.clients.get_mut(&s.rid).expect("op").held_by = None;
    let two = 2 * s.h.core.cfg.forward_backoff_ms.max(10);
    let out = run_for(&mut s.h, two);
    assert_eq!(settle_asks(&out).first().map(|a| a.0), Some(1), "{out:?}");
}

/// Review SHOULD-1 on a held settle: a probe younger than a backoff to a
/// reached node is not dropped for the root's ask.
#[test]
fn inbask_i_held_a_young_probe_to_a_reached_node_is_not_superseded() {
    let (mut s, fwd) = rerouted();
    answer(&mut s.h, 1, fwd, MutateOutcome::NotHolder { holder: 0 });
    s.h.core.cfg.ack_s3 = true;
    let c = s.h.core.clients.get_mut(&s.rid).expect("op");
    c.ns_open_sends = 1;
    c.held_by = Some((3, 0));
    c.not_root.clear();
    s.h.core.lease.cached_holder = Some(1);
    assert!(s.h.core.hold_applies(s.rid, &s.h.meta));
    let out = fire_due(&mut s.h);
    assert_eq!(settle_asks(&out).first().map(|a| a.0), Some(3), "{out:?}");
    let req = s.h.core.clients[&s.rid].probe.expect("a probe").0;
    s.h.core.clients.get_mut(&s.rid).expect("op").held_by = None;
    s.h.advance(10);
    let mut out = Vec::new();
    let now = s.h.clk();
    s.h.core.on_settle_ask(now, s.rid, &s.h.meta, &mut out);
    assert!(settle_asks(&out).is_empty(), "{out:?}");
    assert_eq!(s.h.core.clients[&s.rid].probe.map(|p| p.0), Some(req));
}
