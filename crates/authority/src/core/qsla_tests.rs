//! Q-SETTLE-LEASE-ASK (class A): a client-origin settle that waits on the
//! lease path keeps asking a sequencer it can reach. A child of `tests` (it
//! uses its `Harness` and helpers). The tests observe forwards sent, outcomes
//! and timings only.

use super::*;
use crate::core::client::Phase;
use crate::Carrier;

pub(super) fn deadline_timer(h: &Harness, out: &[Action]) -> TimerId {
    let ids = timers(out, TimerKind::ClientDeadline);
    assert_eq!(ids.len(), 1, "{out:?}");
    assert!(h.core.timers.contains_key(&ids[0]));
    ids[0]
}

/// The settles in `out`: `(to, req)`.
pub(super) fn settle_asks(out: &[Action]) -> Vec<(NodeId, OpId)> {
    sends(out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::MutateRequest {
                req, settle: true, ..
            } => Some((to, *req)),
            _ => None,
        })
        .collect()
}

/// Every forward of any kind in `out`.
fn forwards(out: &[Action]) -> Vec<(NodeId, OpId)> {
    sends(out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::MutateRequest { req, .. } => Some((to, *req)),
            _ => None,
        })
        .collect()
}

pub(super) fn fire_due(h: &mut Harness) -> Vec<Action> {
    let due: Vec<TimerId> = h
        .core
        .timers
        .iter()
        .filter(|(_, (_, at))| matches!(at, TimerAt::Wait(w) if *w <= h.clk().wait))
        .map(|(id, _)| *id)
        .collect();
    let mut all = Vec::new();
    for id in due {
        all.extend(h.step(Event::Timer { id }));
    }
    all
}

pub(super) fn answer(
    h: &mut Harness,
    from: NodeId,
    req: OpId,
    outcome: MutateOutcome,
) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::MutateReply {
            req,
            outcome,
            base: None,
            position: constellation_meta::Position::ZERO,
            gen: 0,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
    })
}

pub(super) fn told_in_doubt(out: &[Action], rid: Rid) -> bool {
    replies(out)
        .iter()
        .any(|(r, rep)| *r == rid && matches!(rep, ClientReply::InDoubt))
}

pub(super) fn phase(h: &Harness, rid: Rid) -> Phase {
    h.core.clients[&rid].phase.clone()
}

pub(super) struct Settling {
    pub(super) holder: Harness,
    pub(super) r: Harness,
    pub(super) rid: Rid,
    /// What the step that started the settle did.
    pub(super) start: Vec<Action>,
}

/// Node 2's op to node 1 (which never sees it), its first deadline reached
/// with `cached` as the cached holder: the settle has just started.
pub(super) fn settling(policy: Policy, cached: Option<NodeId>) -> Settling {
    let (holder, mut r) = pair();
    let rid = r.rid(1);
    let op = r.create("x");
    let out = r.step(Event::Submit {
        policy,
        rid,
        op,
        tag: Default::default(),
    });
    assert!(!forwards(&out).is_empty(), "no forward: {out:?}");
    let d = deadline_timer(&r, &out);
    r.core.lease.cached_holder = cached;
    let dl = Deadlines::new(&r.core.config().clone());
    r.advance(dl.client_deadline - dl.settle_window);
    let start = r.step(Event::Timer { id: d });
    assert_eq!(r.core.stats.settles_sent, 1, "{start:?}");
    assert!(r.core.clients[&rid].settle);
    Settling {
        holder,
        r,
        rid,
        start,
    }
}

/// The op goes down the lease path (as `retry_or_lease` sends it after its
/// attempts), its attempts not spent.
pub(super) fn onto_the_lease_path(s: &mut Settling) {
    let mut out = Vec::new();
    let now = s.r.clk();
    s.r.core.lease_path(now, s.rid, &s.r.meta, &mut out);
    assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease, "{out:?}");
    assert!(settle_asks(&out).is_empty(), "{out:?}");
    assert_eq!(s.r.core.clients[&s.rid].attempts, 0);
}

/// Step the clock by 10 ms up to `ms`, firing what is due; every action.
pub(super) fn run_for(h: &mut Harness, ms: u64) -> Vec<Action> {
    let mut all = Vec::new();
    for _ in 0..ms / 10 {
        h.advance(10);
        all.extend(fire_due(h));
    }
    all
}

pub(super) fn deliver_to_holder(s: &mut Settling, req: OpId, out_of: &[Action]) -> Vec<Action> {
    let msg = sends(out_of)
        .into_iter()
        .find_map(|(to, m)| {
            matches!(m, PeerMsg::MutateRequest { req: r, .. } if *r == req && to == 1)
                .then(|| m.clone())
        })
        .expect("the request to node 1");
    let answered = s.holder.step_archived(Event::Peer { from: 2, msg });
    let reply = sends(&answered)
        .into_iter()
        .find(|(to, m)| *to == 2 && matches!(m, PeerMsg::MutateReply { .. }))
        .unwrap_or_else(|| panic!("no reply to node 2: {answered:?}"))
        .1
        .clone();
    s.r.step(Event::Peer {
        from: 1,
        msg: reply,
    })
}

/// Run the clock on, firing what is due and answering every settle probe or
/// forward the way a node would: node 1 (the root) answers `Busy` to the
/// first `busy` asks and the settle for real after that, any other node
/// `NotHolder { 0 }`. After a `Busy` the phase and attempts are what they were.
/// `first_in` bounds the first ask (ms from the start of the call). Returns
/// the asks seen, in order, and whether the op was settled.
fn drive(
    s: &mut Settling,
    mut out: Vec<Action>,
    busy: u32,
    first_in: u64,
    max_ms: u64,
) -> (Vec<NodeId>, bool) {
    let rid = s.rid;
    let mut asked = Vec::new();
    let mut busy_left = busy;
    let mut elapsed = 0;
    loop {
        for (to, req) in settle_asks(&out) {
            if asked.is_empty() {
                assert!(
                    elapsed <= first_in,
                    "the first ask came at {elapsed} ms, after {first_in} ms"
                );
            }
            asked.push(to);
            let before = (phase(&s.r, rid), s.r.core.clients[&rid].attempts);
            if to != 1 {
                answer(&mut s.r, to, req, MutateOutcome::NotHolder { holder: 0 });
            } else if busy_left > 0 {
                busy_left -= 1;
                answer(&mut s.r, to, req, MutateOutcome::Busy);
            } else {
                let done = deliver_to_holder(s, req, &out);
                assert!(!told_in_doubt(&done, rid), "{done:?}");
                return (asked, !s.r.core.clients.contains_key(&rid));
            }
            let after = (phase(&s.r, rid), s.r.core.clients[&rid].attempts);
            assert_eq!(before, after, "a refusal of a probe moved the op");
        }
        if elapsed >= max_ms {
            return (asked, false);
        }
        s.r.advance(10);
        elapsed += 10;
        out = fire_due(&mut s.r);
    }
}

/// qsla U1 (`sticky-s4-idle+unsettled+part2` seed 1898: Busy x4, then the
/// lease path, the root reachable and never asked): a settle on the lease
/// path whose cached holder is reachable asks it within one backoff; the
/// ask spends no attempt and a `Busy` answer leaves the op where it was; a
/// later ask is answered. Fails on the parent: nothing is sent.
#[test]
fn qsla_u1_a_lease_path_settle_asks_the_reachable_cached_holder() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let (asked, settled) = drive(&mut s, Vec::new(), 1, backoff, 3_000);
    assert_eq!(asked.first(), Some(&1), "{asked:?}");
    assert!(settled, "not settled by the asks {asked:?}");
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
}

/// qsla U2 (`...+s3ack+part2` seeds 1543, 531): the lease read the settle
/// learns its holder from is stale (it names nobody), the op takes the lease
/// path, and the tick still asks a reachable sequencer. Fails on the parent:
/// nothing asks again before the acquisition ends.
#[test]
fn qsla_u2_a_stale_learn_holder_read_does_not_leave_the_settle_silent() {
    let mut s = settling(Policy::Client, None);
    assert_eq!(phase(&s.r, s.rid), Phase::LearnHolder, "{:?}", s.start);
    let (get, read) = only_s3(&s.start);
    assert!(matches!(read, S3Op::LeaseGet), "{read:?}");
    let stale = Lease {
        released: true,
        ..lease_of(0, 1, s.r.now.plus(1_000).0)
    };
    let out = s.r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((stale, tag())))),
    });
    assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease, "{out:?}");
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let (asked, settled) = drive(&mut s, out, 1, backoff, 3_000);
    assert_eq!(asked.first(), Some(&1), "{asked:?}");
    assert!(settled, "not settled by the asks {asked:?}");
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
}

/// qsla U3 (seeds 57, 822, 1967): the cached holder is stale and answers
/// `NotHolder { 0 }` to the settle; the lease path is taken as before, and
/// the tick goes on to the next reachable node (the root), not only to the
/// stale holder. Fails on the parent: nobody is asked.
#[test]
fn qsla_u3_not_holder_zero_from_a_stale_holder_asks_the_next_peer() {
    let mut s = settling(Policy::Client, Some(3));
    let asks = settle_asks(&s.start);
    let [(3, req)] = asks.as_slice() else {
        panic!("expected one settle ask of node 3: {:?}", s.start);
    };
    let out = answer(&mut s.r, 3, *req, MutateOutcome::NotHolder { holder: 0 });
    assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease, "{out:?}");
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let (asked, settled) = drive(&mut s, out, 0, 3 * backoff, 3_000);
    assert!(asked.contains(&1), "the root was not asked: {asked:?}");
    assert!(settled, "not settled by the asks {asked:?}");
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
}

/// qsla U4: at the settle's second deadline, on the lease path with the root
/// reachable, one final ask goes out and the deadline moves one forward
/// timeout; the next deadline ends the op in doubt without a second ask.
/// Fails on the parent: the op is told in doubt at the first deadline.
#[test]
fn qsla_u4_the_second_deadline_asks_once_more_and_waits_a_forward_timeout() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    // (Straight to the deadline: no tick runs in between.)
    let id = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no deadline timer");
    };
    let ahead = u64::try_from(at.0 - s.r.clk().wait.0).expect("the deadline is ahead");
    s.r.advance(ahead);
    let out = s.r.step(Event::Timer { id });
    assert!(!told_in_doubt(&out, s.rid), "no final ask: {out:?}");
    let asks = settle_asks(&out);
    assert_eq!(asks.len(), 1, "{out:?}");
    assert_eq!(asks[0].0, 1, "{out:?}");
    let id2 = s.r.core.clients[&s.rid].deadline;
    assert_ne!(id, id2, "the deadline was not moved");
    let Some(TimerAt::Wait(at2)) = s.r.core.timer_at(id2) else {
        panic!("no moved deadline timer");
    };
    assert_eq!(at2.0, s.r.clk().wait.0 + i64::try_from(fwd).expect("ms"));
    s.r.advance(fwd);
    let out = s.r.step(Event::Timer { id: id2 });
    assert!(told_in_doubt(&out, s.rid), "{out:?}");
    assert!(forwards(&out).is_empty(), "a second final ask: {out:?}");
    assert_eq!(s.r.core.stats.client_unsettled_eio, 1);
}

/// qsla U5 (passes on the parent): a root that answers every ask `Busy` ends
/// the settle in doubt by its window plus one forward timeout.
#[test]
fn qsla_u5_a_root_busy_for_ever_ends_the_settle_within_window_and_forward_timeout() {
    let mut s = settling(Policy::Client, Some(1));
    let cfg = s.r.core.config().clone();
    let window = Deadlines::new(&cfg).settle_window;
    let t0 = s.r.clk().wait.0;
    let mut pending = settle_asks(&s.start);
    let mut told_at = None;
    let mut steps = 0;
    while told_at.is_none() && s.r.clk().wait.0 - t0 < i64::try_from(window * 2).expect("ms") {
        let mut out = Vec::new();
        for (to, req) in std::mem::take(&mut pending) {
            out.extend(answer(&mut s.r, to, req, MutateOutcome::Busy));
        }
        s.r.advance(10);
        out.extend(fire_due(&mut s.r));
        pending = settle_asks(&out);
        if told_in_doubt(&out, s.rid) {
            told_at = Some(s.r.clk().wait.0 - t0);
        }
        steps += 1;
        assert!(steps < 10_000, "a loop");
    }
    let told = u64::try_from(told_at.expect("never told in doubt")).expect("ms");
    assert!(
        told + 10 >= window,
        "told at {told} before the window {window}"
    );
    assert!(
        told <= window + cfg.forward_timeout_ms + 100,
        "told at {told}: window {window} + forward timeout {}",
        cfg.forward_timeout_ms
    );
    assert_eq!(s.r.core.stats.client_unsettled_eio, 1);
}

/// qsla C1 (passes on the parent): an op that is not settling, answered
/// `Busy` until its retries are spent, takes the lease path and then asks
/// nobody.
#[test]
fn qsla_c1_a_non_settle_op_busy_four_times_takes_the_lease_path_and_stays_there() {
    let (_holder, mut r) = pair();
    let rid = r.rid(1);
    let op = r.create("x");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let mut pending = forwards(&out);
    let mut spent = 0;
    while phase(&r, rid) != Phase::WaitingLease {
        assert!(!pending.is_empty() || spent < 100, "no forward to answer");
        let mut out = Vec::new();
        for (to, req) in std::mem::take(&mut pending) {
            out.extend(answer(&mut r, to, req, MutateOutcome::Busy));
        }
        r.advance(10);
        out.extend(fire_due(&mut r));
        pending = forwards(&out);
        spent += 1;
        assert!(spent < 1_000, "never left the retries");
        assert!(!r.core.clients[&rid].settle);
    }
    assert!(r.core.clients[&rid].attempts >= r.core.cfg.forward_retries);
    let step = r.core.cfg.forward_backoff_ms.max(10);
    let later = run_for(&mut r, 5 * step);
    assert!(forwards(&later).is_empty(), "{later:?}");
    assert_eq!(phase(&r, rid), Phase::WaitingLease);
}

/// Node 2 cut off from nodes 1 and 3 past the grace, its settle started and
/// on the lease path (the stale lease read answered); everything the steps
/// did, and the start of the settle on the wait clock.
fn isolated_settle() -> (Harness, Rid, Vec<Action>, i64) {
    let (_holder, mut r) = pair();
    let rid = r.rid(1);
    let op = r.create("x");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let d = deadline_timer(&r, &out);
    r.step(peers_event(false));
    for node in [1, 3] {
        r.core.note_p2p_result(r.clk(), node, false);
    }
    r.advance(r.core.cfg.inbox_p2p_grace_ms + 1);
    assert!(!r.core.reaches(r.clk(), 1) && !r.core.reaches(r.clk(), 3));
    let cfg = r.core.config().clone();
    let dl = Deadlines::new(&cfg);
    let ahead = (dl.client_deadline - dl.settle_window).saturating_sub(cfg.inbox_p2p_grace_ms + 1);
    r.advance(ahead);
    let mut all = r.step(Event::Timer { id: d });
    assert_eq!(r.core.stats.settles_sent, 1, "{all:?}");
    let t0 = r.clk().wait.0;
    if let Some(get) = s3_ops(&all)
        .into_iter()
        .find(|(_, op)| matches!(op, S3Op::LeaseGet))
        .map(|(id, _)| id)
    {
        let stale = Lease {
            released: true,
            ..lease_of(0, 1, r.now.plus(1_000).0)
        };
        all.extend(r.step(Event::S3 {
            op: get,
            result: S3Result::LeaseGet(Ok(Some((stale, tag())))),
        }));
    }
    (r, rid, all, t0)
}

fn peers_event(up: bool) -> Event {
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

/// qsla C2 (passes on the parent): a requester cut off from every peer sends
/// nothing for its settle and ends it in doubt by its window + forward timeout.
#[test]
fn qsla_c2_an_isolated_requester_sends_nothing_and_ends_by_the_window() {
    let (mut r, rid, mut all, t0) = isolated_settle();
    let cfg = r.core.config().clone();
    let dl = Deadlines::new(&cfg);
    let mut told_at = None;
    while told_at.is_none() && r.clk().wait.0 - t0 < i64::try_from(dl.settle_window * 2).unwrap() {
        r.advance(10);
        let out = fire_due(&mut r);
        if told_in_doubt(&out, rid) {
            told_at = Some(u64::try_from(r.clk().wait.0 - t0).expect("ms"));
        }
        all.extend(out);
    }
    assert!(forwards(&all).is_empty(), "an isolated node sent: {all:?}");
    let told = told_at.expect("never told in doubt");
    assert!(
        told <= dl.settle_window + cfg.forward_timeout_ms + 100,
        "{told}"
    );
    assert_eq!(r.core.stats.client_unsettled_eio, 1);
}

/// qsla K5: a peer that was out of reach and is healed mid-window is probed
/// within one tick delay of the heal (no peer is written off for the window).
/// Fails on the parent: nothing is ever sent.
#[test]
fn qsla_k5_a_healed_peer_is_probed_within_a_tick() {
    let (mut r, rid, all, _) = isolated_settle();
    assert!(forwards(&all).is_empty(), "{all:?}");
    let out = run_for(&mut r, 300);
    assert!(forwards(&out).is_empty(), "sent while cut off: {out:?}");
    r.step(peers_event(true));
    for node in [1, 3] {
        r.core.note_p2p_result(r.clk(), node, true);
    }
    assert!(r.core.reaches(r.clk(), 1));
    let delay = r.core.cfg.forward_timeout_ms;
    let out = run_for(&mut r, delay + 10);
    assert!(
        !settle_asks(&out).is_empty(),
        "no probe within {delay} ms of the heal: {out:?}"
    );
    assert_eq!(phase(&r, rid), Phase::WaitingLease);
}

/// qsla C3 (passes on the parent): a `System` settle on the lease path asks
/// nobody.
#[test]
fn qsla_c3_a_system_settle_on_the_lease_path_asks_nobody() {
    let mut s = settling(Policy::System, Some(1));
    onto_the_lease_path(&mut s);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let out = run_for(&mut s.r, 5 * backoff);
    assert!(forwards(&out).is_empty(), "{out:?}");
    assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease);
}

/// Node 2's settle on the lease path (the stale lease read answered), the
/// requester itself still not the holder; the step's actions.
fn on_the_lease_path_after_a_stale_read(cached: Option<NodeId>) -> (Settling, Vec<Action>) {
    let mut s = settling(Policy::Client, cached);
    let (get, _) = only_s3(&s.start);
    let stale = Lease {
        released: true,
        ..lease_of(0, 1, s.r.now.plus(1_000).0)
    };
    let out = s.r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((stale, tag())))),
    });
    assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease, "{out:?}");
    // (The tick armed at the entry is due at once.)
    let mut out = out;
    out.extend(fire_due(&mut s.r));
    (s, out)
}

/// qsla K1: this node wins the lease while a probe is in flight: the op is
/// resolved once, the late reply to the probe is dropped, and `by_req` holds
/// nothing of the op. Fails on the parent: no probe is ever sent.
#[test]
fn qsla_k1_a_lease_won_with_a_probe_in_flight_resolves_once_and_unmaps_it() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    let asks = settle_asks(&out);
    let [(_, probe)] = asks.as_slice() else {
        panic!("expected the first probe at once: {out:?}");
    };
    let probe = *probe;
    assert!(s.r.core.by_req.contains_key(&probe));
    s.r.hold(2, None);
    let now = s.r.clk();
    let mut out = Vec::new();
    s.r.core.on_acquire_finished(now, true, &s.r.meta, &mut out);
    out.extend(s.r.archive_lands());
    assert!(!told_in_doubt(&out, s.rid), "{out:?}");
    assert!(!s.r.core.clients.contains_key(&s.rid), "{out:?}");
    assert!(s.r.core.by_req.is_empty(), "{:?}", s.r.core.by_req);
    assert!(
        !s.r.core
            .timers
            .values()
            .any(|(t, _)| matches!(t, Timer::SettleAsk(_))),
        "the tick's timer outlived the op"
    );
    let late = answer(&mut s.r, 1, probe, MutateOutcome::Busy);
    assert!(replies(&late).is_empty(), "{late:?}");
    assert!(s.r.core.by_req.is_empty());
}

/// qsla K2: nodes that name each other as the holder, again and again, do not
/// make the settle probe faster than the tick: the sends stay within a bound
/// set by the delay. (The tick's probe only hears a redirect, so the bound
/// is the tick's own, and the test also covers the final-ask-free chain.
/// It fails on the parent, which sends nothing.)
#[test]
fn qsla_k2_ping_pong_redirects_do_not_outrun_the_tick() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let span = 3_000;
    let mut sent = 0;
    let mut pending = forwards(&out);
    for _ in 0..span / 10 {
        while let Some((to, req)) = pending.pop() {
            sent += 1;
            let outcome = if to == 1 {
                MutateOutcome::NotHolder { holder: 3 }
            } else {
                MutateOutcome::NotHolder { holder: 0 }
            };
            pending.extend(forwards(&answer(&mut s.r, to, req, outcome)));
        }
        s.r.advance(10);
        pending.extend(forwards(&fire_due(&mut s.r)));
    }
    assert!(sent >= 2, "no probe was sent: {sent}");
    assert!(
        sent <= 2 * (span / backoff + 2),
        "{sent} sends in {span} ms with a {backoff} ms tick"
    );
}

/// qsla K3: a dead root and peers that answer `NotHolder { 0 }`: the tick
/// moves the op and its acquisition not at all (no S3 request, no new job,
/// the phase and attempts stay), and when this node wins the lease the op is
/// resolved at once. Fails on the parent: nothing is asked.
#[test]
fn qsla_k3_probes_leave_the_acquisition_alone_and_a_won_lease_resolves() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    let mut all = out;
    let mut asks = 0;
    for _ in 0..200 {
        for (to, req) in forwards(&all) {
            asks += 1;
            let o = answer(&mut s.r, to, req, MutateOutcome::NotHolder { holder: 0 });
            assert!(s3_ops(&o).is_empty(), "the answer moved S3: {o:?}");
        }
        s.r.advance(10);
        all = fire_due(&mut s.r);
        assert!(s3_ops(&all).is_empty(), "the tick moved S3: {all:?}");
        assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease);
        assert_eq!(s.r.core.clients[&s.rid].attempts, 0);
    }
    assert!(asks >= 2, "only {asks} probes in 2 s");
    s.r.hold(2, None);
    let now = s.r.clk();
    let mut out = Vec::new();
    s.r.core.on_acquire_finished(now, true, &s.r.meta, &mut out);
    out.extend(s.r.archive_lands());
    assert!(!s.r.core.clients.contains_key(&s.rid), "{out:?}");
    assert!(!told_in_doubt(&out, s.rid), "{out:?}");
}

/// A held (ADR-77, `ack=s3`) settle on the lease path, whose hold ran out
/// before the settle began (`undecided_at` unset); `cached` is the cached
/// holder.
fn held_on_the_lease_path(cached: Option<NodeId>) -> Settling {
    let mut s = settling(Policy::Client, cached);
    s.r.core.cfg.ack_s3 = true;
    s.r.core.clients.get_mut(&s.rid).expect("op").ns_open_sends = 1;
    onto_the_lease_path(&mut s);
    assert!(
        s.r.core.hold_applies(s.rid, &s.r.meta),
        "the settle is not held"
    );
    assert!(s.r.core.clients[&s.rid].undecided_at.is_none());
    s
}

/// Node 2 sees only the nodes in `up` linked and reached (a lost link counts
/// once the P2P grace has passed: `grace`).
fn only_reaching(h: &mut Harness, up: &[NodeId], grace: bool) {
    h.step(Event::Peers {
        registry_complete: true,
        links: [1, 3]
            .into_iter()
            .map(|node| {
                let on = up.contains(&node);
                crate::event::PeerLink {
                    node,
                    connected: on,
                    last_seen: None,
                    rtt_ms: on.then_some(1),
                    since: on.then_some(WaitMs(0)),
                }
            })
            .collect(),
        lapses: 0,
    });
    for node in [1, 3] {
        h.core.note_p2p_result(h.clk(), node, up.contains(&node));
    }
    if grace {
        h.advance(h.core.cfg.inbox_p2p_grace_ms + 1);
    }
    for node in [1, 3] {
        assert_eq!(h.core.reaches(h.clk(), node), up.contains(&node));
    }
}

/// What a tick must leave alone: the phase, the retry timer, the attempts.
fn tick_state(s: &Settling) -> (Phase, Option<TimerId>, u32) {
    let c = &s.r.core.clients[&s.rid];
    (c.phase.clone(), c.timer, c.attempts)
}

/// qsla K4 (`sticky-s4-merge+unsettled` lr seed 1622: a held settle, its
/// hold run out before the settle began, sat on the lease path and asked
/// nobody while the root came back): an `ack=s3` settle that an ADR-77 hold
/// applies to is asked by the tick, the root only, never a peer; the ask
/// spends no attempt. Fails on the parent: nothing is sent.
#[test]
fn qsla_k4_a_held_ack_s3_settle_asks_the_root_only() {
    let mut s = held_on_the_lease_path(Some(1));
    let out = run_for(&mut s.r, 1_500);
    let asked: Vec<NodeId> = forwards(&out).iter().map(|(n, _)| *n).collect();
    assert!(!asked.is_empty(), "the held settle asked nobody: {out:?}");
    assert!(asked.iter().all(|n| *n == 1), "asked a peer: {asked:?}");
    assert_eq!(s.r.core.clients[&s.rid].attempts, 0);
    assert!(s.r.core.stats.settle_held_asks >= 1);
}

/// qsla K4b (seed 1622's path): the root answers the held tick's ask `Busy`;
/// that refreshes the hold (`undecided_at`), so the second deadline holds
/// the end instead of telling the op in doubt. Fails on the parent: the tick
/// asks nobody, the hold never starts and the op is in doubt.
#[test]
fn qsla_k4b_a_root_busy_to_the_held_tick_holds_the_end() {
    let mut s = held_on_the_lease_path(Some(1));
    let mut out = run_for(&mut s.r, 60);
    let asks = settle_asks(&out);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected one ask of the root: {out:?}");
    };
    out.extend(answer(&mut s.r, 1, *req, MutateOutcome::Busy));
    assert!(s.r.core.clients[&s.rid].undecided_at.is_some());
    let id = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no deadline timer");
    };
    s.r.advance(u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead"));
    let out = s.r.step(Event::Timer { id });
    assert!(!told_in_doubt(&out, s.rid), "{out:?}");
    assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
    let id2 = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at2)) = s.r.core.timer_at(id2) else {
        panic!("no moved deadline timer");
    };
    assert!(
        at2.0 > at.0,
        "the deadline did not move: {} {}",
        at2.0,
        at.0
    );
}

/// qsla K4c: the held tick leaves the phase, the retry timer and the
/// attempts as they are (it is a probe beside the lease path, not a hold
/// round: `rearm_hold_ask` cancels the timer and moves the phase).
#[test]
fn qsla_k4c_the_held_tick_leaves_the_phase_and_the_timer() {
    let mut s = held_on_the_lease_path(Some(1));
    let mut asked = false;
    for _ in 0..150 {
        let before = tick_state(&s);
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        if !settle_asks(&out).is_empty() {
            asked = true;
            assert_eq!(tick_state(&s), before, "a tick moved the op: {out:?}");
            break;
        }
    }
    assert!(asked, "no tick asked");
}

/// qsla K4d: a probe that no answer reached stands in for the held tick's
/// next asks until a forward timeout has passed.
#[test]
fn qsla_k4d_an_unanswered_held_ask_is_not_repeated_within_a_forward_timeout() {
    let mut s = held_on_the_lease_path(Some(1));
    let first = run_for(&mut s.r, 60);
    assert_eq!(settle_asks(&first).len(), 1, "{first:?}");
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let early = run_for(&mut s.r, fwd - 120);
    assert!(settle_asks(&early).is_empty(), "{early:?}");
    let later = run_for(&mut s.r, 300);
    assert_eq!(settle_asks(&later).len(), 1, "{later:?}");
}

/// qsla K4e: with the root out of reach the held tick sends nothing, to
/// nobody (not even to the holder of the touched generation, which is
/// reached), and leaves the lease retry timer and the attempts; once the
/// root is reached again it is asked within a forward timeout.
#[test]
fn qsla_k4e_an_unreached_root_is_not_asked_and_no_holder_stands_in() {
    let mut s = held_on_the_lease_path(Some(1));
    let dir = s.r.meta.allocate_ino(ROOT_INO).unwrap();
    let seq = s.r.meta.applied_seq().unwrap_or(0) + 1;
    Replica::apply_segment(
        &s.r.meta,
        seq,
        1,
        0,
        &[],
        &[],
        &[
            LogRecord::Mkdir {
                parent: ROOT_INO,
                name: "d".into(),
                ino: dir,
                mode: 0o755,
                uid: 0,
                gid: 0,
                time_ns: 1,
            },
            LogRecord::delegate_one(3, 7, dir, constellation_meta::SubtreeKind::Sticky),
        ],
    )
    .unwrap();
    assert!(Replica::delegation_table(&s.r.meta)
        .iter()
        .any(|e| e.gen == 7 && e.node == 3));
    s.r.core.clients.get_mut(&s.rid).expect("op").touched_gen = 7;
    only_reaching(&mut s.r, &[3], true);
    let id = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no deadline timer");
    };
    let left = u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead");
    assert!(left > 400, "no room to run: {left}");
    let before = tick_state(&s);
    let out = run_for(&mut s.r, left / 3);
    assert!(
        forwards(&out).is_empty(),
        "sent with the root out of reach: {out:?}"
    );
    assert_eq!(tick_state(&s), before);
    assert!(
        s.r.core.clients[&s.rid].ask_k >= 2,
        "the wake-ups did not back off"
    );
    only_reaching(&mut s.r, &[1, 3], false);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = run_for(&mut s.r, (fwd + 10).min(left / 3));
    let asked: Vec<NodeId> = forwards(&out).iter().map(|(n, _)| *n).collect();
    assert_eq!(asked, vec![1], "{out:?}");
}

/// qsla K4f: the epoch's carrier (a new root after a takeover) is asked when
/// the cached holder is out of reach, and a node that only answered
/// undecided (`undecided_from`, which may be a generation's holder) is not
/// asked in its place.
#[test]
fn qsla_k4f_a_new_root_is_asked_and_an_undecided_node_is_not() {
    let mut s = held_on_the_lease_path(Some(1));
    s.r.core.pr.carried = Some(crate::event::Carrier {
        node: 3,
        epoch: 5,
        expires_unix_ms: i64::MAX,
    });
    only_reaching(&mut s.r, &[3], true);
    let out = run_for(&mut s.r, 400);
    let asked: Vec<NodeId> = forwards(&out).iter().map(|(n, _)| *n).collect();
    assert!(!asked.is_empty(), "nobody asked: {out:?}");
    assert!(asked.iter().all(|n| *n == 3), "{asked:?}");

    let mut s = held_on_the_lease_path(Some(1));
    s.r.core.clients.get_mut(&s.rid).expect("op").undecided_from = Some(3);
    only_reaching(&mut s.r, &[3], true);
    let out = run_for(&mut s.r, 400);
    assert!(
        forwards(&out).is_empty(),
        "an undecided node was asked: {out:?}"
    );
}

/// qsla K4g: a root that a takeover demoted is still reached (and still the
/// held-by node and the cached holder): the carrier is asked, and the
/// demoted root's `NotHolder { 0 }` does not keep the tick on it.
#[test]
fn qsla_k4g_a_demoted_root_does_not_starve_the_carrier() {
    let mut s = held_on_the_lease_path(Some(1));
    s.r.core.clients.get_mut(&s.rid).expect("op").held_by = Some((1, 0));
    s.r.core.pr.carried = Some(crate::event::Carrier {
        node: 3,
        epoch: 5,
        expires_unix_ms: i64::MAX,
    });
    assert!(s.r.core.reaches(s.r.clk(), 1) && s.r.core.reaches(s.r.clk(), 3));
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let mut asked = Vec::new();
    let mut out = Vec::new();
    for t in 0..60u64 {
        for (to, req) in settle_asks(&out) {
            // (Only the asks inside a forward timeout: a carrier whose
            // `NotHolder { 0 }` goes on longer is denied, askcap_m.)
            if t * 10 < fwd {
                asked.push(to);
            }
            answer(&mut s.r, to, req, MutateOutcome::NotHolder { holder: 0 });
        }
        s.r.advance(10);
        out = fire_due(&mut s.r);
    }
    assert!(asked.contains(&3), "the carrier was never asked: {asked:?}");
    assert!(
        asked.iter().all(|n| *n == 3),
        "the demoted root was asked first: {asked:?}"
    );
}

/// qsla K4h: a held settle that is off the lease path (a hold's own ask moved
/// it to `Forwarded`) is not ticked.
#[test]
fn qsla_k4h_a_hold_ask_in_flight_stops_the_tick() {
    let mut s = held_on_the_lease_path(Some(1));
    let first = run_for(&mut s.r, 60);
    assert_eq!(settle_asks(&first).len(), 1, "{first:?}");
    let c = s.r.core.clients.get_mut(&s.rid).expect("op");
    c.probe = None;
    c.phase = Phase::Forwarded {
        req: OpId(u64::MAX),
        holder: 1,
    };
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = run_for(&mut s.r, fwd.min(300));
    assert!(forwards(&out).is_empty(), "{out:?}");
}

/// qsla K6 (passes on the parent): a settle that already took a final ask,
/// a forward grace or ADR-77's final ask is not given a second extension at
/// its deadline.
#[test]
fn qsla_k6_the_final_ask_does_not_stack_with_another_grace() {
    for which in 0..3 {
        let mut s = settling(Policy::Client, Some(1));
        onto_the_lease_path(&mut s);
        {
            let c = s.r.core.clients.get_mut(&s.rid).expect("op");
            match which {
                0 => c.final_ask = true,
                1 => c.forward_grace = true,
                _ => c.hold_final_asked = true,
            }
        }
        let id = s.r.core.clients[&s.rid].deadline;
        let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
            panic!("no deadline timer");
        };
        let ahead = u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead");
        s.r.advance(ahead);
        let out = s.r.step(Event::Timer { id });
        assert!(told_in_doubt(&out, s.rid), "case {which}: {out:?}");
        assert!(forwards(&out).is_empty(), "case {which}: {out:?}");
    }
}

/// qsla K7 (passes on the parent): when the epoch stops taking writes the
/// tick stops probing.
#[test]
fn qsla_k7_a_freezing_epoch_stops_the_tick() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    let mut all = out;
    all.extend(run_for(&mut s.r, 300));
    assert!(!settle_asks(&all).is_empty(), "the tick never probed");
    s.r.core.epoch.frozen = true;
    let later = run_for(&mut s.r, 1_500);
    assert!(forwards(&later).is_empty(), "{later:?}");
}

/// qsla U6: a `Held` answer to the final ask moves the deadline once more, by
/// a settle window (ADR-58 C5, FX-3 (c)), and never past the settle's cap: a
/// node that still has the op is waited for.
#[test]
fn qsla_u6_a_held_answer_to_the_final_ask_extends_by_a_window_under_the_cap() {
    for capped in [false, true] {
        let mut s = settling(Policy::Client, Some(1));
        onto_the_lease_path(&mut s);
        let window = Deadlines::new(&s.r.core.config().clone()).settle_window;
        let fwd = s.r.core.cfg.forward_timeout_ms;
        let id = s.r.core.clients[&s.rid].deadline;
        let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
            panic!("no deadline timer");
        };
        s.r.advance(u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead"));
        let out = s.r.step(Event::Timer { id });
        let asks = settle_asks(&out);
        let [(1, req)] = asks.as_slice() else {
            panic!("expected the final ask of node 1: {out:?}");
        };
        let now = s.r.clk().wait.0;
        let cap = now + i64::try_from(fwd).expect("ms") + 50;
        if capped {
            s.r.core.clients.get_mut(&s.rid).expect("op").settle_cap = WaitMs(cap);
        }
        assert!(
            !s.r.core.clients[&s.rid].probe_tick,
            "the final ask's probe is the tick's"
        );
        answer(&mut s.r, 1, *req, MutateOutcome::held(50));
        let id2 = s.r.core.clients[&s.rid].deadline;
        let Some(TimerAt::Wait(at2)) = s.r.core.timer_at(id2) else {
            panic!("no moved deadline timer");
        };
        let moved = at2.0 - now;
        if capped {
            assert_eq!(at2.0, cap, "the cap did not bind");
        } else {
            assert_eq!(moved, i64::try_from(window).expect("ms"), "{moved}");
        }
        assert!(moved > i64::try_from(fwd).expect("ms"), "{moved}");
        assert_eq!(s.r.core.stats.client_unsettled_eio, 0);
    }
}

/// qsla K8: a probe's answer that arrives after the op moved on to a phase
/// that waits for nothing of the probe (a park after the lease was won) is
/// dropped, not adopted over the park. Fails on the parent: no probe is sent.
#[test]
fn qsla_k8_a_probe_answer_is_not_adopted_over_a_park() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    let asks = settle_asks(&out);
    let [(_, probe)] = asks.as_slice() else {
        panic!("expected the first probe at once: {out:?}");
    };
    s.r.core.clients.get_mut(&s.rid).expect("op").phase = Phase::Recalling;
    answer(&mut s.r, 1, *probe, MutateOutcome::held(50));
    assert_eq!(phase(&s.r, s.rid), Phase::Recalling);
}

/// qsla K9 (passes on the parent): a settle with an inbox batch is not probed
/// (ADR-78, not covered: the F1 tombstone interplay).
#[test]
fn qsla_k9_a_settle_with_an_inbox_batch_is_not_probed() {
    let mut s = settling(Policy::Client, Some(1));
    s.r.core
        .clients
        .get_mut(&s.rid)
        .expect("op")
        .inbox_keys
        .push(constellation_store_s3::inbox::InboxKey {
            epoch: 1,
            node: 2,
            n: 1,
        });
    onto_the_lease_path(&mut s);
    let out = run_for(&mut s.r, 1_500);
    assert!(forwards(&out).is_empty(), "{out:?}");
}

/// qsla K10: a probe that no answer reached stands in for the next ones until
/// a forward timeout has passed. Fails on the parent: no probe is sent.
#[test]
fn qsla_k10_an_unanswered_probe_is_not_sent_again_within_a_forward_timeout() {
    let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
    assert_eq!(settle_asks(&out).len(), 1, "{out:?}");
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let early = run_for(&mut s.r, fwd - 60);
    assert!(settle_asks(&early).is_empty(), "{early:?}");
    let later = run_for(&mut s.r, 200);
    assert_eq!(settle_asks(&later).len(), 1, "{later:?}");
}

/// qsla K11 (passes on the parent): an op of a replay is not probed, even
/// marked as settling.
#[test]
fn qsla_k11_a_replays_op_on_the_lease_path_is_not_probed() {
    let (_holder, mut r) = pair();
    let rid = r.rid(1);
    let op = r.create("x");
    let mut out = Vec::new();
    r.core.submit(
        r.clk(),
        rid,
        op,
        Policy::Client,
        Default::default(),
        None,
        crate::core::client::Origin::Replay {
            queue_seq: 1,
            deps: Default::default(),
        },
        &r.meta,
        &mut out,
    );
    r.core.clients.get_mut(&rid).expect("op").settle = true;
    let now = r.clk();
    let mut out = Vec::new();
    r.core.lease_path(now, rid, &r.meta, &mut out);
    assert_eq!(phase(&r, rid), Phase::WaitingLease, "{out:?}");
    let later = run_for(&mut r, 1_500);
    assert!(forwards(&later).is_empty(), "{later:?}");
}

/// qsla K12: a tick probe answered with a redirect or `Held` is only heard:
/// the op stays on the lease path (its phase and its retry timer are what
/// they were). Fails on the parent: no probe is sent.
#[test]
fn qsla_k12_a_probe_answer_that_is_not_an_outcome_leaves_the_phase() {
    for outcome in [
        MutateOutcome::NotHolder { holder: 3 },
        MutateOutcome::held(50),
    ] {
        let (mut s, out) = on_the_lease_path_after_a_stale_read(None);
        let asks = settle_asks(&out);
        let [(to, probe)] = asks.as_slice() else {
            panic!("expected the first probe at once: {out:?}");
        };
        let timer = s.r.core.clients[&s.rid].timer;
        let out = answer(&mut s.r, *to, *probe, outcome.clone());
        assert!(forwards(&out).is_empty(), "{outcome:?}: {out:?}");
        assert_eq!(phase(&s.r, s.rid), Phase::WaitingLease, "{outcome:?}");
        assert_eq!(s.r.core.clients[&s.rid].timer, timer, "{outcome:?}");
    }
}

/// qsla K13 (passes on the parent): a node that holds the lease is not probed
/// for a settle on the lease path (its acquisition resolves the op itself).
#[test]
fn qsla_k13_a_lease_holder_does_not_probe() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    s.r.hold(2, None);
    let out = run_for(&mut s.r, 1_500);
    assert!(forwards(&out).is_empty(), "{out:?}");
}

/// qsla U7: the final ask finds a tick probe still in flight and adopts it: a
/// `Held` answer to it counts as the final ask's (the window's extension),
/// not as the tick's, which is only heard. Fails on the parent: no probe.
#[test]
fn qsla_u7_a_tick_probe_in_flight_at_the_deadline_becomes_the_final_ask() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let window = Deadlines::new(&s.r.core.config().clone()).settle_window;
    let id = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no deadline timer");
    };
    let ahead = u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead");
    // (The tick's first probe leaves 300 ms before the deadline: younger than
    // a forward timeout when it comes.)
    s.r.advance(ahead - 300);
    let out = fire_due(&mut s.r);
    let asks = settle_asks(&out);
    let [(1, req)] = asks.as_slice() else {
        panic!("expected the tick's probe of node 1: {out:?}");
    };
    assert!(s.r.core.clients[&s.rid].probe_tick);
    s.r.advance(300);
    let out = s.r.step(Event::Timer { id });
    assert!(!told_in_doubt(&out, s.rid), "{out:?}");
    assert!(settle_asks(&out).is_empty(), "a second probe: {out:?}");
    assert!(!s.r.core.clients[&s.rid].probe_tick, "still the tick's");
    let now = s.r.clk().wait.0;
    answer(&mut s.r, 1, *req, MutateOutcome::held(50));
    let id2 = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at2)) = s.r.core.timer_at(id2) else {
        panic!("no moved deadline timer");
    };
    assert_eq!(at2.0 - now, i64::try_from(window).expect("ms"));
}

/// Node 2 on a roster of nodes 1 and 3 to 6, all reachable, its settle on the
/// lease path after a stale read.
fn on_the_lease_path_with_a_big_roster() -> (Settling, Vec<Action>) {
    let (holder, mut r) = pair();
    r.step(Event::Peers {
        registry_complete: true,
        links: [1, 3, 4, 5, 6]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: true,
                last_seen: None,
                rtt_ms: Some(1),
                since: Some(WaitMs(0)),
            })
            .collect(),
        lapses: 0,
    });
    let rid = r.rid(1);
    let op = r.create("x");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let d = deadline_timer(&r, &out);
    r.core.lease.cached_holder = None;
    let dl = Deadlines::new(&r.core.config().clone());
    r.advance(dl.client_deadline - dl.settle_window);
    let start = r.step(Event::Timer { id: d });
    let mut s = Settling {
        holder,
        r,
        rid,
        start,
    };
    let (get, _) = only_s3(&s.start);
    let stale = Lease {
        released: true,
        ..lease_of(0, 1, s.r.now.plus(1_000).0)
    };
    let mut out = s.r.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((stale, tag())))),
    });
    out.extend(fire_due(&mut s.r));
    (s, out)
}

/// qsla K14: a tick probe answered `NotHolder { h }` or `Held` is heard, and
/// the next ask goes to that node first, not to the next of a long roster.
/// Fails on the parent: no probe is sent.
#[test]
fn qsla_k14_a_named_holder_is_asked_next() {
    for named in [6, 5] {
        let (mut s, out) = on_the_lease_path_with_a_big_roster();
        let asks = settle_asks(&out);
        let [(first, req)] = asks.as_slice() else {
            panic!("expected the first probe at once: {out:?}");
        };
        assert_eq!(*first, 1, "the rotation starts at the lowest node");
        // (`Held` names the answering node itself.)
        let outcome = if named == 6 {
            MutateOutcome::NotHolder { holder: 6 }
        } else {
            MutateOutcome::held(50)
        };
        let from = if named == 6 { 1 } else { 5 };
        answer(&mut s.r, from, *req, outcome);
        let mut next = None;
        for _ in 0..20 {
            s.r.advance(10);
            if let Some((to, _)) = settle_asks(&fire_due(&mut s.r)).first() {
                next = Some(*to);
                break;
            }
        }
        assert_eq!(next, Some(named), "the named node is not asked first");
    }
}

/// qsla K15 (passes on the parent): with peer-to-peer or forwarding off a
/// settle on the lease path sends no probe, and its second deadline takes no
/// final ask.
#[test]
fn qsla_k15_without_p2p_or_forwarding_nothing_is_probed() {
    for p2p in [false, true] {
        let mut s = settling(Policy::Client, Some(1));
        s.r.core.cfg.p2p = p2p;
        s.r.core.cfg.forwarding = !p2p;
        onto_the_lease_path(&mut s);
        let out = run_for(&mut s.r, 1_500);
        assert!(forwards(&out).is_empty(), "p2p {p2p}: {out:?}");
        let id = s.r.core.clients[&s.rid].deadline;
        let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
            panic!("no deadline timer");
        };
        let ahead = u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead");
        s.r.advance(ahead);
        let out = s.r.step(Event::Timer { id });
        assert!(forwards(&out).is_empty(), "p2p {p2p}: {out:?}");
        assert!(told_in_doubt(&out, s.rid), "p2p {p2p}: {out:?}");
    }
}

/// Run the clock on in 10 ms steps for `ms`, answering every settle ask
/// `Busy` when `busy` (so the probe is out of flight again); returns each ask
/// as `(ms since the call, node)`.
fn timed_asks(s: &mut Settling, out: Vec<Action>, ms: u64, busy: bool) -> Vec<(u64, NodeId)> {
    timed_asks_with(s, out, ms, |_, _| busy.then_some(MutateOutcome::Busy))
}

/// [`timed_asks`], each ask answered by `f(node, nth ask of it)` (none: not
/// answered).
fn timed_asks_with(
    s: &mut Settling,
    mut out: Vec<Action>,
    ms: u64,
    mut f: impl FnMut(NodeId, usize) -> Option<MutateOutcome>,
) -> Vec<(u64, NodeId)> {
    let mut seen: Vec<(u64, NodeId)> = Vec::new();
    let mut elapsed = 0;
    loop {
        for (to, req) in settle_asks(&out) {
            let nth = seen.iter().filter(|(_, n)| *n == to).count();
            seen.push((elapsed, to));
            if let Some(outcome) = f(to, nth) {
                answer(&mut s.r, to, req, outcome);
            }
        }
        if elapsed >= ms || !s.r.core.clients.contains_key(&s.rid) {
            return seen;
        }
        s.r.advance(10);
        elapsed += 10;
        out = fire_due(&mut s.r);
    }
}

fn gaps(seen: &[(u64, NodeId)]) -> Vec<u64> {
    seen.windows(2).map(|w| w[1].0 - w[0].0).collect()
}

/// Q-SETTLE-ASK-CAP (ADR-78): while the root is reachable the tick asks the
/// root only, one forward backoff apart, however long the settle has gone on
/// (it neither rotates to a peer nor backs off). Fails on the parent: the
/// second ask goes to a peer and the gaps grow.
#[test]
fn askcap_a_reachable_root_is_asked_every_backoff_and_only_it() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let out = fire_due(&mut s.r);
    let seen = timed_asks(&mut s, out, 6 * backoff, true);
    assert!(seen.len() >= 5, "too few asks: {seen:?}");
    assert!(seen.iter().all(|(_, to)| *to == 1), "rotated: {seen:?}");
    assert!(
        gaps(&seen).iter().all(|g| *g == backoff),
        "not one backoff apart: {seen:?}"
    );
}

/// Q-SETTLE-ASK-CAP: with the root out of reach the tick is as before: it
/// asks the reachable peer only, and backs off between asks.
#[test]
fn askcap_b_an_unreachable_root_keeps_the_rotation_and_the_backoff() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    s.r.step(Event::Peers {
        registry_complete: true,
        links: [(1, false), (3, true)]
            .into_iter()
            .map(|(node, connected)| crate::event::PeerLink {
                node,
                connected,
                last_seen: None,
                rtt_ms: Some(1),
                since: Some(WaitMs(0)),
            })
            .collect(),
        lapses: 0,
    });
    s.r.core.note_p2p_result(s.r.clk(), 1, false);
    s.r.advance(s.r.core.cfg.inbox_p2p_grace_ms + 1);
    assert!(!s.r.core.reaches(s.r.clk(), 1));
    assert!(s.r.core.reaches(s.r.clk(), 3));
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let out = fire_due(&mut s.r);
    let seen = timed_asks(&mut s, out, 8 * backoff, true);
    assert!(seen.len() >= 3, "too few asks: {seen:?}");
    assert!(seen.iter().all(|(_, to)| *to == 3), "{seen:?}");
    let g = gaps(&seen);
    assert_eq!(g[0], backoff, "{seen:?}");
    assert!(g[1] > g[0], "no backoff: {seen:?}");
}

/// Q-SETTLE-ASK-CAP: the in-flight guard holds with the root reachable: an
/// ask that is not answered stands in for the next ones for a forward
/// timeout.
#[test]
fn askcap_c_an_unanswered_root_ask_is_not_repeated_within_a_forward_timeout() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = fire_due(&mut s.r);
    let seen = timed_asks(&mut s, out, fwd + fwd / 2, false);
    assert!(!seen.is_empty(), "no ask");
    assert!(
        gaps(&seen).iter().all(|g| *g >= fwd),
        "asked again while in flight: {seen:?}"
    );
}

/// Q-SETTLE-ASK-CAP: a root that comes back after the tick had backed off
/// (no root reached) is asked a backoff apart again at once, not at the
/// grown delay.
#[test]
fn askcap_d_a_root_that_returns_resets_the_delay_to_a_backoff() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let links = |one_up: bool| Event::Peers {
        registry_complete: true,
        links: [(1, one_up), (3, true)]
            .into_iter()
            .map(|(node, connected)| crate::event::PeerLink {
                node,
                connected,
                last_seen: None,
                rtt_ms: Some(1),
                since: Some(WaitMs(0)),
            })
            .collect(),
        lapses: 0,
    };
    s.r.step(links(false));
    s.r.core.note_p2p_result(s.r.clk(), 1, false);
    s.r.advance(s.r.core.cfg.inbox_p2p_grace_ms + 1);
    assert!(!s.r.core.reaches(s.r.clk(), 1));
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let out = fire_due(&mut s.r);
    let away = timed_asks(&mut s, out, 8 * backoff, true);
    assert!(away.len() >= 3, "{away:?}");
    assert!(s.r.core.clients[&s.rid].ask_k >= 3);
    s.r.step(links(true));
    assert!(s.r.core.reaches(s.r.clk(), 1));
    let seen = timed_asks(&mut s, Vec::new(), 10 * backoff, true);
    let to_root: Vec<_> = seen.into_iter().filter(|(_, to)| *to == 1).collect();
    assert!(to_root.len() >= 4, "{to_root:?}");
    assert!(
        gaps(&to_root).iter().skip(1).all(|g| *g == backoff),
        "the delay stayed grown: {to_root:?}"
    );
}

fn carrier(node: NodeId) -> Carrier {
    Carrier {
        node,
        epoch: 1,
        expires_unix_ms: 0,
    }
}

fn add_peer(s: &mut Settling, node: NodeId) {
    let mut links: Vec<crate::event::PeerLink> =
        s.r.core.roster.links().values().cloned().collect();
    links.push(crate::event::PeerLink {
        node,
        connected: true,
        last_seen: None,
        rtt_ms: Some(1),
        since: Some(WaitMs(0)),
    });
    s.r.step(Event::Peers {
        registry_complete: true,
        links,
        lapses: 0,
    });
}

/// Q-SETTLE-ASK-CAP (review M1): a stale carrier that answers the tick
/// `NotHolder { 3 }` is not asked alone for ever: the next ask goes to the
/// node it named. Fails when root mode drops the hint.
#[test]
fn askcap_e_a_root_naming_another_node_sends_the_next_ask_there() {
    let mut s = settling(Policy::Client, Some(1));
    s.r.core.pr.carried = Some(carrier(1));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, 4 * 100, |to, nth| {
        Some(if to == 1 && nth == 0 {
            MutateOutcome::NotHolder { holder: 3 }
        } else {
            MutateOutcome::Busy
        })
    });
    assert_eq!(seen.first().map(|a| a.1), Some(1), "{seen:?}");
    assert_eq!(seen.get(1).map(|a| a.1), Some(3), "{seen:?}");
}

/// Review M2: two stale candidates (held-by and cached holder), both
/// answering `NotHolder { 0 }`, do not keep the tick between them: the
/// rotation reaches the roster's other peer, the root.
#[test]
fn askcap_f_two_stale_candidates_fall_to_the_rotation() {
    let mut s = settling(Policy::Client, Some(3));
    add_peer(&mut s, 4);
    s.r.core.clients.get_mut(&s.rid).expect("op").held_by = Some((4, 0));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, 6 * 100, |to, _| {
        Some(if to == 1 {
            MutateOutcome::Busy
        } else {
            MutateOutcome::NotHolder { holder: 0 }
        })
    });
    assert!(
        seen.iter().any(|(_, to)| *to == 1),
        "the root was never asked: {seen:?}"
    );
}

/// Review S1: the carrier is not denied for its `NotHolder { 0 }` inside a
/// forward timeout: a mid-takeover carrier is asked again a backoff later.
#[test]
fn askcap_g_a_carrier_answering_not_holder_zero_is_asked_again_in_a_backoff() {
    let mut s = settling(Policy::Client, Some(3));
    s.r.core.pr.carried = Some(carrier(1));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, 4 * 100, |_, _| {
        Some(MutateOutcome::NotHolder { holder: 0 })
    });
    assert!(seen.len() >= 4, "{seen:?}");
    assert!(seen.iter().all(|(_, to)| *to == 1), "{seen:?}");
    assert!(gaps(&seen).iter().all(|g| *g <= 100), "{seen:?}");
}

/// Review S8: a denied candidate is not asked while another is reached,
/// and is again after a forward timeout.
#[test]
fn askcap_h_a_denial_lasts_a_forward_timeout() {
    let mut s = settling(Policy::Client, Some(3));
    s.r.core.clients.get_mut(&s.rid).expect("op").held_by = Some((1, 0));
    onto_the_lease_path(&mut s);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, fwd + 300, |to, nth| {
        Some(if to == 1 && nth == 0 {
            MutateOutcome::NotHolder { holder: 0 }
        } else {
            MutateOutcome::Busy
        })
    });
    assert_eq!(seen.first(), Some(&(0, 1)), "{seen:?}");
    assert!(
        seen.iter()
            .filter(|(t, _)| *t > 0 && *t < fwd)
            .all(|(_, to)| *to == 3),
        "the denied node was asked inside its denial: {seen:?}"
    );
    assert!(seen.iter().any(|(t, to)| *t >= fwd && *to == 1), "{seen:?}");
}

/// Review S2: only a settle's own routed-0 ask records a denial: a plain
/// op's `NotHolder { 0 }` does not.
#[test]
fn askcap_i_a_plain_forwards_not_holder_zero_is_no_denial() {
    let (_holder, mut r) = pair();
    let rid = r.rid(1);
    let op = r.create("x");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let ask = forwards(&out)[0];
    answer(&mut r, ask.0, ask.1, MutateOutcome::NotHolder { holder: 0 });
    assert!(!r.core.clients[&rid].settle);
    assert!(r.core.clients[&rid].not_root.is_empty());
}

/// Review S4: a probe in flight to a node that is no longer the root does not
/// hold the root's ask back for a forward timeout.
#[test]
fn askcap_j_an_in_flight_probe_to_another_node_is_superseded_by_the_root_ask() {
    let mut s = settling(Policy::Client, Some(3));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    assert_eq!(settle_asks(&out).first().map(|a| a.0), Some(3), "{out:?}");
    s.r.core.lease.cached_holder = Some(1);
    let seen = timed_asks(&mut s, Vec::new(), 3 * 100, false);
    assert_eq!(seen.first().map(|a| a.1), Some(1), "{seen:?}");
}

/// Review S7: the final ask goes to the reachable root, not to the
/// rotation's next node.
#[test]
fn askcap_k_the_final_ask_goes_to_the_root() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    s.r.core
        .clients
        .get_mut(&s.rid)
        .expect("op")
        .settle_asked
        .push(1);
    let id = s.r.core.clients[&s.rid].deadline;
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no deadline timer");
    };
    s.r.advance(u64::try_from(at.0 - s.r.clk().wait.0).expect("ahead"));
    let out = s.r.step(Event::Timer { id });
    let asks = settle_asks(&out);
    assert_eq!(asks.len(), 1, "{out:?}");
    assert_eq!(asks[0].0, 1, "{out:?}");
}

/// Review S6: the root's cadence is spread by rid: a quarter of a backoff at
/// most is taken off.
#[test]
fn askcap_l_the_root_cadence_is_spread_by_rid() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    fire_due(&mut s.r);
    let c = &s.r.core.clients[&s.rid];
    let last = c.last_settle_ask.expect("a tick ran");
    let Some(TimerAt::Wait(due)) = c.ask_timer.and_then(|t| s.r.core.timer_at(t)) else {
        panic!("no tick armed");
    };
    let seq = s.rid.seq;
    assert!(
        !seq.is_multiple_of(backoff / 4 + 1),
        "the rid has no spread"
    );
    let want = backoff - seq % (backoff / 4 + 1);
    assert_eq!(due.0 - last.0, i64::try_from(want).expect("ms"));
}

/// Review MUST-1, case A: a carrier that is no root and answers `NotHolder
/// { 0 }` for longer than a forward timeout is denied: the rotation reaches
/// the real root, a peer of the roster, before the deadline. Fails when the
/// carrier is exempt for ever (it alone is asked until the deadline).
#[test]
fn askcap_m_a_stale_carrier_answering_not_holder_zero_does_not_pin_the_tick() {
    let mut s = settling(Policy::Client, None);
    s.r.core.pr.carried = Some(carrier(1));
    onto_the_lease_path(&mut s);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, fwd + 600, |to, _| {
        Some(if to == 1 {
            MutateOutcome::NotHolder { holder: 0 }
        } else {
            MutateOutcome::Busy
        })
    });
    assert!(
        seen.iter()
            .take_while(|(t, _)| *t < fwd)
            .all(|(_, to)| *to == 1)
            && seen.len() >= 3,
        "the carrier is asked, a takeover's answer being as this: {seen:?}"
    );
    assert!(
        seen.iter().any(|(_, to)| *to == 3),
        "the root was never asked: {seen:?}"
    );
}

/// Review MUST-1, case B: a carrier that names another node is denied at
/// once: the named node is asked next, the carrier not alternating with it
/// within a forward timeout.
#[test]
fn askcap_n_a_carrier_naming_another_node_is_not_asked_between_its_asks() {
    let mut s = settling(Policy::Client, None);
    s.r.core.pr.carried = Some(carrier(1));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, 4 * 100, |to, _| {
        Some(if to == 1 {
            MutateOutcome::NotHolder { holder: 3 }
        } else {
            MutateOutcome::Busy
        })
    });
    assert!(
        seen[0] == (0, 1) && seen[1].1 == 3 && seen[1].0 <= 100,
        "{seen:?}"
    );
    assert!(seen.len() >= 3, "{seen:?}");
    assert!(
        seen.iter().filter(|(_, to)| *to == 1).count() <= 2,
        "the carrier alternates with the named node: {seen:?}"
    );
}

/// Review SHOULD-3: with both candidates denied the rotation runs, and each
/// is asked again once its denial ends, a forward timeout after its answer.
#[test]
fn askcap_o_a_denial_expiring_during_the_rotation_asks_the_node_again() {
    let mut s = settling(Policy::Client, Some(3));
    s.r.core.clients.get_mut(&s.rid).expect("op").held_by = Some((1, 0));
    onto_the_lease_path(&mut s);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let out = fire_due(&mut s.r);
    let seen = timed_asks_with(&mut s, out, fwd + 400, |_, _| {
        Some(MutateOutcome::NotHolder { holder: 0 })
    });
    for node in [1, 3] {
        assert!(
            seen.iter().any(|(t, to)| *to == node && *t >= fwd),
            "node {node} not asked after its denial: {seen:?}"
        );
    }
    assert!(
        gaps(&seen).iter().all(|g| *g <= fwd),
        "the ticks stopped: {seen:?}"
    );
}

/// Review SHOULD-3: only a generation-0 routed-0 miss of the settle's own
/// forward is a denial: a delegate's (a generation on the reply) is not.
#[test]
fn askcap_p_a_generation_miss_on_the_settles_forward_is_no_denial() {
    for (gen, denied) in [(0, true), (1, false)] {
        let s = settling(Policy::Client, Some(1));
        let (mut r, rid) = (s.r, s.rid);
        let (to, req) = forwards(&s.start)[0];
        assert_eq!(to, 1, "{:?}", s.start);
        r.step(Event::Peer {
            from: to,
            msg: PeerMsg::MutateReply {
                req,
                outcome: MutateOutcome::NotHolder { holder: 0 },
                base: None,
                position: constellation_meta::Position::ZERO,
                gen,
                own_chunks: OwnChunks::None,
                own_rows: None,
                committed: false,
                non_stealable: false,
                stamp: None,
            },
        });
        assert_eq!(
            r.core.clients[&rid].not_root.iter().any(|e| e.node == 1),
            denied,
            "gen {gen}"
        );
    }
}

/// Review SHOULD-1: a probe to a reached node younger than a backoff is not
/// dropped for the root's ask: its answer is heard.
#[test]
fn askcap_q_a_young_probe_to_a_reached_node_is_not_superseded() {
    let mut s = settling(Policy::Client, Some(3));
    onto_the_lease_path(&mut s);
    let out = fire_due(&mut s.r);
    assert_eq!(settle_asks(&out).first().map(|a| a.0), Some(3), "{out:?}");
    let req = s.r.core.clients[&s.rid].probe.expect("a probe").0;
    // The root becomes known at once, and a tick comes before a backoff has
    // passed since the probe.
    s.r.core.lease.cached_holder = Some(1);
    s.r.advance(10);
    let mut out = Vec::new();
    let now = s.r.clk();
    s.r.core.on_settle_ask(now, s.rid, &s.r.meta, &mut out);
    assert!(settle_asks(&out).is_empty(), "{out:?}");
    assert_eq!(s.r.core.clients[&s.rid].probe.map(|p| p.0), Some(req));
}

/// Run on in 10 ms steps until the tick has just fired (`ask_k` moved, or a
/// settle ask went out, which a `Busy` then answers); false when it did not
/// within `ms`.
fn until_the_tick_fires(s: &mut Settling, ms: u64) -> bool {
    let k0 = s.r.core.clients[&s.rid].ask_k;
    for _ in 0..ms / 10 {
        s.r.advance(10);
        let out = fire_due(&mut s.r);
        for (to, req) in settle_asks(&out) {
            answer(&mut s.r, to, req, MutateOutcome::Busy);
        }
        if s.r.core.clients[&s.rid].ask_k != k0 || !settle_asks(&out).is_empty() {
            return true;
        }
    }
    false
}

/// Q-SETTLE-REARM (ADR-78): a tick armed at a grown delay while no root was
/// reached is re-armed when the epoch's carrier becomes a reachable root: the
/// root is asked within about a backoff, not at the grown delay (seed 512 of
/// `sticky-s4-root-restart+unsettled` at lr). Fails on the parent: the next
/// ask comes at the grown delay.
#[test]
fn rearm_a_a_carrier_that_becomes_the_root_is_asked_within_a_backoff() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    for _ in 0..4 {
        assert!(until_the_tick_fires(&mut s, 2 * fwd));
    }
    assert!(
        s.r.core.clients[&s.rid].ask_k >= 3,
        "the delay did not grow"
    );
    s.r.core.pr.carried = Some(carrier(3));
    // Any event runs the check: the daemon's next one.
    only_reaching(&mut s.r, &[3], false);
    let seen = timed_asks(&mut s, Vec::new(), 2 * backoff, true);
    assert!(!seen.is_empty(), "no ask within two backoffs");
    assert_eq!(seen[0].1, 3, "{seen:?}");
    assert!(seen[0].0 <= backoff + 10, "asked late: {seen:?}");
}

/// Q-SETTLE-REARM (ADR-78): the same for a held settle's tick, which
/// asks the root only: the cached holder becomes reached again (a `reaches`
/// flip) after the delay had grown, and it is asked within a backoff.
#[test]
fn rearm_b_a_held_settles_root_that_is_reached_again_is_asked_within_a_backoff() {
    let mut s = held_on_the_lease_path(Some(1));
    only_reaching(&mut s.r, &[], true);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    for _ in 0..3 {
        assert!(until_the_tick_fires(&mut s, 2 * fwd));
    }
    assert!(
        s.r.core.clients[&s.rid].ask_k >= 3,
        "the delay did not grow"
    );
    only_reaching(&mut s.r, &[1], false);
    let seen = timed_asks(&mut s, Vec::new(), 2 * backoff, true);
    assert!(!seen.is_empty(), "no ask within two backoffs");
    assert_eq!(seen[0].1, 1, "{seen:?}");
    assert!(seen[0].0 <= backoff + 10, "asked late: {seen:?}");
}

/// Q-SETTLE-REARM: the re-armed tick keeps the in-flight guard: the root's
/// ask, unanswered, stands in for the next ones for a forward timeout.
#[test]
fn rearm_c_the_rearmed_tick_keeps_the_in_flight_guard() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    for _ in 0..4 {
        assert!(until_the_tick_fires(&mut s, 2 * fwd));
    }
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    let out = run_for(&mut s.r, 2 * backoff);
    assert_eq!(settle_asks(&out).len(), 1, "{out:?}");
    let out = run_for(&mut s.r, fwd / 2);
    assert!(settle_asks(&out).is_empty(), "{out:?}");
}

/// Q-SETTLE-REARM: a tick that is due within a forward backoff is left alone
/// when a root becomes reachable (it meets the root's window as it is): its
/// timer and `ask_k` stay. Fails when every grown tick is re-armed.
#[test]
fn rearm_d_a_tick_due_within_a_backoff_is_left_alone() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    for _ in 0..3 {
        assert!(until_the_tick_fires(&mut s, 2 * fwd));
    }
    let remaining = |s: &Settling| {
        let id = s.r.core.clients[&s.rid].ask_timer.expect("an armed tick");
        let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
            panic!("no tick timer");
        };
        at.since(s.r.clk().wait)
    };
    let b = i64::try_from(backoff).expect("small");
    assert!(remaining(&s) > b, "the delay did not grow past a backoff");
    while remaining(&s) > b - 20 {
        s.r.advance(10);
    }
    let left = remaining(&s);
    assert!(left > 0 && left <= b, "{left}");
    let before = (
        s.r.core.clients[&s.rid].ask_timer,
        s.r.core.clients[&s.rid].ask_k,
    );
    assert!(before.1 >= 2);
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    let after = (
        s.r.core.clients[&s.rid].ask_timer,
        s.r.core.clients[&s.rid].ask_k,
    );
    assert_eq!(before, after, "a tick due within a backoff was re-armed");
}

/// Q-SETTLE-REARM: the check after every event does not take an outage mark
/// off (`reaches` does when the link is up again, and the check ran it for
/// every event of every node). Fails when the check calls `reaches`.
#[test]
fn rearm_e_the_check_leaves_the_outage_marks_alone() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let at = s.r.clk();
    s.r.core.note_p2p_result(at, 3, false);
    assert!(s.r.core.has_outage_mark(3), "no outage mark to keep");
    s.r.core.pr.carried = Some(carrier(3));
    let now = s.r.clk();
    s.r.core.rearm_settle_asks(now, &mut Vec::new());
    assert!(
        s.r.core.has_outage_mark(3),
        "the check took the outage mark off"
    );
}

/// Put the op's tick back at a grown delay (as a root's absence leaves it).
fn regrow_the_tick(s: &mut Settling) {
    let rid = s.rid;
    let at = s.r.clk().wait.plus(400);
    let mut out = Vec::new();
    if let Some(t) =
        s.r.core
            .clients
            .get_mut(&rid)
            .and_then(|c| c.ask_timer.take())
    {
        s.r.core.cancel_timer(t, &mut out);
    }
    let timer =
        s.r.core
            .set_timer_wait(at, crate::core::Timer::SettleAsk(rid), &mut out);
    let c = s.r.core.clients.get_mut(&rid).expect("op");
    c.ask_timer = Some(timer);
    c.ask_k = 3;
}

/// Q-SETTLE-REARM: a root that flaps re-arms the ticks at most once per
/// forward timeout; after one it does again. Fails without the rate limit.
#[test]
fn rearm_f_a_flapping_root_re_arms_once_per_forward_timeout() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    let timer_k = |s: &Settling| {
        let c = &s.r.core.clients[&s.rid];
        (c.ask_timer, c.ask_k)
    };
    regrow_the_tick(&mut s);
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    assert_eq!(timer_k(&s).1, 0, "the first root was not re-armed for");
    // The root goes and comes back within a forward timeout.
    s.r.core.pr.carried = None;
    only_reaching(&mut s.r, &[3], false);
    regrow_the_tick(&mut s);
    let grown = timer_k(&s);
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    assert_eq!(
        timer_k(&s),
        grown,
        "a flap within a forward timeout re-armed"
    );
    // After a forward timeout it does.
    s.r.core.pr.carried = None;
    only_reaching(&mut s.r, &[3], false);
    s.r.advance(fwd + 10);
    regrow_the_tick(&mut s);
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    assert_eq!(
        timer_k(&s).1,
        0,
        "a flap after a forward timeout did not re-arm"
    );
}

/// Q-SETTLE-REARM: the re-armed tick is due a backoff after its last ask less
/// the tick's own rid spread, and no sooner than the spread from now.
#[test]
fn rearm_g_the_rearmed_due_is_a_backoff_less_the_rid_spread() {
    let mut s = settling(Policy::Client, Some(1));
    onto_the_lease_path(&mut s);
    only_reaching(&mut s.r, &[3], true);
    let backoff = s.r.core.cfg.forward_backoff_ms.max(10);
    let fwd = s.r.core.cfg.forward_timeout_ms;
    for _ in 0..4 {
        assert!(until_the_tick_fires(&mut s, 2 * fwd));
    }
    s.r.core.pr.carried = Some(carrier(3));
    only_reaching(&mut s.r, &[3], false);
    let c = &s.r.core.clients[&s.rid];
    let spread = s.rid.seq % (backoff / 4 + 1);
    let last = c.last_settle_ask.expect("the tick has asked");
    let now = s.r.clk().wait;
    let expected = last.plus(backoff - spread).max(now.plus(spread));
    let id = c.ask_timer.expect("a re-armed tick");
    let Some(TimerAt::Wait(at)) = s.r.core.timer_at(id) else {
        panic!("no tick timer");
    };
    assert_eq!(at, expected);
}
