//! ackfix (ADR-87), the requester side and the continuation epoch of one.
//!
//! The requester waits for an op a holder or an epoch owner has not run
//! (`MutateOutcome::AwaitingArchive`) or has decided but cannot answer before
//! the archive (`HoldKind::Archive`), without a cap while it keeps hearing
//! that node (tests U12*, U5e); the root of a continuation epoch of one
//! member runs no op of another node and answers none from its own disk
//! (tests U5*, U6). A child of `tests`: it uses its `Harness`, the requester
//! of `echo_holes`, the designee of `route_fence_executor` and the fixtures
//! of `await_retry`.
//!
//! The tests are written against the fixed behaviour. Where one cannot run
//! the real path it says so.

use super::await_retry::{drain, exec_as, rid_of};
use super::echo_holes::requester;
use super::route_fence_executor::designee;
use super::*;
use crate::core::client::Phase;
use crate::replica::Replica;
use constellation_fs_core::Ino;
use constellation_meta::{GroupOn, HoldKind, Position, RowCommit};
use constellation_types::Code;
use std::collections::{BTreeMap, VecDeque};

// ---- a scripted requester ----

/// One request the requester sent, as the script sees it.
#[derive(Debug, Clone)]
struct Sent {
    /// Ms since the start, on the wait clock.
    at: u64,
    to: NodeId,
    routed_gen: u64,
}

/// What a node answers to a request: the outcome and the generation the
/// reply carries; `None`: no answer (a cut, a parked answer).
type Answer = Option<(MutateOutcome, u64)>;
type Script<'a> = &'a mut dyn FnMut(&Sent) -> Answer;

/// A requester's op driven against a scripted cluster: every timer fires at
/// its time, every request is answered by the script at once.
struct Sim {
    rid: Rid,
    start: u64,
    pending: BTreeMap<TimerId, u64>,
    queue: VecDeque<Vec<Action>>,
    sent: Vec<Sent>,
    /// What the application was told, and when (ms since the start).
    told: Option<(ClientReply, u64)>,
    /// Nodes whose requests fail as an outage (`PeerFailed`) instead of going
    /// unanswered: a node cut from this one.
    cut: Vec<NodeId>,
    /// Timers the core armed (every `SetTimer` it emitted).
    timers_set: u64,
}

fn answer_event(from: NodeId, req: OpId, outcome: MutateOutcome, gen: u64) -> Event {
    Event::Peer {
        from,
        msg: PeerMsg::MutateReply {
            req,
            outcome,
            base: None,
            position: Position::ZERO,
            gen,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
    }
}

fn create_in(h: &Harness, dir: Ino, name: &str) -> MutateOp {
    MutateOp::Create {
        parent: dir,
        name: name.into(),
        ino: h.meta.allocate_ino(dir).unwrap(),
        mode: 0o644,
        uid: 0,
        gid: 0,
    }
}

impl Sim {
    /// Submits `op` as the requester's op `seq`.
    fn submit(r: &mut Harness, op: MutateOp, seq: u64, policy: Policy) -> Sim {
        let rid = r.rid(seq);
        let start = r.now.0 as u64;
        let out = r.step(Event::Submit {
            policy,
            rid,
            op,
            tag: Default::default(),
        });
        let mut sim = Sim {
            rid,
            start,
            pending: BTreeMap::new(),
            queue: VecDeque::new(),
            sent: Vec::new(),
            told: None,
            cut: Vec::new(),
            timers_set: 0,
        };
        sim.queue.push_back(out);
        sim
    }

    fn elapsed(&self, r: &Harness) -> u64 {
        (r.now.0 as u64).saturating_sub(self.start)
    }

    /// Hands the actions of a step the test took itself to the driver.
    fn feed(&mut self, out: Vec<Action>) {
        self.queue.push_back(out);
    }

    /// Runs until the application is told or `until` ms have passed since
    /// the start (the clock is then at `until`).
    fn run(&mut self, r: &mut Harness, until: u64, script: Script<'_>) {
        for _ in 0..200_000 {
            while let Some(out) = self.queue.pop_front() {
                for a in &out {
                    match a {
                        Action::SetTimer { id, after_ms, .. } => {
                            self.timers_set += 1;
                            self.pending.insert(*id, r.now.0 as u64 + after_ms);
                        }
                        Action::CancelTimer { id } => {
                            self.pending.remove(id);
                        }
                        Action::Reply { rid, reply, .. } if *rid == self.rid => {
                            let at = self.elapsed(r);
                            self.told.get_or_insert((reply.clone(), at));
                        }
                        _ => {}
                    }
                }
                for (to, m) in sends(&out) {
                    let PeerMsg::MutateRequest {
                        req,
                        routed_gen,
                        rid,
                        ..
                    } = m
                    else {
                        continue;
                    };
                    if *rid != self.rid {
                        continue;
                    }
                    let sent = Sent {
                        at: self.elapsed(r),
                        to,
                        routed_gen: *routed_gen,
                    };
                    self.sent.push(sent.clone());
                    if let Some((outcome, gen)) = script(&sent) {
                        self.queue
                            .push_back(r.step(answer_event(to, *req, outcome, gen)));
                    } else if self.cut.contains(&to) {
                        self.queue.push_back(r.step(Event::PeerFailed {
                            req: *req,
                            to,
                            outage: true,
                        }));
                    }
                }
            }
            if self.told.is_some() {
                return;
            }
            let Some((&id, &due)) = self.pending.iter().min_by_key(|(_, due)| **due) else {
                return;
            };
            let now = r.now.0 as u64;
            if due.saturating_sub(self.start) > until {
                r.advance((self.start + until).saturating_sub(now));
                return;
            }
            self.pending.remove(&id);
            r.advance(due.saturating_sub(now));
            self.queue.push_back(r.step(Event::Timer { id }));
        }
        panic!("the driver did not settle in 200,000 rounds");
    }

    /// The requests sent since index `from`, as `(node, routed generation)`.
    fn targets_since(&self, from: usize) -> Vec<(NodeId, u64)> {
        self.sent[from..]
            .iter()
            .map(|s| (s.to, s.routed_gen))
            .collect()
    }

    fn op<'a>(&self, r: &'a Harness) -> &'a crate::core::client::ClientOp {
        r.core
            .clients
            .get(&self.rid)
            .unwrap_or_else(|| panic!("the op ended: {:?}", self.told))
    }
}

/// The requester (node 2) whose table names node 3 the sticky holder of
/// `/d1` (generation 7); the lease holder it has cached is node 1.
fn world() -> (Harness, Ino) {
    let (h, d1) = designee();
    drop(h);
    (requester(d1), d1)
}

/// A requester (node 2) that knows no delegation: its links to nodes 1 and 3
/// are as the directory has them (never talked to: reachable), the lease
/// holder it has cached is node 1.
fn plain_requester() -> Harness {
    let mut r = Harness::new(2);
    r.core.cfg.delegation = true;
    r.core.cfg.p2p = true;
    r.core.lease.cached_holder = Some(1);
    r.step(Event::Peers {
        registry_complete: true,
        links: [1, 3]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: false,
                last_seen: None,
                rtt_ms: None,
                since: None,
            })
            .collect(),
        lapses: 0,
    });
    r
}

fn awaiting(r: &Harness, gen: u64) -> MutateOutcome {
    MutateOutcome::AwaitingArchive {
        gen,
        retry_ms: r.core.cfg.delegation_stream_tick_ms.max(10),
    }
}

fn unreachable_root(retry_ms: u64) -> MutateOutcome {
    MutateOutcome::HolderUnreachable { gen: 7, retry_ms }
}

fn final_outcome() -> MutateOutcome {
    MutateOutcome::Errno(Code::Exists)
}

fn archive_held(retry_ms: u64) -> MutateOutcome {
    MutateOutcome::Held {
        retry_ms,
        outwait_ms: None,
        lost_chunk: false,
        releasing: false,
        yours: false,
        kind: HoldKind::Archive,
    }
}

/// The client deadline (the end of a settle), the settle window and the
/// settle cap's span; the op's own attempts end a window before the deadline.
fn windows(r: &Harness) -> (u64, u64, u64) {
    let t = r.core.dl_t();
    (t.client_deadline, t.settle_window, t.settle_cap_span)
}

fn deadline_at(r: &Harness, rid: Rid) -> i64 {
    let id = r.core.clients[&rid].deadline;
    match r.core.timer_at(id) {
        Some(TimerAt::Wait(at)) => at.0,
        other => panic!("no deadline timer: {other:?}"),
    }
}

fn is_in_doubt(told: &Option<(ClientReply, u64)>) -> bool {
    matches!(told, Some((ClientReply::InDoubt, _)))
}

/// The root (node 1) of a world whose first send it redirects to the holder:
/// `NotHolder { 3 }` with generation 7, then `after`.
fn redirect_first<'a>(
    mut after: impl FnMut(&Sent) -> Answer + 'a,
) -> impl FnMut(&Sent) -> Answer + 'a {
    let mut first = true;
    move |s: &Sent| {
        if s.to == 1 && std::mem::take(&mut first) {
            return Some((MutateOutcome::NotHolder { holder: 3 }, 7));
        }
        after(s)
    }
}

// ---- the requester: AwaitingArchive ----

/// U12 (M6, M6b): `AwaitingArchive` spends no attempt, closes the send,
/// moves every deadline to one settle window after it was heard (the first
/// deadline, past the settle cap, the S3-less deadline), and one silent
/// window later returns the op to today's path. Fails on main: an attempt
/// is spent, as for `Stale`.
#[test]
fn u12_awaiting_archive_spends_no_attempt_and_moves_every_deadline() {
    let (mut r, d1) = world();
    let (a, w, cap) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let quiet_at = std::cell::Cell::new(u64::MAX);
    let last_heard = std::cell::Cell::new(0);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 if s.at < quiet_at.get() => {
            last_heard.set(s.at);
            Some((hold.clone(), 7))
        }
        1 if s.at < quiet_at.get() => Some((unreachable_root(100), 0)),
        _ => None,
    });
    // The first send is counted (ADR-77); the answer closes it.
    sim.run(&mut r, 1_000, &mut script);
    let c = sim.op(&r);
    let aw = c
        .archive_wait
        .expect("no archive wait after AwaitingArchive");
    assert_eq!((aw.node, aw.gen, aw.decided), (3, 7, false));
    assert_eq!(c.attempts, 0, "an attempt was spent");
    assert_eq!(c.ns_open_sends, 0, "the send stayed open");
    assert_eq!(c.stale_bounces, 0);
    // Past the first deadline (the end of the op's own attempts, a window
    // before the client's): the op is not a settle, and its deadline was
    // moved to a window after the last answer.
    sim.run(&mut r, a - w + 1, &mut script);
    let c = sim.op(&r);
    assert!(!c.settle, "the first deadline settled the op");
    assert!(c.archive_wait.is_some(), "the wait ended at the deadline");
    // (Moved when it fired, to a window past what the holder had said by
    // then: its answers come every backoff.)
    let retry = i64::try_from(r.core.cfg.delegation_stream_tick_ms.max(10)).unwrap();
    assert!(
        deadline_at(&r, sim.rid) > i64::try_from(a).unwrap() - retry * 3,
        "the deadline was not moved to a window past the holder's answers"
    );
    // The S3-less deadline: this node's own S3 is stalled and no peer reaches
    // it either way; the early deadline fires for an op this old.
    r.core.cfg.s3_less_deadline_ms = 1_000;
    let out = r.step(Event::OwnS3 {
        stalled: true,
        peers_reach_s3: Some(true),
    });
    sim.feed(out);
    sim.run(&mut r, a - w + 2, &mut script);
    assert!(
        sim.told.is_none(),
        "the S3-less deadline ended the op: {:?}",
        sim.told
    );
    assert!(!sim.op(&r).settle, "the S3-less deadline settled the op");
    // Far past any settle cap: still waiting, no attempt spent.
    sim.run(&mut r, a + cap + 2 * w, &mut script);
    assert!(sim.told.is_none(), "told {:?}", sim.told);
    assert_eq!(sim.op(&r).attempts, 0);
    // The holder goes quiet: one silent window later the op is on today's
    // path, which ends it in doubt; not before.
    quiet_at.set(sim.elapsed(&r) + 1);
    let silent_from = last_heard.get().max(sim.elapsed(&r));
    sim.run(&mut r, silent_from + 6 * w, &mut script);
    let Some((ClientReply::InDoubt, at)) = sim.told.clone() else {
        panic!(
            "the op did not end in doubt after a silent holder: {:?}",
            sim.told
        );
    };
    assert!(
        at >= last_heard.get() + w,
        "told at {at}, the last answer at {}, window {w}",
        last_heard.get()
    );
}

/// U12a (M1 A, M24, M25b): the root is cached and cannot reach the holder
/// H. After `AwaitingArchive` from H the next send goes to H routed by its
/// generation, the one after to the root routed 0, and so on. The root's
/// `HolderUnreachable` leaves `held_by` and the wait alone; H's answer
/// refreshes it; no `EIO` across three settle windows. Fails on main: the
/// resend goes to the root.
#[test]
fn u12a_the_resend_alternates_between_the_holder_and_the_root() {
    let (mut r, d1) = world();
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 => Some((unreachable_root(100), 0)),
        _ => None,
    });
    sim.run(&mut r, 4_000, &mut script);
    // The op goes to the holder its table names first; every send after the
    // first alternates: H, the probe, H, the probe.
    let targets = sim.targets_since(0);
    assert!(targets.len() >= 8, "too few sends: {targets:?}");
    assert_eq!(targets[0], (3, 7), "{targets:?}");
    for (i, t) in targets[1..].iter().enumerate() {
        let want = if i % 2 == 0 { (3, 7) } else { (1, 0) };
        assert_eq!(*t, want, "send {}: {targets:?}", i + 1);
    }
    let c = sim.op(&r);
    assert!(
        c.held_by.is_none(),
        "the root's HolderUnreachable replaced held_by: {:?}",
        c.held_by
    );
    assert_eq!(c.attempts, 0);
    // The wait stays while H answers: three windows past the deadline.
    sim.run(&mut r, a + 3 * w, &mut script);
    assert!(
        sim.told.is_none(),
        "the op ended while a reachable holder kept answering: {:?}",
        sim.told
    );
    let aw = sim.op(&r).archive_wait.expect("the wait ended");
    assert_eq!(aw.node, 3, "the root's answer took the wait");
    let age = r.clk().wait.0 - aw.heard.0;
    assert!(
        age <= 1_000,
        "H's answers do not refresh the wait: {aw:?} ({age} ms old)"
    );
}

/// U12j (the sticky-holder-abandoned-s3less cell, seeds 335, 482, 1995): a
/// requester with no lease holder cached (a node that restarted without S3)
/// still alternates: the probe asks a reachable peer, never the lease read,
/// which would take the op out of the backoff and leave the node it waits
/// for unasked until the wait went stale. The op ends within a probe interval
/// of the abandon. Fails on main: the first probe is a lease read (an S3
/// request nobody answers here), the op sends nothing more, and it ends
/// only at its S3-less deadline, long after the abandon.
#[test]
fn u12j_a_probe_without_a_cached_lease_holder_asks_a_peer_not_s3() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let abandon_at = 3_000;
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 if s.at < abandon_at => Some((unreachable_root(100), 0)),
        1 => Some((final_outcome(), 0)),
        _ => None,
    });
    // The restarted requester has heard of the holder, and knows no lease
    // holder.
    sim.run(&mut r, 120, &mut script);
    assert!(
        sim.op(&r).archive_wait.is_some_and(|aw| aw.node == 3),
        "the wait did not start: {:?}",
        sim.op(&r).archive_wait
    );
    r.core.lease.cached_holder = None;
    let after = sim.sent.len();
    sim.run(&mut r, abandon_at + 5_000, &mut script);
    let targets = sim.targets_since(after);
    assert!(targets.len() >= 8, "too few sends: {targets:?}");
    let probes = sim.sent[after..]
        .iter()
        .filter(|s| s.to == 1 && s.routed_gen == 0 && s.at < abandon_at)
        .count();
    assert!(
        probes >= 4,
        "{probes} probes before the abandon: {targets:?}"
    );
    for pair in targets.windows(2) {
        assert!(
            pair[0] == (3, 7) || pair[1] == (3, 7),
            "two probes in a row: {targets:?}"
        );
    }
    let Some((ClientReply::Outcome(MutateOutcome::Errno(_)), at)) = sim.told.clone() else {
        panic!("the op did not end with the root's answer: {:?}", sim.told);
    };
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    assert!(
        (abandon_at..=abandon_at + 4 * retry).contains(&at),
        "ended at {at}, the abandon at {abandon_at}: more than one probe interval"
    );
}

/// U12k (spec 2.2.3, the O1 decision): the lease holder this requester has
/// cached is lost for good while the sticky holder keeps answering
/// `AwaitingArchive` (it cannot renew). The probe must not go to the dead
/// root for ever: once the root is unreachable the probe takes the lease
/// path, so the normal acquisition claims the expired lease. Fails on c1 and
/// c2: no lease path is ever taken (the sweep wedge of far-root-peer-lost
/// seeds 1399 and 1429).
#[test]
fn u12k_a_probe_to_an_unreachable_root_takes_the_lease_path() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        _ => None,
    });
    sim.run(&mut r, 120, &mut script);
    assert!(
        sim.op(&r).archive_wait.is_some_and(|aw| aw.node == 3),
        "the wait did not start: {:?}",
        sim.op(&r).archive_wait
    );
    let paths = r.core.stats.lease_path_taken;
    r.core.note_p2p_result(r.clk(), 1, false);
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    sim.run(&mut r, 120 + grace + 5_000, &mut script);
    assert!(
        r.core.stats.lease_path_taken > paths,
        "the probe to the unreachable root never took the lease path ({} resends, {} probes)",
        r.core.stats.archive_wait_resends,
        r.core.stats.archive_wait_probes
    );
}

/// U12n (sweep `sticky-holder-root-cut-requester-too`): after the probe took
/// the lease path and the acquisition failed (the root is cut off but alive),
/// the acquisition's retry asks the holder again: the op is never ended in
/// doubt over several settle windows while the holder answers. Fails on the
/// committed pair: the retry routes the op to the unreachable root's inbox, no
/// send reaches the holder, and the wait goes stale.
#[test]
fn u12n_a_failed_acquisition_beside_the_wait_goes_on_asking_the_holder() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        _ => None,
    });
    sim.run(&mut r, 120, &mut script);
    r.core.note_p2p_result(r.clk(), 1, false);
    let (_, w, _) = windows(&r);
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    let mut at = 120 + grace + 200;
    let until = 120 + grace + 4 * w;
    while at < until {
        sim.run(&mut r, at, &mut script);
        // Each acquisition the probe started fails (the root is alive).
        if r.core
            .clients
            .get(&sim.rid)
            .is_some_and(|c| matches!(c.phase, Phase::WaitingLease))
        {
            let now = r.clk();
            let mut out = Vec::new();
            r.core.on_acquire_finished(now, false, &r.meta, &mut out);
            sim.feed(out);
        }
        at += 100;
    }
    sim.run(&mut r, until, &mut script);
    assert!(
        sim.told.is_none(),
        "the op ended while the holder answered: {:?}",
        sim.told
    );
    let late = sim
        .sent
        .iter()
        .filter(|s| s.to == 3 && s.at + w > until)
        .count();
    assert!(
        late >= 2,
        "the holder was asked {late} times in the last window"
    );
}

/// U12m (N-2 amended, sweep seed 113): the node waited for answers `Held` of
/// kind `Plain` for every resend after one `AwaitingArchive` (it ran the op and
/// holds the answer): the wait is refreshed by it, so the op is not ended in
/// doubt over several settle windows while it answers. Fails on the committed
/// pair: the `Held` does not refresh the wait, which goes stale (an unsettled
/// `EIO` with the node alive).
#[test]
fn u12m_a_plain_held_from_the_node_waited_for_refreshes_the_wait() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let first = std::cell::Cell::new(true);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some(if first.replace(false) {
            (hold.clone(), 7)
        } else {
            (
                MutateOutcome::Held {
                    retry_ms: 400,
                    outwait_ms: None,
                    lost_chunk: false,
                    releasing: false,
                    yours: false,
                    kind: HoldKind::Plain,
                },
                7,
            )
        }),
        _ => None,
    });
    let (_, w, _) = windows(&r);
    sim.run(&mut r, 120 + 4 * w, &mut script);
    assert!(
        sim.told.is_none(),
        "the op ended while the node waited for answered Held: {:?}",
        sim.told
    );
    // (The wait itself is refreshed by each `Held`, not kept alive by another
    // hold: its last hearing is within one window of now.)
    let aw = sim.op(&r).archive_wait.expect("the wait stays");
    let age = r.clk().wait.since(aw.heard);
    assert!(
        age >= 0 && (age as u64) < w,
        "the wait was last refreshed {age} ms ago (window {w} ms)"
    );
}

/// U12o (spec 3.1 amended, sweep seed 160): a late `AwaitingArchive` or `Held`
/// (of any kind) from the node waited for, answering a settle forward that
/// timed out, is not adopted but revives the archive wait, which had gone stale
/// and is kept stale (not cleared). One rule with the in-time answer: a `Held`
/// of any kind refreshes the wait, for a settle as for any op. Approximation,
/// stated:
/// the late request is built by hand (`settle` set, a `LateReq` pushed,
/// `by_req` mapped) instead of through a forward that timed out. Fails on the
/// committed pair: the late answer is dropped without touching the wait.
#[test]
fn u12o_a_late_awaiting_archive_to_a_timed_out_settle_forward_revives_the_wait() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        _ => None,
    });
    sim.run(&mut r, 200, &mut script);
    let rid = sim.rid;
    let (_, w, _) = windows(&r);
    let before = sim.op(&r).archive_wait.expect("the wait started").heard;
    // The op is now a settle whose forward to node 3 timed out, and the wait
    // has gone stale (a settle window with no answer).
    let late = OpId(9_999);
    {
        let c = r.core.clients.get_mut(&rid).expect("op");
        c.settle = true;
        c.late_reqs
            .push(crate::core::client::LateReq { req: late, to: 3 });
    }
    r.core.by_req.insert(late, rid);
    r.advance(w + 500);
    let stale = sim.op(&r).archive_wait.expect("a stale wait is kept");
    assert!(
        r.clk().wait >= stale.heard.plus(w),
        "the wait is not stale yet: {stale:?}"
    );
    r.step(answer_event(3, late, hold.clone(), 7));
    let after = sim.op(&r).archive_wait.expect("the wait stays").heard;
    assert!(
        after > before && r.clk().wait < after.plus(w),
        "the wait was not revived: {before:?} -> {after:?}"
    );
}

fn plain_held(retry_ms: u64) -> MutateOutcome {
    MutateOutcome::Held {
        retry_ms,
        outwait_ms: None,
        lost_chunk: false,
        releasing: false,
        yours: false,
        kind: HoldKind::Plain,
    }
}

/// An op whose wait for node 3 (generation 7) went stale while node 3 was
/// down: it stayed silent for a settle window and a half (and, for the
/// requester node 2, the root it has cached was cut off). `root` makes the op
/// the root's own (node 1), else it is node 2's. Returns the world, its
/// driver, and the clock at the stale moment.
fn stale_wait_world_of(root: bool) -> (Harness, Sim, u64) {
    let (mut r, d1) = if root { root_world() } else { world() };
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let (_, w, _) = windows(&r);
    let down_until = 120 + w + w / 2;
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 if s.at < 120 => Some((hold.clone(), 7)),
        _ => None,
    });
    let mut root_script = |s: &Sent| (s.to == 3 && s.at < 120).then(|| (hold.clone(), 7));
    let script: Script<'_> = if root { &mut root_script } else { &mut script };
    sim.run(&mut r, 120, &mut *script);
    assert!(
        sim.op(&r).archive_wait.is_some_and(|aw| aw.node == 3),
        "the wait did not start: {:?}",
        sim.op(&r).archive_wait
    );
    if !root {
        r.core.note_p2p_result(r.clk(), 1, false);
    }
    sim.run(&mut r, down_until, script);
    assert!(sim.told.is_none(), "ended while silent: {:?}", sim.told);
    let aw = sim.op(&r).archive_wait.expect("a stale wait is kept");
    assert!(
        r.clk().wait >= aw.heard.plus(w),
        "the wait is not stale: {aw:?}"
    );
    (r, sim, down_until)
}

fn stale_wait_world() -> (Harness, Sim, u64) {
    stale_wait_world_of(false)
}

/// U12r (sweep seed 1671, `sticky-holder-root-cut-requester-too`): the node
/// waited for crashed and came back; its wait had gone stale. Its open,
/// current `Held` revives the wait, so the op asks it again (a non-root
/// requester by `archive_resend`), not only the cached root that is cut off,
/// and is not ended in doubt while it answers. Fails on main: the stale wait
/// is not refreshed by the `Held`, the backoff prefers the cached root and
/// asks the node only once more, near the deadline.
#[test]
fn u12r_a_held_from_the_node_of_a_stale_wait_revives_it() {
    let (mut r, mut sim, back) = stale_wait_world();
    let (_, w, _) = windows(&r);
    let mut script = |s: &Sent| match s.to {
        3 => Some((plain_held(400), 7)),
        _ => None,
    };
    let after = sim.sent.len();
    let stale_heard = sim.op(&r).archive_wait.expect("stale wait").heard;
    sim.run(&mut r, back + 3 * w, &mut script);
    assert!(
        sim.told.is_none(),
        "the op ended while the node waited for answered Held: {:?}",
        sim.told
    );
    let asked = sim.sent[after..].iter().filter(|s| s.to == 3).count();
    assert!(asked >= 4, "the node was asked {asked} times in 3 windows");
    let aw = sim.op(&r).archive_wait.expect("the wait stays");
    assert!(aw.heard > stale_heard, "not revived: {aw:?}");
}

/// U12r for the root's own op: the re-ask is `root_archive_resend`, routed by
/// the wait's generation. The `Held` answers an open send set up by hand
/// (approximation, stated: `open_send`; the root sends nothing to a node whose
/// wait is stale, so no timer-driven send exists to answer).
#[test]
fn u12r_root_a_held_from_the_node_of_a_stale_wait_revives_it() {
    let (mut r, mut sim, back) = stale_wait_world_of(true);
    let (_, w, _) = windows(&r);
    open_send(&mut r, &sim, OpId(9_100));
    let before = sim.op(&r).archive_wait.expect("stale wait").heard;
    let out = r.step(answer_event(3, OpId(9_100), plain_held(400), 7));
    sim.feed(out);
    let aw = sim.op(&r).archive_wait.expect("the wait stays");
    assert!(aw.heard > before, "not revived: {aw:?}");
    let mut script = |s: &Sent| (s.to == 3).then(|| (plain_held(400), 7));
    let after = sim.sent.len();
    sim.run(&mut r, back + w, &mut script);
    assert!(sim.told.is_none(), "ended: {:?}", sim.told);
    let asked: Vec<_> = sim.sent[after..].iter().filter(|s| s.to == 3).collect();
    assert!(asked.len() >= 2, "asked {} times", asked.len());
    assert!(asked.iter().all(|s| s.routed_gen == 7), "{asked:?}");
}

/// Opens a send of the stale-wait op to node 3 by hand (approximation,
/// stated: the phase and the request map are set, not driven by a timer).
fn open_send(r: &mut Harness, sim: &Sim, req: OpId) {
    r.core.by_req.insert(req, sim.rid);
    let c = r.core.clients.get_mut(&sim.rid).expect("op");
    c.phase = Phase::Forwarded { req, holder: 3 };
}

/// The stale wait of [`stale_wait_world`] after `node`'s `outcome` at `gen`
/// answered an open send: `Some(heard)` while the wait is kept, `None` once
/// dropped; with the `heard` it had before.
fn answer_stale(
    r: &mut Harness,
    sim: &Sim,
    (node, gen): (NodeId, u64),
    outcome: MutateOutcome,
) -> (WaitMs, Option<WaitMs>) {
    let before = sim.op(r).archive_wait.expect("stale wait").heard;
    open_send(r, sim, OpId(9_001));
    r.step(answer_event(node, OpId(9_001), outcome, gen));
    (before, sim.op(r).archive_wait.map(|a| a.heard))
}

/// U12s: a `Held` of another node than the wait's, or of another generation,
/// answering an open send, leaves a stale wait as it was. The control shows
/// the same answer from the wait's node and generation does revive it.
#[test]
fn u12s_a_held_from_another_node_or_generation_does_not_revive_a_stale_wait() {
    let (mut r, sim, _) = stale_wait_world();
    let (before, after) = answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert!(after > Some(before), "the control did not revive");
    for (from, gen) in [(1, 7), (3, 8), (3, 0)] {
        let (mut r, sim, _) = stale_wait_world();
        let (before, after) = answer_stale(&mut r, &sim, (from, gen), plain_held(400));
        assert_eq!(after, Some(before), "node {from} gen {gen} refreshed it");
    }
}

/// U12t: a `Held` that answers a request no longer open (not mapped: it was
/// answered already, or the op's send was superseded) refreshes nothing, and
/// nor does one that is mapped but is not the op's current send.
#[test]
fn u12t_a_held_for_a_closed_or_superseded_request_does_not_revive_a_stale_wait() {
    let (mut r, sim, _) = stale_wait_world();
    let before = sim.op(&r).archive_wait.expect("stale wait").heard;
    open_send(&mut r, &sim, OpId(9_002));
    r.step(answer_event(3, OpId(9_003), plain_held(400), 7));
    r.core.by_req.insert(OpId(9_004), sim.rid);
    r.step(answer_event(3, OpId(9_004), plain_held(400), 7));
    assert_eq!(
        sim.op(&r).archive_wait.map(|a| a.heard),
        Some(before),
        "a Held for a closed or superseded request refreshed the wait"
    );
}

/// U12u (review S1): a stale wait whose generation was voided meanwhile is not
/// revived by the node's `Held` (it may not know yet): it is dropped.
#[test]
fn u12u_a_held_for_a_voided_generation_drops_the_stale_wait() {
    let (mut r, sim, _) = stale_wait_world();
    Replica::void_stream(&r.meta, 7, 1);
    let (_, after) = answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert_eq!(after, None, "the wait of a voided generation was kept");
}

/// U12v (review S1): nor when a newer generation owns the op's keys.
#[test]
fn u12v_a_held_when_a_newer_generation_owns_the_keys_drops_the_stale_wait() {
    let (mut r, sim, _) = stale_wait_world();
    let MutateOp::Create { parent: d1, .. } = r.core.clients[&sim.rid].op else {
        panic!("not a create");
    };
    let records = vec![LogRecord::delegate_one(
        4,
        8,
        d1,
        constellation_meta::SubtreeKind::Sticky,
    )];
    Replica::install_streamed(&r.meta, 1, 1, 3, 4, &records, true, (0, 0)).unwrap();
    let (_, after) = answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert_eq!(after, None, "the wait of an ended generation was kept");
}

/// U12w (review S2): a `NotHolder` or `Fenced` from the node of a stale wait
/// drops it, as it drops a fresh one.
#[test]
fn u12w_a_not_holder_from_the_node_of_a_stale_wait_drops_it() {
    for outcome in [
        MutateOutcome::NotHolder { holder: 1 },
        MutateOutcome::Fenced { gen: 7 },
    ] {
        let (mut r, sim, _) = stale_wait_world();
        let (_, after) = answer_stale(&mut r, &sim, (3, 7), outcome.clone());
        assert_eq!(after, None, "{outcome:?} kept the wait");
    }
}

/// U12x (review S3): a decided wait (generation 0: nothing re-asks it) and a
/// wait of the root's own epoch hold are not revived by a generation 0 `Held`.
#[test]
fn u12x_a_generation_zero_or_decided_stale_wait_is_not_revived() {
    for decided in [true, false] {
        let (mut r, sim, _) = stale_wait_world();
        let c = r.core.clients.get_mut(&sim.rid).expect("op");
        let aw = c.archive_wait.as_mut().expect("wait");
        aw.gen = 0;
        aw.decided = decided;
        let (before, after) = answer_stale(&mut r, &sim, (3, 0), plain_held(400));
        assert_eq!(after, Some(before), "decided {decided}: revived");
    }
}

/// U12y (review S4): a wait first heard more than a settle cap span ago is not
/// revived, so a node that comes and goes cannot hold the op for ever; one
/// heard within it is.
#[test]
fn u12y_a_stale_wait_is_revived_only_within_the_cap_span_of_its_first_hearing() {
    let (mut r, sim, _) = stale_wait_world();
    let (_, _, cap) = windows(&r);
    let now = r.clk().wait;
    let c = r.core.clients.get_mut(&sim.rid).expect("op");
    let aw = c.archive_wait.as_mut().expect("wait");
    aw.since = WaitMs(now.0 - i64::try_from(cap).expect("cap") - 1);
    let (before, after) = answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert_eq!(after, Some(before), "revived past the cap span");
    let (mut r, sim, _) = stale_wait_world();
    let (_, _, cap) = windows(&r);
    let now = r.clk().wait;
    let c = r.core.clients.get_mut(&sim.rid).expect("op");
    c.archive_wait.as_mut().expect("wait").since =
        WaitMs(now.0 - i64::try_from(cap).expect("cap") + 1);
    let (before, after) = answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert!(after > Some(before), "not revived within the cap span");
}

/// U12z (review S6): a revive does not reset the sends count the resend cap
/// reads.
#[test]
fn u12z_a_revive_keeps_the_sends_count() {
    let (mut r, sim, _) = stale_wait_world();
    r.core
        .clients
        .get_mut(&sim.rid)
        .and_then(|c| c.archive_wait.as_mut())
        .expect("wait")
        .sends = 11;
    answer_stale(&mut r, &sim, (3, 7), plain_held(400));
    assert_eq!(sim.op(&r).archive_wait.expect("wait").sends, 11);
}

/// U12q (review MUST-1): an op with a fresh archive wait, behind one of its
/// own node's stranded replays, is not forwarded by the acquisition's retry:
/// the lost-deps hold comes first, as in `on_forward_backoff` (a later write
/// must not overtake the node's own replays). Fails on the commit that puts
/// the resend before the hold (Mn8).
#[test]
fn u12q_an_acquisition_retry_does_not_resend_ahead_of_an_own_replay() {
    let _lone = constellation_meta::PendingClass::set(constellation_meta::RowCommit::LONE);
    let (mut h, [(_ry, _y), (rx, x)]) = super::deposed_with_stranded_rows(["y", "x"]);
    let out = super::resubmit_in_doubt(&mut h, rx, &x);
    assert!(
        !super::forwards_of(&out, rx),
        "held, not forwarded: {out:?}"
    );
    {
        let now = h.clk().wait;
        let c = h.core.clients.get_mut(&rx).expect("op");
        c.archive_wait = Some(crate::core::client::ArchiveWait {
            node: 2,
            gen: 7,
            heard: now,
            since: now,
            decided: false,
            sends: 0,
        });
        c.phase = Phase::AcquireRetry;
    }
    let mut out = Vec::new();
    h.core.on_acquire_retry(h.clk(), rx, &h.meta, &mut out);
    assert!(
        !super::forwards_of(&out, rx),
        "the retry forwarded the op ahead of the replay: {out:?}"
    );
}

/// U12b (M1 B, M25): the root answers `NotHolder { H }` again and again
/// during the wait (a slow failover: H is unrenewed): none of them counts
/// against `redirected`, and no lease path is taken. Fails on main: the lease
/// path after two.
#[test]
fn u12b_a_not_holder_from_the_root_during_the_wait_is_not_a_redirect() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let root_answers = std::cell::Cell::new(0u32);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 => {
            root_answers.set(root_answers.get() + 1);
            Some((MutateOutcome::NotHolder { holder: 3 }, 7))
        }
        _ => None,
    });
    sim.run(&mut r, 1_000, &mut script);
    let redirected = sim.op(&r).redirected;
    let paths = r.core.stats.lease_path_taken;
    root_answers.set(0);
    sim.run(&mut r, 6_000, &mut script);
    assert!(
        root_answers.get() >= 5,
        "the root was probed only {} times",
        root_answers.get()
    );
    let c = sim.op(&r);
    assert_eq!(c.redirected, redirected, "NotHolder counted as a redirect");
    assert_eq!(
        r.core.stats.lease_path_taken, paths,
        "the lease path was taken"
    );
    assert!(c.archive_wait.is_some_and(|aw| aw.node == 3));
    assert!(sim.told.is_none(), "told {:?}", sim.told);
}

/// U12c (i) (M1 C, M25c): H is cut from the root for good and the operator
/// abandons it with `--force`. The next probe gets the root's final answer
/// and the op ends within one probe interval of the abandon. Fails on main:
/// the op ended in doubt long before.
#[test]
fn u12c_i_a_probe_ends_the_wait_after_an_abandon() {
    let (mut r, d1) = world();
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let abandon_at = a + w + 1_000;
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 if s.at < abandon_at => Some((unreachable_root(100), 0)),
        1 => Some((final_outcome(), 0)),
        _ => None,
    });
    sim.run(&mut r, abandon_at + 5_000, &mut script);
    let Some((ClientReply::Outcome(MutateOutcome::Errno(_)), at)) = sim.told.clone() else {
        panic!("the op did not end with the root's answer: {:?}", sim.told);
    };
    assert!(at >= abandon_at, "ended at {at} before the abandon");
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    assert!(
        at <= abandon_at + 4 * retry,
        "ended at {at}, the abandon at {abandon_at}: more than one probe interval"
    );
}

/// U12c (i), an old table (`sticky-holder-abandoned-s3less` seed 1482, idle
/// release on): the requester's own S3 is down, so its table still lists
/// generation 7 while H answers for 8. The root is probed in turn all the same,
/// the wait stays H's while 8 is live, and the root's final answer after the
/// abandon ends the op within one probe interval. Fails on the parent: H alone
/// is asked, for as long as it answers.
#[test]
fn u12c_i_b_a_table_that_lists_an_older_generation_probes_the_root_too() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 8);
    let abandon_at = 3_000;
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 8)),
        1 if s.at < abandon_at => Some((
            MutateOutcome::HolderUnreachable {
                gen: 8,
                retry_ms: 100,
            },
            0,
        )),
        1 => Some((final_outcome(), 0)),
        _ => None,
    });
    sim.run(&mut r, abandon_at - 500, &mut script);
    assert!(sim.told.is_none(), "told {:?}", sim.told);
    let aw = sim.op(&r).archive_wait.expect("the wait");
    assert_eq!((aw.node, aw.gen), (3, 8), "the probe took the wait");
    let targets = sim.targets_since(0);
    assert!(targets.contains(&(3, 8)), "{targets:?}");
    assert!(
        targets.contains(&(1, 0)),
        "the root was not probed: {targets:?}"
    );
    sim.run(&mut r, abandon_at + 5_000, &mut script);
    let Some((ClientReply::Outcome(MutateOutcome::Errno(_)), at)) = sim.told.clone() else {
        panic!("the op did not end with the root's answer: {:?}", sim.told);
    };
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    assert!(at <= abandon_at + 4 * retry, "ended at {at}");
}

/// U12c (i), a stale lease holder: the cached one (node 1) is no root any
/// more, and names node 4 to the probe. The next probe goes there, and its
/// final answer after the abandon ends the op. The table lists nothing for
/// the keys.
#[test]
fn u12c_i_c_a_probe_to_a_stale_lease_holder_follows_the_one_it_names() {
    let mut r = plain_requester();
    r.step(Event::Peers {
        registry_complete: true,
        links: [1, 3, 4]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: false,
                last_seen: None,
                rtt_ms: None,
                since: None,
            })
            .collect(),
        lapses: 0,
    });
    let op = create_in(&r, ROOT_INO, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 => Some((MutateOutcome::NotHolder { holder: 4 }, 0)),
        4 if s.at < 3_000 => Some((unreachable_root(100), 0)),
        4 => Some((final_outcome(), 0)),
        _ => None,
    });
    sim.run(&mut r, 8_000, &mut script);
    let targets = sim.targets_since(0);
    assert!(targets.contains(&(4, 0)), "{targets:?}");
    assert!(
        matches!(sim.told, Some((ClientReply::Outcome(_), at)) if (3_000..4_000).contains(&at)),
        "told {:?}, {targets:?}",
        sim.told
    );
}

/// U12c (ii) (M25d): the root cannot be probed, but this node applies the
/// segment carrying `DelegateNodeEnded` of the generation: the wait clears
/// and the next send is routed afresh (to the root, routed 0), not to the
/// ended generation's holder. (The void is set as the apply does,
/// `Replica::void_stream`.) Fails on main: no wait to clear, the resend goes
/// to the root already, so the test also asserts the wait existed.
#[test]
fn u12c_ii_a_generation_the_table_shows_ended_clears_the_wait() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let ended = std::cell::Cell::new(false);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 if ended.get() => Some((final_outcome(), 0)),
        1 => Some((unreachable_root(100), 0)),
        _ => None,
    });
    // Until the next send would go to H (an even send count, in backoff).
    for t in (200..5_000).step_by(10) {
        sim.run(&mut r, t, &mut script);
        let c = sim.op(&r);
        if c.phase == Phase::Backoff && c.archive_wait.is_some_and(|aw| aw.sends % 2 == 0) {
            break;
        }
    }
    let c = sim.op(&r);
    assert!(
        c.archive_wait.is_some_and(|aw| aw.sends % 2 == 0),
        "no archive wait with an even send count"
    );
    Replica::void_stream(&r.meta, 7, 0);
    ended.set(true);
    let after = sim.sent.len();
    let until = sim.elapsed(&r) + 1_000;
    sim.run(&mut r, until, &mut script);
    let next = sim.targets_since(after);
    assert_eq!(next.first(), Some(&(1, 0)), "next sends: {next:?}");
    assert!(
        matches!(sim.told, Some((ClientReply::Outcome(_), _))),
        "told {:?}",
        sim.told
    );
}

/// U12c (iii): H learns of the abandon (its renewal is refused) and answers
/// `NotHolder`: the wait clears and the op goes where it is told.
#[test]
fn u12c_iii_a_not_holder_from_the_holder_itself_clears_the_wait() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let refused = std::cell::Cell::new(false);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 if refused.get() => Some((MutateOutcome::NotHolder { holder: 1 }, 0)),
        3 => Some((hold.clone(), 7)),
        1 if refused.get() => Some((final_outcome(), 0)),
        1 => Some((unreachable_root(100), 0)),
        _ => None,
    });
    sim.run(&mut r, 2_000, &mut script);
    assert!(
        sim.op(&r).archive_wait.is_some_and(|aw| aw.node == 3),
        "no wait on H before the refusal"
    );
    refused.set(true);
    sim.run(&mut r, 6_000, &mut script);
    assert!(
        matches!(
            sim.told,
            Some((ClientReply::Outcome(MutateOutcome::Errno(_)), _))
        ),
        "the op did not end with the root's answer: {:?}",
        sim.told
    );
}

/// U12d (M29): the reply of a request that is no longer the op's current
/// one is dropped; the reply of a settle's current request closes its send
/// and nothing else: its phase and timer are unchanged (a settle is exempt
/// from `AwaitingArchive`, a late one must not reset it). Fails on main: the
/// settle's phase is reset to a backoff.
#[test]
fn u12d_a_superseded_or_a_settles_awaiting_archive_changes_nothing() {
    let (mut r, d1) = world();
    let (a, w, _) = windows(&r);
    let first = a - w;
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    // H never answers: the op settles at the end of its own attempts.
    let mut script = redirect_first(|s: &Sent| match s.to {
        1 => Some((unreachable_root(1_000), 0)),
        _ => None,
    });
    sim.run(&mut r, first + 200, &mut script);
    let c = sim.op(&r);
    assert!(c.settle, "the op did not settle at its first deadline");
    // A request of the settle in flight: its phase names it.
    let mut guard = 0;
    while !matches!(sim.op(&r).phase, Phase::Forwarded { .. }) {
        guard += 1;
        assert!(guard < 200, "the settle never had a forward in flight");
        sim.run(&mut r, first + 200 + guard * 10, &mut script);
    }
    let Phase::Forwarded { req, holder } = sim.op(&r).phase else {
        unreachable!("checked above");
    };
    let timer = sim.op(&r).timer;
    assert!(timer.is_some(), "the settle's forward has no timer");
    let attempts = sim.op(&r).attempts;
    let out = r.step(answer_event(holder, req, awaiting(&r, 7), 7));
    assert!(sends(&out).is_empty(), "{out:?}");
    let c = sim.op(&r);
    assert_eq!(c.phase, Phase::Forwarded { req, holder }, "the phase moved");
    assert_eq!(c.timer, timer, "the timer moved");
    assert_eq!(c.attempts, attempts);
    assert!(c.archive_wait.is_none(), "a settle took a wait");
    // A reply to a request that was replaced: dropped as ever.
    let stale = OpId(req.0 + 9_999);
    let out = r.step(answer_event(holder, stale, awaiting(&r, 7), 7));
    assert!(sends(&out).is_empty(), "{out:?}");
    let c = sim.op(&r);
    assert_eq!(c.phase, Phase::Forwarded { req, holder });
    assert_eq!(c.timer, timer);
}

/// U12e (M30): a replay's op hearing `AwaitingArchive` clears
/// `replay.stuck_since`, as `Held` does, so `replay_lease_fallback_ms` does
/// not fire while the holder is alive. Fails on main: not cleared.
#[test]
fn u12e_a_replay_hearing_awaiting_archive_is_not_stuck() {
    let (_holder, mut requester) = pair();
    let rid = requester.rid(5);
    let ino = requester.meta.allocate_ino(ROOT_INO).unwrap();
    requester
        .meta
        .queue_replay(
            rid,
            &super::await_retry::create_in(ROOT_INO, "r", ino),
            &Default::default(),
        )
        .unwrap();
    let out = drain(&mut requester);
    let req = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { req, rid: r, .. } if *r == rid => Some(*req),
            _ => None,
        })
        .expect("the replay was forwarded");
    requester.core.replay.stuck_since = Some(WaitMs(1));
    let hold = awaiting(&requester, 0);
    requester.step(answer_event(1, req, hold, 0));
    assert!(
        requester.core.replay.stuck_since.is_none(),
        "a live holder's answer left the replay counted as stuck"
    );
    let c = requester.core.clients.get(&rid).expect("the replay runs");
    assert!(c.archive_wait.is_some(), "the replay took no wait");
    assert_eq!(c.attempts, 0);
}

/// U12f (guard): a best-effort op has no budget and is no application
/// write: `AwaitingArchive` is heard as `Stale { Expired }`, which ends it in
/// doubt at once.
#[test]
fn u12f_a_best_effort_op_hears_awaiting_archive_as_an_expiry() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::BestEffort);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        _ => None,
    });
    sim.run(&mut r, 2_000, &mut script);
    assert!(is_in_doubt(&sim.told), "told {:?}", sim.told);
    assert!(!r.core.clients.contains_key(&sim.rid));
}

/// U12h (S-1, M25e): `AwaitingArchive` from H for a generation the table
/// does not list yet (a fresh grant, this node's table lags): no evidence
/// that it ended, so the wait stays H's, and the void cut of the generation,
/// once applied, clears it. The root is probed in turn meanwhile: the table
/// may trail for good (this node's S3 down) and never show an abandon.
#[test]
fn u12h_a_table_that_lags_a_fresh_grant_is_no_evidence() {
    // The requester knows no delegation: node 3's generation 7 is news.
    let mut r = plain_requester();
    let op = create_in(&r, ROOT_INO, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let void = std::cell::Cell::new(false);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 if void.get() => Some((final_outcome(), 0)),
        1 => Some((unreachable_root(100), 0)),
        _ => None,
    });
    sim.run(&mut r, 1_500, &mut script);
    let after = sim.sent.len();
    sim.run(&mut r, 3_000, &mut script);
    assert!(sim.told.is_none(), "the op ended: {:?}", sim.told);
    let targets = sim.targets_since(after);
    assert!(targets.len() >= 6, "too few sends: {targets:?}");
    assert!(
        targets
            .chunks(2)
            .all(|t| t.contains(&(3, 7)) && (t.len() < 2 || t.contains(&(1, 0)))),
        "not the holder and the root in turn: {targets:?}"
    );
    assert!(sim.op(&r).archive_wait.is_some_and(|aw| aw.node == 3));
    // The log brings the end of the generation: positive evidence.
    Replica::void_stream(&r.meta, 7, 0);
    void.set(true);
    let after = sim.sent.len();
    sim.run(&mut r, 3_000 + 1_000, &mut script);
    let next = sim.targets_since(after);
    assert_eq!(next.first(), Some(&(1, 0)), "next sends: {next:?}");
    assert!(
        matches!(sim.told, Some((ClientReply::Outcome(_), _))),
        "told {:?}",
        sim.told
    );
}

/// U12i (S-2, M25f): two stale lease claimants name each other during the
/// wait: each `NotHolder` is backed off by the hold interval, never sent on
/// at once. Fails on main: immediate resends (the same instant).
#[test]
fn u12i_not_holder_ping_pong_during_the_wait_backs_off() {
    let (mut r, d1) = world();
    // The two claimants are nodes of the directory, linked and reachable.
    r.step(Event::Peers {
        registry_complete: true,
        links: [1, 3, 4]
            .into_iter()
            .map(|node| crate::event::PeerLink {
                node,
                connected: false,
                last_seen: None,
                rtt_ms: None,
                since: None,
            })
            .collect(),
        lapses: 0,
    });
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        1 => Some((MutateOutcome::NotHolder { holder: 4 }, 0)),
        4 => Some((MutateOutcome::NotHolder { holder: 1 }, 0)),
        _ => None,
    });
    sim.run(&mut r, 5_000, &mut script);
    assert!(sim.told.is_none(), "told {:?}", sim.told);
    assert!(
        sim.sent.iter().any(|s| s.to == 4),
        "the claimants never named each other: {:?}",
        sim.sent
    );
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    // (The first pair is the root's redirect, before the wait.)
    for pair in sim.sent[1..].windows(2) {
        assert!(
            pair[1].at >= pair[0].at + retry,
            "an immediate resend after an answer: {pair:?}"
        );
    }
}

/// N7: `ns_open_sends` counts every send routed by a generation that no
/// reply closed, and is not capped at 255: more than 255 lost replies leave
/// the true count. (Green on both commits: the widening is in plumbing 0.)
#[test]
fn n7_ns_open_sends_past_255_lost_replies_stays_above_zero() {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let rid = r.rid(1);
    r.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    let mut out = Vec::new();
    let now = r.clk();
    let before = r.core.clients[&rid].ns_open_sends;
    for _ in 0..300 {
        r.core.send_forward(now, rid, 3, 7, &r.meta, &mut out);
    }
    let counted = r.core.clients[&rid].ns_open_sends;
    assert_eq!(counted, before + 300, "the count was capped");
    // The reply to the latest one lowers it by one.
    let Phase::Forwarded { req, .. } = r.core.clients[&rid].phase else {
        panic!("no forward in flight");
    };
    r.step(answer_event(
        3,
        req,
        MutateOutcome::Stale {
            gen: 7,
            why: constellation_meta::StaleWhy::Expired,
        },
        7,
    ));
    assert_eq!(r.core.clients[&rid].ns_open_sends, counted - 1);
}

// ---- the requester: Held { Archive } ----

/// U5e (M19): the owner of a continuation epoch of one answers `Held
/// { Archive }` every retry for longer than the settle cap: the op stays
/// alive, a non-settle and a settle alike, with no `ns_open_sends` (a
/// generation 0 send is never counted). One silent window after the last
/// answer the op is on today's path. Fails on main: it ends at `settle_cap`.
#[test]
fn u5e_a_held_archive_outlasts_the_settle_cap() {
    for settle in [false, true] {
        let mut r = plain_requester();
        let (a, w, cap) = windows(&r);
        let op = create_in(&r, ROOT_INO, "f");
        let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
        let retry = r.core.cfg.recall_hold_ms.max(50);
        // A settle: the owner is silent past the first deadline, so the op
        // settles; then the hold starts.
        let hold_from = if settle { a - w + 300 } else { 0 };
        let end = a + cap + 3 * w;
        let last = std::cell::Cell::new(0);
        let mut script = |s: &Sent| -> Answer {
            (s.to == 1 && s.at >= hold_from && s.at < end).then(|| {
                last.set(s.at);
                (archive_held(retry), 0)
            })
        };
        sim.run(&mut r, end - 1_000, &mut script);
        assert!(
            sim.told.is_none(),
            "settle {settle}: ended at {:?} before the owner's hold did",
            sim.told
        );
        let c = sim.op(&r);
        assert_eq!(c.settle, settle, "settle {settle}");
        assert_eq!(c.ns_open_sends, 0);
        let aw = c.archive_wait.expect("no wait on a Held{Archive}");
        assert!(aw.decided, "the op ran there");
        assert_eq!((aw.node, aw.gen), (1, 0));
        // The owner goes silent: today's path, one window later.
        sim.run(&mut r, end + 6 * w, &mut script);
        let Some((ClientReply::InDoubt, at)) = sim.told.clone() else {
            panic!("settle {settle}: told {:?}", sim.told);
        };
        assert!(
            at >= last.get() + w,
            "settle {settle}: told at {at}, the last answer at {}, window {w}",
            last.get()
        );
    }
}

// ---- ack=local: the requester side of ADR-77 ----

/// U11a (M4a), `ack=local`: the root's own settle of an op a non-stealable
/// holder may have run goes to that holder (the call site of
/// `local_redirect_to_live_holder`), as under `ack=s3`. An execution, with no
/// inbox history, is not. Fails on main: nothing to ask.
#[test]
fn u11a_the_roots_settle_is_asked_of_the_live_holder_under_ack_local() {
    let (mut h, d1, gen) = sticky_root();
    peers(&mut h, Some(true));
    h.advance(5);
    assert!(!h.core.cfg.ack_s3);
    let keys = super::holder::keys_of_op_in(&create_in(&h, d1, "f"), &h.meta);
    let touched = super::holder::Fence {
        touched_gen: gen,
        ..Default::default()
    };
    let got = h.core.local_redirect_to_live_holder(
        h.clk(),
        Code::ReadOnly,
        touched,
        false,
        &keys,
        &h.meta,
    );
    assert_eq!(got, None, "an execution of no inbox history is held");
    let got = h.core.local_redirect_to_live_holder(
        h.clk(),
        Code::ReadOnly,
        touched,
        true,
        &keys,
        &h.meta,
    );
    assert_eq!(got, Some((3, gen)));
}

/// U11b (M4b), `ack=local`: the root's own op parked under the sticky
/// generation of a holder, its history unknown: once its settle runs the root
/// asks the live holder at every route and spends no attempt; the holder's
/// `Held` holds the op past its deadlines, and its outcome ends it, as under
/// `ack=s3` (`route_fence_root`'s test of the same name). Fails on main: told
/// `InDoubt` at the deadline.
#[test]
fn u11b_the_root_asks_its_live_holder_and_holds_on_its_held_under_ack_local() {
    let (mut h, d1, gen) = sticky_root();
    assert!(!h.core.cfg.ack_s3);
    peers(&mut h, Some(true));
    h.core.dw.set_until_for_tests(gen, WaitMs(i64::MAX / 4));
    let mut rig = super::echo_holes::Rig::start(&mut h, d1, 1, true);
    {
        let c = h.core.clients.get_mut(&rig.rid).expect("the op is parked");
        c.touched_gen = gen;
        c.ns_open_sends = 1;
    }
    let mut asks = 0;
    let mut holder = |at: u64| {
        asks += 1;
        Some(if at < 60_000 {
            (MutateOutcome::held(1_000), gen)
        } else {
            (MutateOutcome::Errno(Code::Exists), gen)
        })
    };
    for step in 1..=150u64 {
        h.hold(2, None);
        rig.run(&mut h, step * 4_000, &mut |_| None, &mut holder);
        if rig.told.is_some() {
            break;
        }
    }
    assert!(
        matches!(
            rig.told,
            Some((ClientReply::Outcome(MutateOutcome::Errno(_)), at)) if at >= 60_000
        ),
        "the application was told {:?}",
        rig.told
    );
    assert!(asks > 5, "the holder was asked {asks} times");
    assert_eq!(h.core.stats.unsettled_held_for_holder_commit, 1);
}

/// The requester's settle under way: its op ran at the holder H (node 3,
/// silent) as far as it can tell, and the root answers `HolderUnreachable`.
fn settling_requester() -> (Harness, Sim) {
    let (mut r, d1) = world();
    assert!(!r.core.cfg.ack_s3);
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let mut script = redirect_first(|s: &Sent| match s.to {
        1 => Some((unreachable_root(1_000), 0)),
        _ => None,
    });
    sim.run(&mut r, a - w + 1_500, &mut script);
    let c = sim.op(&r);
    assert!(c.settle, "the op did not settle");
    assert!(c.ns_open_sends > 0, "no send of the op ran at the holder");
    (r, sim)
}

/// The node named to the operator is the grant's holder, also when the last
/// answer came from the root, which does not reach that holder.
#[test]
fn the_folders_holder_is_named_by_the_grant_not_by_the_answer() {
    let (mut r, _sim) = settling_requester();
    let rid = r.rid(1);
    r.core.clients.get_mut(&rid).expect("op").held_by = Some((1, 0));
    assert_eq!(r.core.folder_holder(rid, &r.meta), Some(3));
}

/// U11c (M4c), `ack=local`: a non-final answer of a node that is not the
/// touched generation's holder says a sequencer is alive and has not decided
/// the settle (`undecided_at`), as under `ack=s3`. Fails on main: not noted.
#[test]
fn u11c_a_roots_non_final_answer_is_noted_under_ack_local() {
    let (r, sim) = settling_requester();
    assert!(
        sim.op(&r).undecided_at.is_some(),
        "the root's HolderUnreachable was not heard as alive and undecided"
    );
}

/// U11d (M4d), `ack=local`: the unsettled end of a settle a holder may have
/// run, which the log does not answer, may be held. Fails on main: it may not.
#[test]
fn u11d_the_unsettled_end_may_be_held_under_ack_local() {
    let (r, sim) = settling_requester();
    assert!(r.core.hold_applies(sim.rid, &r.meta));
}

/// U11e (openA), the requester side: the op is a settle that a sticky holder
/// (node 3, generation 7) answers `Held`, its root (node 1) cut from this node,
/// and the rid is inbox-ever, so no ordinary retry reaches the holder (ADR-47
/// rule 3 sends a rid it knows was in an inbox to the lease holder). ADR-77's
/// hold must go on asking while the holder, which is linked and answering,
/// says it is alive: the final ask and the idle re-ask go to the holder of the
/// generation the op touched, routed by it, when the root is not reached (a
/// settle executes nothing there: the stream refuses or dedups it, rule 3).
/// Asking only the unreached root let the hold run out one window after the
/// holder's last `Held` (`sticky-holder-root-cut-requester-too` seed 160). The
/// rid's inbox history is set on the op directly once it settles: the
/// unit rig has no inbox; everything after it is the real path.
#[test]
fn u11e_a_held_settle_asks_the_touched_holder_when_the_root_is_not_reached() {
    let (mut r, d1) = world();
    assert!(!r.core.cfg.ack_s3);
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 if s.routed_gen == 7 => Some((MutateOutcome::held(1_000), 7)),
        _ => None,
    });
    sim.run(&mut r, a - w + 1_500, &mut script);
    let c = sim.op(&r);
    assert!(c.settle, "the op did not settle");
    assert_eq!(
        c.touched_gen, 7,
        "the op never touched the holder's generation"
    );
    assert!(c.undecided_at.is_some(), "the holder's Held was not noted");
    // From here the root is cut and the rid is known to have been in an inbox.
    r.core.clients.get_mut(&sim.rid).unwrap().inbox_ever = true;
    sim.cut.push(1);
    let from = sim.sent.len();
    sim.run(&mut r, a + 3 * w, &mut script);
    assert!(
        sim.told.is_none(),
        "the hold ended at {:?} while the holder answered",
        sim.told
    );
    let asked = sim.targets_since(from);
    assert!(
        asked.contains(&(3, 7)),
        "the holder was never asked, routed by its generation: {asked:?}"
    );
}

/// U11f (openA, a guard of the fix): the holder is cut from the start, so its
/// outage began long before the end of the op; the root keeps saying
/// `HolderUnreachable` (the hold is alive on its word) until it is cut too, and
/// the rid is then known to have been in an inbox. The hold asks the holder no
/// more once its outage has outlasted the grace (`reaches`), so with nobody
/// refreshing it the hold ends in doubt as it did.
#[test]
fn u11f_a_held_settle_does_not_ask_a_holder_that_is_not_reached() {
    let (mut r, d1) = world();
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    sim.cut.push(3);
    let cut_at = std::cell::Cell::new(u64::MAX);
    let mut script = redirect_first(|s: &Sent| match s.to {
        1 if s.at < cut_at.get() => Some((unreachable_root(1_000), 0)),
        _ => None,
    });
    sim.run(&mut r, a - w + 1_200, &mut script);
    let c = sim.op(&r);
    assert!(c.settle, "the op did not settle");
    assert!(
        c.undecided_at.is_some(),
        "the root's HolderUnreachable was not noted"
    );
    let began = sim
        .sent
        .iter()
        .find(|s| s.to == 3)
        .expect("no send to the cut holder")
        .at;
    cut_at.set(sim.elapsed(&r));
    r.core.clients.get_mut(&sim.rid).unwrap().inbox_ever = true;
    sim.cut.push(1);
    sim.run(&mut r, a + 6 * w, &mut script);
    assert!(
        is_in_doubt(&sim.told),
        "the op was told {:?}, not in doubt",
        sim.told
    );
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    let late: Vec<(u64, u64)> = sim
        .sent
        .iter()
        .filter(|s| s.to == 3 && s.at > began + grace + 200)
        .map(|s| (s.at, s.routed_gen))
        .collect();
    assert!(
        late.is_empty(),
        "the holder was asked after its outage (from {began}) outlasted the grace: {late:?}"
    );
}

/// U11g (openA, review SHOULD-2): the hold's ask goes to the holder of the
/// generation the op touched, routed by it, only for a settle (it executes
/// nothing there, ADR-47 §4.2): `hold_ask_target` names it for the op of U11e
/// with the root cut, and names nobody once the op is no settle, whatever
/// its `touched_gen`. Fails on the parent, which did not check.
#[test]
fn u11g_only_a_settle_is_routed_to_the_touched_holder() {
    let (mut r, d1) = world();
    let (a, w, _) = windows(&r);
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 if s.routed_gen == 7 => Some((MutateOutcome::held(1_000), 7)),
        _ => None,
    });
    sim.run(&mut r, a - w + 1_500, &mut script);
    let c = sim.op(&r);
    assert!(c.settle && c.touched_gen == 7 && c.undecided_at.is_some());
    r.core.clients.get_mut(&sim.rid).unwrap().inbox_ever = true;
    sim.cut.push(1);
    sim.run(&mut r, a + 3 * w, &mut script);
    assert!(sim.told.is_none(), "the hold ended at {:?}", sim.told);
    let now = r.clk();
    let target = r.core.hold_ask_target(now, sim.rid, Some(1), &r.meta);
    assert_eq!(target, Some((3, 7)), "a settle is asked at its holder");
    r.core.clients.get_mut(&sim.rid).unwrap().settle = false;
    let target = r.core.hold_ask_target(now, sim.rid, Some(1), &r.meta);
    assert_eq!(target, None, "an op that is no settle is routed nowhere");
}

// ---- the continuation epoch of one ----

/// The owner (node 1) of a continuation epoch with no member besides
/// itself, streaming.
fn owner_of_one() -> Harness {
    let mut h = Harness::with(1, true);
    h.hold(1, None);
    h.adopt_hold_at(h.clk(), 1);
    h.core.pr.epoch_members = vec![1];
    h.core.epoch = EpochState {
        open: true,
        active: true,
        ..Default::default()
    };
    h
}

fn remote_create(h: &mut Harness, node: NodeId, seq: u64, name: &str) -> (Rid, Vec<Action>) {
    let rid = rid_of(node, seq);
    let op = h.create(name);
    (rid, forward_event(h, node, 900 + seq, rid, op, false))
}

fn forward_event(
    h: &mut Harness,
    from: NodeId,
    req: u64,
    rid: Rid,
    op: MutateOp,
    settle: bool,
) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::MutateRequest {
            req: OpId(req),
            rid,
            op,
            acked_through: 0,
            deps: Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle,
            routed_gen: 0,
            touched_gen: 0,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    })
}

fn outcome_to(out: &[Action], to: NodeId) -> Option<MutateOutcome> {
    sends(out).into_iter().find_map(|(t, m)| match m {
        PeerMsg::MutateReply { outcome, .. } if t == to => Some(outcome.clone()),
        _ => None,
    })
}

fn tip(h: &Harness) -> u64 {
    Replica::journal_tip(&h.meta)
}

fn accepted(o: &Option<MutateOutcome>) -> bool {
    matches!(o, Some(MutateOutcome::Accepted { .. }))
}

/// U5 (M7, M9): in an epoch of one the commit rule for another node is the
/// archive, and a peer's new forward on the root path is answered
/// `AwaitingArchive`: nothing is journaled, nothing ran. The root's own
/// client is answered at once as before. Fails on main: `Final`, journaled.
#[test]
fn u5_a_peers_new_op_in_an_epoch_of_one_is_not_run() {
    let mut h = owner_of_one();
    assert!(h.core.epoch_of_one());
    assert!(
        matches!(
            h.core.root_rule(Asker::Remote),
            CommitRule::Group {
                on: GroupOn::Archive,
                ..
            }
        ),
        "the rule for another node: {:?}",
        h.core.root_rule(Asker::Remote)
    );
    assert_eq!(h.core.root_rule(Asker::Own), CommitRule::Final);
    let before = tip(&h);
    let (rid, out) = remote_create(&mut h, 3, 1, "peer");
    assert_eq!(
        outcome_to(&out, 3),
        Some(MutateOutcome::AwaitingArchive {
            gen: 0,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(tip(&h), before, "something was journaled");
    assert!(h.meta.completed_outcome(rid).unwrap().is_none());
    assert_eq!(h.core.stats.epoch_hold_remote_awaiting, 1);
    // The root's own client is answered from its disk.
    let (own, out) = create_nowait(&mut h, 2, "own");
    assert!(
        replies(&out).iter().any(|(r, reply)| {
            *r == own && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))
        }),
        "{out:?}"
    );
}

/// U5c (M10): in an epoch of one a peer's retry of a rid whose row was
/// journaled before the hold and is not in the log parks: no `FINAL`
/// re-tag, no answer; the owner's held timer answers `Held { Archive }` and
/// the archive releases it. Fails on main: re-tagged `FINAL`, answered.
#[test]
fn u5c_a_pre_hold_row_answered_to_a_peer_waits_for_the_archive() {
    let mut h = Harness::with(1, true);
    h.hold(1, None);
    let rid = rid_of(3, 1);
    let op = h.create("pre");
    exec_as(&h, RowCommit::ARCHIVE, rid, &op);
    let row = tip(&h);
    h.adopt_hold_at(h.clk(), 1);
    h.core.pr.epoch_members = vec![1];
    h.core.epoch = EpochState {
        open: true,
        active: true,
        ..Default::default()
    };
    let out = forward_event(&mut h, 3, 701, rid, op.clone(), false);
    assert_eq!(
        outcome_to(&out, 3),
        None,
        "answered from the owner's disk: {out:?}"
    );
    assert_eq!(
        Replica::journal_class_of_rid(&h.meta, rid).map(|(_, c)| c),
        Some(RowCommit::ARCHIVE),
        "the row was re-tagged"
    );
    let held = timers(&out, TimerKind::HeldReply);
    assert_eq!(held.len(), 1, "no held timer: {out:?}");
    h.advance(h.core.cfg.recall_hold_ms.max(h.core.cfg.held_retry_ms));
    let out = h.step(Event::Timer { id: held[0] });
    let got = outcome_to(&out, 3).expect("the held timer answered nothing");
    assert!(
        matches!(
            got,
            MutateOutcome::Held {
                kind: HoldKind::Archive,
                outwait_ms: None,
                ..
            }
        ),
        "{got:?}"
    );
    // The requester asks again: it re-attaches to the park. The archive
    // carries the row: the answer leaves.
    let out = forward_event(&mut h, 3, 702, rid, op.clone(), false);
    assert_eq!(outcome_to(&out, 3), None, "{out:?}");
    h.core.note_shipped(&[], row);
    let mut out = Vec::new();
    h.core.complete_ready(h.clk(), &h.meta, &mut out);
    assert!(
        accepted(&outcome_to(&out, 3)),
        "the archive did not release the answer: {out:?}"
    );
}

/// U5d (M9b): in an epoch of one a peer's forward routed by the root's own
/// non-stealable stream (ADR-55) is answered `AwaitingArchive` with that
/// generation, and the stream journals nothing. Fails on main: it runs.
#[test]
fn u5d_a_peers_forward_under_the_owners_own_stream_is_not_run() {
    let (mut h, dirs) = root_with_peer(Some(500));
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("the root holds a sticky grant");
    archive_and_step(&mut h);
    assert!(h.core.dl.mine.contains_key(&d.gen), "not installed");
    h.adopt_hold_at(h.clk(), 2);
    h.core.pr.epoch_members = vec![1];
    assert!(h.core.epoch_of_one());
    let before = (tip(&h), h.meta.delegate_idx(d.gen).unwrap());
    let out = forward_into(&mut h, dirs[0], 1, d.gen, false);
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: d.gen,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(
        (tip(&h), h.meta.delegate_idx(d.gen).unwrap()),
        before,
        "the stream journaled"
    );
    assert_eq!(h.core.stats.epoch_hold_remote_awaiting, 1);
}

/// U5f (guard for placement, M22): in an epoch of one a peer's write under
/// another node's live generation, placed or sticky, is still redirected
/// `NotHolder`, and completes there: the refusal sits after the redirect
/// block.
#[test]
fn u5f_a_write_under_another_nodes_live_generation_is_still_redirected() {
    for sticky in [false, true] {
        let (mut h, d1, _) = delegated_root(sticky);
        peers(&mut h, Some(true));
        h.advance(5);
        let op = create_in(&h, d1, "f1");
        let before = tip(&h);
        let out = forward(&mut h, 2, 1, 1, op.clone(), false, (0, 0));
        assert_eq!(
            outcome_to(&out, 2),
            Some(MutateOutcome::NotHolder { holder: 3 }),
            "sticky {sticky}: not redirected before the hold: {out:?}"
        );
        h.adopt_hold_at(h.clk(), 2);
        h.core.pr.epoch_members = vec![1];
        assert!(h.core.epoch_of_one());
        let out = forward(&mut h, 2, 2, 2, op, false, (0, 0));
        assert_eq!(
            outcome_to(&out, 2),
            Some(MutateOutcome::NotHolder { holder: 3 }),
            "sticky {sticky}: {out:?}"
        );
        assert_eq!(tip(&h), before, "sticky {sticky}");
        assert_eq!(h.core.stats.epoch_hold_remote_awaiting, 0);
    }
}

/// U5g (M9c): in an epoch of one an inbox-ever non-settle from a peer under
/// another node's designation, whose keys the root would refuse, is answered
/// `AwaitingArchive` before the refusal row is journaled. Fails on main: the
/// refusal is journaled in the hold.
#[test]
fn u5g_no_inbox_ever_refusal_is_journaled_in_the_hold() {
    let (mut h, d1, _) = sticky_root();
    h.adopt_hold_at(h.clk(), 2);
    h.core.pr.epoch_members = vec![1];
    assert!(h.core.epoch_of_one());
    let before = tip(&h);
    let op = create_in(&h, d1, "f1");
    let out = forward_ever(&mut h, 2, 1, 1, op, false, (0, 0), true);
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: 0,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(tip(&h), before, "a refusal row was journaled");
    assert!(!h.core.rid_refused_here(rid_of(2, 1), &h.meta));
    assert_eq!(h.core.stats.inbox_ever_refusals_journaled, 0);
}

/// U5h (guard for S7 and S-5, M23): the negative control
/// `hold_answers_uncommitted` with two members is not an epoch of one: the
/// rule and `park_durable` answer another node at once, as on main.
#[test]
fn u5h_the_knob_with_two_members_still_answers_a_peer_at_once() {
    let mut h = owner_of_one();
    h.core.cfg.hold_answers_uncommitted = true;
    h.core.pr.epoch_members = vec![1, 2];
    assert!(!h.core.epoch_of_one(), "two members are no epoch of one");
    assert_eq!(h.core.root_rule(Asker::Remote), CommitRule::Final);
    let (_, out) = create_nowait(&mut h, 1, "own");
    let row = tip(&h);
    assert!(
        h.core.park_durable(row, true, 0),
        "park_durable for a remote"
    );
    assert!(h.core.park_durable(row, false, 0));
    let _ = out;
    let (_, out) = remote_create(&mut h, 3, 1, "peer");
    assert!(accepted(&outcome_to(&out, 3)), "{out:?}");
    assert_eq!(h.core.stats.epoch_hold_remote_awaiting, 0);
}

/// U5j (guard): the negative control `ns_remote_final` (the simulation's
/// `AUTHORITY_SIM_NS_REMOTE_FINAL`, never set in production) restores the
/// answer of main in an epoch of one: another node is answered from the
/// owner's disk.
#[test]
fn u5j_the_remote_final_control_answers_a_peer_from_the_owners_disk() {
    let mut h = owner_of_one();
    h.core.cfg.ns_remote_final = true;
    assert!(h.core.epoch_of_one());
    assert_eq!(h.core.root_rule(Asker::Remote), CommitRule::Final);
    let (_, out) = remote_create(&mut h, 3, 1, "peer");
    assert!(accepted(&outcome_to(&out, 3)), "{out:?}");
    assert!(h.core.park_durable(tip(&h), true, 0));
    assert_eq!(h.core.stats.epoch_hold_remote_awaiting, 0);
}

/// U5i (N-3, M37): a peer's park admitted before the hold and released
/// during it (here, an op parked on the root's own stream until a root row
/// ships) is answered `AwaitingArchive` when released, and journals nothing.
/// Fails on main: the stream runs it.
#[test]
fn u5i_a_park_released_in_the_hold_is_not_run() {
    let (mut h, dirs, d, _r_rid, _rows) = grant_over_an_unshipped_row();
    let tip0 = h.meta.journal_tip().unwrap();
    let mut deps = Position::ZERO;
    deps.pending = Some(constellation_meta::JournalPos {
        epoch: 1,
        jseq: tip0,
    });
    let op = create_in(&h, dirs[0], "r");
    let out = forward_op_after(&mut h, op, 2, d.gen, false, deps);
    assert_eq!(outcome_to(&out, 2), None, "not parked: {out:?}");
    assert!(
        !h.core.dl.mine[&d.gen].parked.is_empty(),
        "the peer's op did not park on the stream"
    );
    // The hold begins; the root row ships; the park is released.
    h.adopt_hold_at(h.clk(), 2);
    h.core.pr.epoch_members = vec![1];
    assert!(h.core.epoch_of_one());
    constellation_meta::MetaStore::ack_journal(&h.meta, tip0).unwrap();
    let out = activity(&mut h);
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::AwaitingArchive {
            gen: d.gen,
            retry_ms: h.core.cfg.delegation_stream_tick_ms.max(10)
        }),
        "{out:?}"
    );
    assert_eq!(h.meta.delegate_idx(d.gen).unwrap(), 0, "the stream ran it");
    assert!(h.core.dl.mine[&d.gen].parked.is_empty());
}

/// U6 (M8): `park_durable` for another node is false in an epoch of one
/// before the archive carries the row, true once it does; for the owner's
/// own client the shortcut stays. Fails on main: true.
#[test]
fn u6_park_durable_for_a_remote_waits_for_the_archive_in_an_epoch_of_one() {
    let mut h = owner_of_one();
    let (_, out) = create_nowait(&mut h, 1, "own");
    let _ = out;
    let row = tip(&h);
    assert!(row > 0);
    assert!(
        h.core.park_durable(row, false, 0),
        "the own client's shortcut"
    );
    assert!(
        !h.core.park_durable(row, true, 0),
        "a remote answer rests on the owner's disk"
    );
    h.core.note_shipped(&[], row);
    assert!(h.core.park_durable(row, true, 0), "the archive carries it");
}

// ---- fixtures of the root's own sticky stream (`root_own_sticky`) ----

fn activity(h: &mut Harness) -> Vec<Action> {
    h.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: Vec::new(),
    })
}

/// The root (node 1, the lease held, epoch 1) with a peer (node 2) at
/// `rtt_ms` on its roster, and two directories `w1`, `w2`.
fn root_with_peer(rtt_ms: Option<u64>) -> (Harness, Vec<Ino>) {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.placement = true;
    h.core.cfg.placement_min_ops = 20;
    h.hold(1, None);
    let mut dirs = Vec::new();
    for name in ["w1", "w2"] {
        let ino = h.meta.allocate_ino(ROOT_INO).unwrap();
        let rec = LogRecord::Mkdir {
            parent: ROOT_INO,
            name: name.into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        };
        Replica::apply_segment(&h.meta, dirs.len() as u64 + 1, 1, 0, &[], &[], &[rec]).unwrap();
        dirs.push(ino);
    }
    h.step(roster_ev(vec![1, 2], WaitMs(i64::MAX)));
    h.step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 2,
            connected: true,
            last_seen: Some(w(h.now)),
            rtt_ms,
            since: Some(w(h.now)),
        }],
        lapses: 0,
    });
    if rtt_ms.is_some_and(|rtt| rtt >= h.core.cfg.placement_far_rtt_ms) {
        super::root_own_sticky::peer_2_is_far(&mut h);
    }
    (h, dirs)
}

/// The root writes `dir` (40 ops) and the placement runs once.
fn root_dominates(h: &mut Harness, dir: Ino) {
    for _ in 0..40 {
        h.core.place_note(1, [dir]);
    }
    let (now, mut out) = (h.now, Vec::new());
    h.core
        .on_placement_timer(Now::same(now.0), &h.meta, &mut out);
}

fn own_grant_of(h: &Harness, dir: Ino) -> Option<constellation_meta::delegation::Delegation> {
    h.meta
        .delegation_table()
        .get(dir)
        .filter(|d| d.node == 1 && d.kind == constellation_meta::SubtreeKind::Sticky)
}

/// The archive carries what the root journaled; the root takes a step.
fn archive_and_step(h: &mut Harness) -> Vec<Action> {
    let mut out = h.archive_lands();
    out.extend(activity(h));
    out
}

/// A forward into the subtree from node 2, routed by `routed_gen`.
fn forward_into(h: &mut Harness, dir: Ino, seq: u64, routed_gen: u64, settle: bool) -> Vec<Action> {
    let op = create_in(h, dir, &format!("fw{seq}"));
    forward_op_after(h, op, seq, routed_gen, settle, Position::ZERO)
}

fn forward_op_after(
    h: &mut Harness,
    op: MutateOp,
    seq: u64,
    routed_gen: u64,
    settle: bool,
    deps: Position,
) -> Vec<Action> {
    h.step(Event::Peer {
        from: 2,
        msg: PeerMsg::MutateRequest {
            req: OpId(500 + seq),
            rid: rid_of(2, seq),
            op,
            acked_through: 0,
            deps,
            applied: 0,
            tag: Default::default(),
            settle,
            routed_gen,
            touched_gen: routed_gen,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    })
}

/// The root has an unshipped row `r` of the subtree `dirs[0]`, journaled
/// before it granted that subtree to itself, and then the grant, whose
/// record alone is in the log.
#[allow(
    clippy::type_complexity,
    reason = "a fixture's tuple, as in `root_own_sticky`"
)]
fn grant_over_an_unshipped_row() -> (
    Harness,
    Vec<Ino>,
    constellation_meta::delegation::Delegation,
    Rid,
    std::ops::RangeInclusive<u64>,
) {
    let (mut h, dirs) = root_with_peer(Some(500));
    let first = h.meta.journal_next_seq().unwrap();
    let r_rid = h.rid(1);
    let op = create_in(&h, dirs[0], "r");
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid: r_rid,
        op,
        tag: Default::default(),
    });
    assert!(
        !replies(&out).iter().any(|(r, reply)| *r == r_rid
            && matches!(reply, ClientReply::Outcome(MutateOutcome::Accepted { .. }))),
        "{out:?}"
    );
    let r_rows = first..=h.meta.journal_tip().unwrap();
    assert!(*r_rows.end() >= first, "the root row was not journaled");
    root_dominates(&mut h, dirs[0]);
    let d = own_grant_of(&h, dirs[0]).expect("granted");
    let record = h.meta.journal_tip().unwrap();
    assert!(record > *r_rows.end());
    let record_rows: Vec<u64> = (*r_rows.end() + 1..=record).collect();
    h.meta.ack_journal_rows_at(&record_rows, 3).unwrap();
    h.core.note_shipped(&record_rows, 0);
    activity(&mut h);
    (h, dirs, d, r_rid, r_rows)
}

// ---- fixtures of a root with a sticky holder (`route_fence_root`) ----

/// The root (node 1, epoch 2) with `/d1` granted sticky to node 3 (the
/// generation is the third), node 3 not reached; node 2's link is down.
fn sticky_root() -> (Harness, Ino, u64) {
    delegated_root(true)
}

/// [`sticky_root`], the grant sticky (non-stealable) or placed.
fn delegated_root(sticky: bool) -> (Harness, Ino, u64) {
    let (mut h, d1) = root_with_dir();
    h.core.cfg.inbox = true;
    let out = h.step(Event::Control {
        op: OpId(900),
        req: Control::Delegate {
            dir: d1,
            node: 3,
            sticky,
        },
    });
    assert!(
        out.iter()
            .any(|a| matches!(a, Action::ControlDone { op, result: Ok(_) } if *op == OpId(900))),
        "{out:?}"
    );
    let gen = h.meta.delegation_table().get(d1).expect("granted").gen;
    h.core.note_demand(h.clk(), 2, true);
    peers(&mut h, None);
    (h, d1, gen)
}

/// Node 2's link down; node 3's up, down, or without an entry.
fn peers(h: &mut Harness, node3: Option<bool>) -> Vec<Action> {
    let link = |node, connected| crate::event::PeerLink {
        node,
        connected,
        last_seen: connected.then(|| w(h.now)),
        rtt_ms: connected.then_some(1),
        since: connected.then(|| w(h.now)),
    };
    let mut links = vec![link(2, false)];
    links.extend(node3.map(|up| link(3, up)));
    h.step(Event::Peers {
        registry_complete: true,
        links,
        lapses: 0,
    })
}

fn forward(
    h: &mut Harness,
    from: NodeId,
    req: u64,
    seq: u64,
    op: MutateOp,
    settle: bool,
    fence: (u64, u64),
) -> Vec<Action> {
    forward_ever(h, from, req, seq, op, settle, fence, false)
}

#[allow(
    clippy::too_many_arguments,
    reason = "the fields of one forward, as in `route_fence_root`"
)]
fn forward_ever(
    h: &mut Harness,
    from: NodeId,
    req: u64,
    seq: u64,
    op: MutateOp,
    settle: bool,
    (routed_gen, touched_gen): (u64, u64),
    inbox_ever: bool,
) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::MutateRequest {
            req: OpId(req),
            rid: rid_of(from, seq),
            op,
            acked_through: 0,
            deps: Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle,
            routed_gen,
            touched_gen,
            inbox_ever,
            echo: None,
            df: Default::default(),
        },
    })
}

// ---- the root as the requester ----

/// A root (node 1, holding the lease) whose table names node 3 the sticky
/// holder of `/d1` (generation 7).
fn root_world() -> (Harness, Ino) {
    let mut r = Harness::new(1);
    r.core.cfg.delegation = true;
    r.core.cfg.p2p = true;
    r.hold(1, None);
    let ino = r
        .meta
        .allocate_ino(constellation_fs_core::types::ROOT_INO)
        .unwrap();
    let records = vec![
        LogRecord::Mkdir {
            parent: constellation_fs_core::types::ROOT_INO,
            name: "d1".into(),
            ino,
            mode: 0o755,
            uid: 0,
            gid: 0,
            time_ns: 1,
        },
        LogRecord::DelegateNode {
            node: 3,
            gen: 7,
            dirs: vec![constellation_meta::SubtreeGrant {
                dir: ino,
                kind: constellation_meta::SubtreeKind::Sticky,
            }],
        },
    ];
    Replica::install_streamed(&r.meta, 1, 1, 1, 2, &records, true, (0, 0)).unwrap();
    let mut out = Vec::new();
    r.core.delegation_sync(r.clk(), &r.meta, &mut out);
    (r, ino)
}

/// Q-RESTARTED-HOLDER-AWAITING-ARCHIVE (ADR-87 2.2.3): the root's own op was
/// sent to the sticky holder, which answered `AwaitingArchive` (a restarted
/// holder that has not yet had a renewal answered). The root, which could
/// run the op itself, must neither execute it under the holder's designation
/// (it refuses and parks for the holder's word, which nothing asks for) nor
/// leave it: it asks the holder again, and ends the op with the holder's
/// answer once the holder can give it. Fails on main: the op is sent to the
/// holder once and waits for its client deadline.
#[test]
fn the_root_asks_a_holder_that_answered_awaiting_archive_again() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let ready_at = 1_000;
    let mut script = |s: &Sent| match s.to {
        3 if s.at < ready_at => Some((hold.clone(), 7)),
        3 => Some((final_outcome(), 7)),
        _ => None,
    };
    sim.run(&mut r, 5_000, &mut script);
    assert_eq!(
        sim.sent.first().map(|s| s.to),
        Some(3),
        "the op did not go to the holder first: {:?}",
        sim.sent
    );
    let Some((ClientReply::Outcome(MutateOutcome::Errno(Code::Exists)), at)) = sim.told.clone()
    else {
        panic!(
            "the op did not end with the holder's answer: {:?} ({} sends)",
            sim.told,
            sim.sent.len()
        );
    };
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    assert!(
        (ready_at..=ready_at + 4 * retry).contains(&at),
        "ended at {at}, the holder was ready at {ready_at}"
    );
}

/// Sends to node 3 after `at` ms, as `(at, routed generation)`.
fn sends_to_holder_after(sim: &Sim, at: u64) -> Vec<(u64, u64)> {
    sim.sent
        .iter()
        .filter(|s| s.to == 3 && s.at > at)
        .map(|s| (s.at, s.routed_gen))
        .collect()
}

/// The root's wait asks the holder alone, routed by its generation: no probe
/// of another node, no routing 0.
#[test]
fn the_roots_wait_sends_only_to_the_holder_routed_by_its_generation() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 1_500, &mut script);
    let targets = sim.targets_since(0);
    assert!(targets.len() >= 8, "too few sends: {targets:?}");
    assert!(
        targets.iter().all(|t| *t == (3, 7)),
        "a send went elsewhere: {targets:?}"
    );
}

/// The root stops asking once its wait is stale: the holder fell silent.
#[test]
fn the_roots_wait_ends_when_the_holder_falls_silent() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let quiet_at = 500;
    let mut script = |s: &Sent| (s.to == 3 && s.at < quiet_at).then(|| (hold.clone(), 7));
    let (_, w, _) = windows(&r);
    let retry = r.core.cfg.delegation_stream_tick_ms.max(10);
    sim.run(&mut r, quiet_at + w + 5_000, &mut script);
    let late = sends_to_holder_after(&sim, quiet_at + w + 4 * retry);
    assert!(late.is_empty(), "asked on past the stale wait: {late:?}");
}

/// An op the holder decided (`Held`, kind archive) is not the root's to
/// re-send under the holder's generation: nothing is asked of the holder again
/// by this path.
#[test]
fn the_root_does_not_resend_a_decided_op_by_the_wait_of_an_undecided_one() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let held = archive_held(50);
    let mut script = |s: &Sent| (s.to == 3).then(|| (held.clone(), 7));
    sim.run(&mut r, 1_500, &mut script);
    let aw = sim.op(&r).archive_wait.expect("no wait");
    assert!(aw.decided, "the wait is not a decided one: {aw:?}");
    assert_eq!(aw.gen, 0, "a decided wait is recorded with generation 0");
    // The first send only: the decided op is not asked again by this path.
    let sent = sends_to_holder_after(&sim, 0);
    assert!(sent.is_empty(), "a decided op was sent again: {sent:?}");
    assert_eq!(sim.sent.len(), 1, "sends: {:?}", sim.sent);
}

/// The wait ends on positive evidence that the generation ended: a void cut.
#[test]
fn the_roots_wait_ends_at_a_void_cut_of_the_generation() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 400, &mut script);
    assert!(!sends_to_holder_after(&sim, 0).is_empty());
    Replica::void_stream(&r.meta, 7, 1);
    let cut_at = sim.elapsed(&r);
    sim.run(&mut r, 2_500, &mut script);
    let late = sends_to_holder_after(&sim, cut_at + 1);
    assert!(late.len() <= 1, "asked on after the void cut: {late:?}");
}

/// The wait ends once a newer generation owns the op's keys.
#[test]
fn the_roots_wait_ends_when_a_newer_generation_owns_the_keys() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 400, &mut script);
    assert!(!sends_to_holder_after(&sim, 0).is_empty());
    let records = vec![LogRecord::delegate_one(
        4,
        8,
        d1,
        constellation_meta::SubtreeKind::Sticky,
    )];
    Replica::install_streamed(&r.meta, 1, 1, 3, 4, &records, true, (0, 0)).unwrap();
    let mut out = Vec::new();
    r.core.delegation_sync(r.clk(), &r.meta, &mut out);
    sim.feed(out);
    let at = sim.elapsed(&r);
    sim.run(&mut r, 2_500, &mut script);
    let late = sends_to_holder_after(&sim, at + 1);
    assert!(
        late.len() <= 1,
        "asked on after the newer generation: {late:?}"
    );
    assert!(
        r.core
            .clients
            .get(&sim.rid)
            .is_none_or(|c| c.archive_wait.is_none()),
        "the wait of the ended generation was kept"
    );
}

/// The holder is out of reach for a while inside the wait: the op stays in
/// backoff (it does not run under the holder's designation and park), and
/// the holder's answer ends it once the holder is reachable again.
#[test]
fn the_roots_wait_survives_an_unreachable_holder_for_a_while() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 100, &mut script);
    assert!(!sends_to_holder_after(&sim, 0).is_empty());
    r.core.cfg.inbox_p2p_grace_ms = 200;
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    r.core.note_p2p_result(r.clk(), 3, false);
    let mut silent = |_: &Sent| None;
    sim.run(&mut r, 100 + grace + 900, &mut silent);
    let now = r.clk();
    assert!(!r.core.reaches(now, 3), "the holder is still reachable");
    let c = sim.op(&r);
    assert!(
        !c.designation_held && c.archive_wait.is_some(),
        "the op left the wait: held by designation {}, wait {:?}",
        c.designation_held,
        c.archive_wait
    );
    r.core.note_p2p_result(r.clk(), 3, true);
    let back = sim.elapsed(&r);
    let mut ready = |s: &Sent| (s.to == 3).then(|| (final_outcome(), 7));
    sim.run(&mut r, back + 2_000, &mut ready);
    let Some((ClientReply::Outcome(MutateOutcome::Errno(Code::Exists)), _)) = sim.told.clone()
    else {
        panic!(
            "the op did not end with the holder's answer: {:?}",
            sim.told
        );
    };
}

/// A holder that answers `AwaitingArchive` for ever is asked a bounded number
/// of times (`settle_cap_span` at the resend interval); past it the op takes
/// the old path: parked under the holder's designation, never applied.
#[test]
fn the_roots_resends_to_a_holder_that_never_answers_finally_are_bounded() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 300, &mut script);
    assert!(!sends_to_holder_after(&sim, 0).is_empty());
    let (_, _, cap) = windows(&r);
    let tick = r.core.cfg.delegation_stream_tick_ms.max(10);
    let max = u32::try_from(cap / tick).unwrap();
    // The wait has been asked all but three times of its bound.
    let rid = sim.rid;
    r.core
        .clients
        .get_mut(&rid)
        .and_then(|c| c.archive_wait.as_mut())
        .expect("no wait")
        .sends = max - 3;
    let at = sim.elapsed(&r);
    sim.run(&mut r, at + 1_500, &mut script);
    let late = sends_to_holder_after(&sim, at);
    assert!(
        (1..=3).contains(&late.len()),
        "{} sends after the bound was within three",
        late.len()
    );
    // Past the bound the op is under the old path: refused and parked under
    // the holder's designation, not applied, not answered.
    let c = sim.op(&r);
    assert!(
        c.designation_held,
        "the op is not parked under the designation"
    );
    assert!(sim.told.is_none(), "the op was answered: {:?}", sim.told);
    assert!(
        r.core.stats.archive_wait_resends > 0,
        "no resend was counted"
    );
}

/// The holder says its generation ended (`NotHolder`): the wait is dropped
/// and the root asks it no more.
#[test]
fn the_roots_wait_ends_on_not_holder_from_the_holder() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let end_at = 400;
    let mut script = |s: &Sent| {
        (s.to == 3).then(|| {
            if s.at < end_at {
                (hold.clone(), 7)
            } else {
                (MutateOutcome::NotHolder { holder: 1 }, 7)
            }
        })
    };
    sim.run(&mut r, 3_000, &mut script);
    let late = sends_to_holder_after(&sim, end_at + 200);
    assert!(late.is_empty(), "asked on after NotHolder: {late:?}");
}

/// The wait's freshness runs from the holder's last answer: a holder out of
/// reach for longer than a settle window ends the wait (the old path takes
/// the op), not before.
#[test]
fn the_roots_wait_ends_a_settle_window_after_the_holders_last_answer() {
    let (mut r, d1) = root_world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = |s: &Sent| (s.to == 3).then(|| (hold.clone(), 7));
    sim.run(&mut r, 100, &mut script);
    let (_, w, _) = windows(&r);
    r.core.cfg.inbox_p2p_grace_ms = 200;
    r.core.note_p2p_result(r.clk(), 3, false);
    let mut silent = |_: &Sent| None;
    sim.run(&mut r, 100 + 200 + 100, &mut silent);
    // The re-arm of the unreachable holder is throttled to the backoff.
    let (set_before, from) = (sim.timers_set, sim.elapsed(&r));
    sim.run(&mut r, from + 1_000, &mut silent);
    let backoff = r
        .core
        .cfg
        .forward_backoff_ms
        .max(r.core.cfg.delegation_stream_tick_ms);
    let armed = sim.timers_set - set_before;
    assert!(
        armed <= 1_000 / backoff + 3,
        "{armed} timers armed in a second against a backoff of {backoff} ms"
    );
    sim.run(&mut r, w - 150, &mut silent);
    assert!(
        !sim.op(&r).designation_held && sim.op(&r).archive_wait.is_some(),
        "the wait ended early"
    );
    let rearm = r
        .core
        .cfg
        .forward_backoff_ms
        .max(r.core.cfg.delegation_stream_tick_ms);
    sim.run(&mut r, w + 100 + 4 * rearm, &mut silent);
    assert!(
        sim.op(&r).designation_held,
        "the wait outlived the silent holder's window: {:?}",
        sim.op(&r).archive_wait
    );
}

/// Q-ARCHIVE-RESEND-ACQUIRE: an op in a fresh archive wait whose node then
/// wins the lease asks the sticky holder again, as the root's backoff does,
/// at each place the win resolves a waiting op: the acquisition's end, the
/// acquisition retry's timer and the moot-wait pass. Executing it here
/// refuses it under the holder's designation and parks it for the holder's
/// word, which nothing asks for: it ended in doubt at the client deadline
/// though the holder was ready. Fails on main: no send to the holder after the
/// win.
#[derive(Clone, Copy)]
enum Win {
    AcquireFinished,
    RetryTimer,
    MootPass,
}

/// The requester (node 2) with its op in a fresh archive wait (node 3 answered
/// `AwaitingArchive`) on the lease path, in `WaitingLease` with the holder
/// reachable, the lease not yet won. The op is `/d1/f`.
fn archive_wait_on_the_lease_path() -> (Harness, Sim, Ino) {
    let (mut r, d1) = world();
    let op = create_in(&r, d1, "f");
    let mut sim = Sim::submit(&mut r, op, 1, Policy::Client);
    let hold = awaiting(&r, 7);
    let mut script = redirect_first(|s: &Sent| match s.to {
        3 => Some((hold.clone(), 7)),
        _ => None,
    });
    sim.run(&mut r, 120, &mut script);
    assert!(sim.op(&r).archive_wait.is_some(), "no archive wait");
    r.core.note_p2p_result(r.clk(), 1, false);
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    let mut at = 120 + grace + 200;
    while !matches!(sim.op(&r).phase, Phase::WaitingLease) {
        assert!(at < 120 + grace + 4_000, "the op never took the lease path");
        sim.run(&mut r, at, &mut script);
        at += 50;
    }
    r.core.note_p2p_result(r.clk(), 3, true);
    (r, sim, d1)
}

/// The lease is won at `win`; returns how many sends there were before it.
fn win_the_lease(r: &mut Harness, sim: &mut Sim, win: Win) -> usize {
    let now = r.clk();
    let mut out = Vec::new();
    if matches!(win, Win::RetryTimer | Win::MootPass)
        && matches!(sim.op(r).phase, Phase::WaitingLease)
    {
        r.core.on_acquire_finished(now, false, &r.meta, &mut out);
        sim.feed(std::mem::take(&mut out));
        assert!(
            matches!(sim.op(r).phase, Phase::AcquireRetry),
            "the op is not in the acquisition retry: {:?}",
            sim.op(r).phase
        );
    }
    r.hold(2, None);
    let before = sim.sent.len();
    let rid = sim.rid;
    match win {
        Win::AcquireFinished => r.core.on_acquire_finished(now, true, &r.meta, &mut out),
        Win::RetryTimer => r.core.on_acquire_retry(now, rid, &r.meta, &mut out),
        Win::MootPass => r.core.resolve_moot_waits(now, &r.meta, &mut out),
    }
    sim.feed(out);
    before
}

fn archive_wait_then_lease_won(win: Win) {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    let before = win_the_lease(&mut r, &mut sim, win);
    let mut ready = |s: &Sent| (s.to == 3).then(|| (final_outcome(), 7));
    let back = sim.elapsed(&r);
    sim.run(&mut r, back + 2_000, &mut ready);
    assert!(
        sim.sent[before..].iter().any(|s| s.to == 3),
        "the holder was not asked again after the win: {:?}",
        sim.told
    );
    assert!(
        matches!(
            sim.told,
            Some((ClientReply::Outcome(MutateOutcome::Errno(Code::Exists)), _))
        ),
        "the op did not end with the holder's answer: {:?}",
        sim.told
    );
}

#[test]
fn an_op_in_an_archive_wait_asks_the_holder_again_when_its_acquisition_ends() {
    archive_wait_then_lease_won(Win::AcquireFinished);
}

#[test]
fn an_op_in_an_archive_wait_asks_the_holder_again_at_the_acquisition_retry() {
    archive_wait_then_lease_won(Win::RetryTimer);
}

#[test]
fn an_op_in_an_archive_wait_asks_the_holder_again_in_the_moot_wait_pass() {
    archive_wait_then_lease_won(Win::MootPass);
}

/// Sends to node 3 and the op's answer after a win, the holder ready.
fn run_after_win(r: &mut Harness, sim: &mut Sim, before: usize, ms: u64) -> usize {
    let mut ready = |s: &Sent| (s.to == 3).then(|| (final_outcome(), 7));
    let back = sim.elapsed(r);
    sim.run(r, back + ms, &mut ready);
    sim.sent[before..].iter().filter(|s| s.to == 3).count()
}

/// The op is behind this node's own replays (its lost deps are pending): the
/// win holds it, as `on_forward_backoff` does, instead of sending it to the
/// holder ahead of them. Fails without the hold before the resend.
#[test]
fn an_op_behind_its_nodes_own_replays_is_held_not_sent_to_the_archive_holder() {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    r.core.replay.in_flight = Some(0);
    let before = win_the_lease(&mut r, &mut sim, Win::AcquireFinished);
    let sent = run_after_win(&mut r, &mut sim, before, 1_000);
    assert_eq!(sent, 0, "the op was sent ahead of the replays");
    let ticks = sim.pending.len();
    assert!(
        r.core
            .clients
            .get(&sim.rid)
            .is_some_and(|c| c.timer.is_some()),
        "the held op has no tick"
    );
    let sent_later = run_after_win(&mut r, &mut sim, before, 1_000);
    assert_eq!(sent_later, 0, "the op was sent later");
    assert_eq!(sim.pending.len(), ticks, "the hold's timers multiplied");
    assert!(sim.told.is_none(), "the op ended: {:?}", sim.told);
    assert!(
        r.core.clients.get(&sim.rid).is_some_and(|c| c.deps_held),
        "the op was not held for the replays"
    );
}

/// The rid's row is already in this node's log (an earlier epoch's wait that
/// was sequenced): the win answers from the row. It must not forward the op
/// to the holder, which would apply it again. Fails without the completed-row
/// check before the resend.
#[test]
fn an_op_whose_row_is_in_the_log_is_answered_from_it_not_sent_again() {
    let (mut r, mut sim, d1) = archive_wait_on_the_lease_path();
    r.hold(2, None);
    let op = create_in(&r, d1, "f");
    exec_as(&r, RowCommit::ARCHIVE, sim.rid, &op);
    let now = r.clk();
    let before = sim.sent.len();
    let mut out = Vec::new();
    r.core.on_acquire_finished(now, true, &r.meta, &mut out);
    sim.feed(out);
    let sent = run_after_win(&mut r, &mut sim, before, 2_000);
    assert_eq!(sent, 0, "the op was sent to the holder again");
    assert!(
        matches!(
            sim.told,
            Some((ClientReply::Outcome(MutateOutcome::Accepted { .. }), _))
        ),
        "the op was not answered from its row: {:?}",
        sim.told
    );
}

/// The same from the moot-wait pass, for an op that waited in an older
/// epoch's inbox.
#[test]
fn an_inbox_waiting_op_whose_row_is_in_the_log_is_answered_from_it() {
    let (mut r, mut sim, d1) = archive_wait_on_the_lease_path();
    r.hold(2, None);
    let op = create_in(&r, d1, "f");
    exec_as(&r, RowCommit::ARCHIVE, sim.rid, &op);
    let rid = sim.rid;
    r.core.clients.get_mut(&rid).expect("op").phase = Phase::InboxWaiting { epoch: 1 };
    let now = r.clk();
    let before = sim.sent.len();
    let mut out = Vec::new();
    r.core.resolve_moot_waits(now, &r.meta, &mut out);
    sim.feed(out);
    let sent = run_after_win(&mut r, &mut sim, before, 2_000);
    assert_eq!(sent, 0, "the op was sent to the holder again");
    assert!(
        matches!(
            sim.told,
            Some((ClientReply::Outcome(MutateOutcome::Accepted { .. }), _))
        ),
        "the op was not answered from its row: {:?}",
        sim.told
    );
}

/// An op of an older epoch's inbox wait, the lease won: the holder is asked
/// again from the moot-wait pass as from the lease path.
#[test]
fn an_inbox_waiting_op_in_an_archive_wait_asks_the_holder_again() {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    let rid = sim.rid;
    r.core.clients.get_mut(&rid).expect("op").phase = Phase::InboxWaiting { epoch: 1 };
    let before = win_the_lease(&mut r, &mut sim, Win::MootPass);
    let sent = run_after_win(&mut r, &mut sim, before, 2_000);
    assert!(sent >= 1, "the holder was not asked again");
    assert!(
        matches!(
            sim.told,
            Some((ClientReply::Outcome(MutateOutcome::Errno(Code::Exists)), _))
        ),
        "{:?}",
        sim.told
    );
}

/// The holder is out of reach at the win: the op is kept in backoff on one
/// timer (the moot pass cancelled its own), not sent into silence.
#[test]
fn an_unreachable_archive_holder_at_the_win_keeps_one_backoff_timer() {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    let grace = r.core.cfg.inbox_p2p_grace_ms;
    r.core.note_p2p_result(r.clk(), 3, false);
    r.advance(grace + 100);
    let now = r.clk();
    assert!(!r.core.reaches(now, 3), "the holder is still reachable");
    let now = r.clk();
    let mut out = Vec::new();
    r.core.on_acquire_finished(now, false, &r.meta, &mut out);
    sim.feed(out);
    let timers = sim.pending.len();
    let before = win_the_lease(&mut r, &mut sim, Win::MootPass);
    assert!(
        matches!(sim.op(&r).phase, Phase::Backoff),
        "not in backoff: {:?}",
        sim.op(&r).phase
    );
    assert_eq!(sim.pending.len(), timers, "a second timer chain");
    assert_eq!(sim.sent.len(), before, "sent into silence");
}

/// A holder asked past the bound is not asked again at the win: the op takes
/// the old path (refused under the holder's designation, never applied).
#[test]
fn an_exhausted_archive_resend_bound_is_not_reopened_by_the_win() {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    let rid = sim.rid;
    if let Some(a) = r
        .core
        .clients
        .get_mut(&rid)
        .and_then(|c| c.archive_wait.as_mut())
    {
        a.sends = u32::MAX;
    }
    let before = win_the_lease(&mut r, &mut sim, Win::AcquireFinished);
    let sent = run_after_win(&mut r, &mut sim, before, 1_000);
    assert_eq!(sent, 0, "the bound was reopened");
    assert!(sim.told.is_none(), "the op ended: {:?}", sim.told);
}

/// A system op never waits for a holder: the win ends it as it always did.
#[test]
fn a_system_op_does_not_resend_to_the_archive_holder_at_the_win() {
    let (mut r, mut sim, _d1) = archive_wait_on_the_lease_path();
    let rid = sim.rid;
    r.core.clients.get_mut(&rid).expect("op").policy = Policy::System;
    let before = win_the_lease(&mut r, &mut sim, Win::AcquireFinished);
    let sent = run_after_win(&mut r, &mut sim, before, 1_000);
    assert_eq!(sent, 0, "a system op was sent to the holder");
}
