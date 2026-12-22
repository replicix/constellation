//! A lock request that waits is demand, as a file operation is: a program that
//! only takes locks must not wait for some other program's write to make a
//! node look at the lease, or a root ask for a subtree back.
//!
//! Node 3 is the delegate of generation 7 over `/d` in the requester's tests,
//! node 1 the root in the root's.

use super::*;
use crate::core::delegate::RecallPhase;
use crate::core::jobs::JobKind;
use crate::event::Control;
use constellation_fs_core::Ino;
use constellation_meta::locks::{GrantId, HeldGrant, LocalLock, LockMode};

const GEN: u64 = 7;
const TTL_MS: u64 = 10_000;

/// Node 3, whose generation the root (node 1) recalled before it died: the
/// subtree's locks are the root's again, the log has not ended the stream, and
/// nothing answers at node 1.
fn delegate_of_a_dead_root() -> (Harness, Ino) {
    let mut h = Harness::new(3);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.ttl_ms = TTL_MS;
    h.core.cfg.inbox_p2p_grace_ms = 0;
    h.core.lease.cached_holder = Some(1);
    let dir = delegated_to_me(&h.meta, 3);
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    let wait = h.clk().wait;
    h.core.dl.handed_back.insert(GEN, (1, wait, true));
    h.core.dl.mine.get_mut(&GEN).expect("installed").stopped = true;
    let now = h.clk();
    h.core.note_p2p_result(now, 1, false);
    assert!(!h.core.reaches(now, 1), "node 1 is reached");
    (h, dir)
}

fn root_lease(expires: i64) -> Lease {
    Lease {
        ttl_ms: TTL_MS,
        ..lease_of(1, 1, expires)
    }
}

fn lock(h: &mut Harness, op: u64, ino: Ino) -> Vec<Action> {
    h.step(Event::Control {
        op: OpId(op),
        req: Control::Lock {
            ino,
            mode: LockMode::Exclusive,
            blocking: true,
            waited_ms: 0,
        },
    })
}

/// What a waiting request did over `ms`: the times (from the start) of its
/// lease reads, answered at once with `lease(t)`, and of the first acquisition
/// it asked for. Nothing else happens on the node: only the request's own
/// retries fire.
fn wait_out(
    h: &mut Harness,
    mut out: Vec<Action>,
    ms: u64,
    lease: impl Fn(u64) -> Lease,
) -> (Vec<u64>, Option<u64>) {
    let mut reads = Vec::new();
    let mut t = 0;
    loop {
        let mut retries = timers(&out, TimerKind::LockRetry);
        while let Some((op, _)) = s3_ops(&out)
            .into_iter()
            .find(|(_, op)| matches!(op, S3Op::LeaseGet))
        {
            reads.push(t);
            assert!(reads.len() < 1_000, "reads without a pause: {reads:?}");
            out = h.step(Event::S3 {
                op,
                result: S3Result::LeaseGet(Ok(Some((lease(t), tag())))),
            });
            retries.extend(timers(&out, TimerKind::LockRetry));
            if h.core.job() == Some(JobKind::Acquire) {
                return (reads, Some(t));
            }
        }
        if t >= ms {
            return (reads, None);
        }
        let [retry] = retries[..] else {
            panic!("the request has {} retries armed at {t} ms", retries.len());
        };
        h.advance(500);
        t += 500;
        out = h.step(Event::Timer { id: retry });
    }
}

/// The root died for good: the request alone finds its lease run out, one ttl
/// after it first saw it, and asks for the lease. It reads twice, not at every
/// retry. Before, it read once and then only knocked at the dead root.
#[test]
fn a_waiting_lock_request_takes_over_from_a_dead_root() {
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 900, dir);
    let (reads, acquired) = wait_out(&mut h, out, 60_000, |_| root_lease(end));
    assert_eq!(acquired, Some(TTL_MS), "lease reads at {reads:?}");
    assert_eq!(reads, vec![0, TTL_MS]);
}

/// A root that lives and renews, only out of this node's reach, keeps its
/// lease: the request waits, at one read per ttl.
#[test]
fn a_waiting_lock_request_leaves_a_live_root_its_lease() {
    let (mut h, dir) = delegate_of_a_dead_root();
    let start = h.now.0;
    let out = lock(&mut h, 901, dir);
    let (reads, acquired) = wait_out(&mut h, out, 60_000, |t| {
        root_lease(start + t as i64 + TTL_MS as i64)
    });
    assert_eq!(acquired, None, "claimed a lease that is renewed");
    assert_eq!(reads.len(), 7, "one read per ttl: {reads:?}");
}

/// Another program of the node holds the lock under a grant that has run out,
/// its I/O parked for a late renewal nobody is left to give: the request that
/// waits behind it takes over as well, long before the park gives up. A live
/// root in reach is left to answer the renewal.
#[test]
fn a_lock_request_behind_a_lapsing_grant_takes_over_from_a_dead_root() {
    for dead in [true, false] {
        let (mut h, dir) = delegate_of_a_dead_root();
        let now = h.clk();
        if !dead {
            h.core.lease.cached_holder = Some(2);
            assert!(h.core.reaches(now, 2));
        }
        lapsing_grant(&mut h, dir);
        let end = h.now.0 + TTL_MS as i64;
        let out = lock(&mut h, 904, dir);
        let (reads, acquired) = wait_out(&mut h, out, 40_000, |_| root_lease(end));
        let expected = if dead {
            (vec![0, TTL_MS], Some(TTL_MS))
        } else {
            (vec![], None)
        };
        assert_eq!((reads, acquired), expected, "root dead: {dead}");
    }
}

/// With S3 away a read tells nothing: it is not repeated in the step that
/// failed, nor sooner than an operation behind an unreachable holder retries,
/// and ever later while S3 stays away.
#[test]
fn a_failed_lease_read_of_a_waiting_lock_request_is_paced() {
    let (mut h, dir) = delegate_of_a_dead_root();
    h.core.cfg.forward_timeout_ms = 2_000;
    let end = h.now.0 + TTL_MS as i64;
    let mut out = lock(&mut h, 902, dir);
    let mut reads = 0;
    for step in 0..41 {
        let mut retries = timers(&out, TimerKind::LockRetry);
        while let Some((op, _)) = s3_ops(&out)
            .into_iter()
            .find(|(_, op)| matches!(op, S3Op::LeaseGet))
        {
            reads += 1;
            assert!(reads < 100, "reads without a pause");
            let result = if step == 0 {
                Ok(Some((root_lease(end), tag())))
            } else {
                Err(crate::event::S3Failure("away".into()))
            };
            out = h.step(Event::S3 {
                op,
                result: S3Result::LeaseGet(result),
            });
            retries.extend(timers(&out, TimerKind::LockRetry));
        }
        assert_eq!(retries.len(), 1, "step {step}: {out:?}");
        h.advance(500);
        out = h.step(Event::Timer { id: retries[0] });
    }
    // At the start, at 10 s, then a quarter of the ttl apart (twice the 2 s is
    // more than that).
    assert_eq!(reads, 6, "reads in 20 s");
}

/// The root the stream was handed back to is dead and another node has taken
/// over: the request goes to the new root.
#[test]
fn a_lock_request_asks_the_new_root_when_the_old_one_is_gone() {
    let (mut h, dir) = delegate_of_a_dead_root();
    h.core.lease.cached_holder = Some(2);
    let out = lock(&mut h, 903, dir);
    let asked: Vec<NodeId> = sends(&out)
        .iter()
        .filter(|(_, m)| matches!(m, PeerMsg::LockRequest { .. }))
        .map(|(to, _)| *to)
        .collect();
    assert_eq!(asked, vec![2], "{out:?}");
}

/// Node 1, root since node 2 died, inherited node 3's generation. `blocked`:
/// its window ran out and its end waits for node 2.
fn root_behind_a_dead_one(blocked: bool) -> (Harness, Ino) {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    h.core.cfg.delegation_ttl_ms = 1_000;
    h.hold(1, None);
    h.core.lease.prev_holder = Some(2);
    let dir = delegated_to_me(&h.meta, 3);
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(!h.core.dl.gens[&GEN].prev_roots.is_empty());
    if blocked {
        h.core.dw.set_until_for_tests(GEN, h.clk().wait);
        h.core.on_deleg_expiry(h.clk(), GEN, &h.meta, &mut out);
        assert!(h.core.dl.gens[&GEN].prev_blocked);
    }
    assert_eq!(h.core.dl.gens[&GEN].recall, RecallPhase::None);
    (h, dir)
}

fn recalls(out: &[Action]) -> usize {
    sends(out)
        .iter()
        .filter(|(to, m)| *to == 3 && matches!(m, PeerMsg::ReleaseRequest { gen: GEN, .. }))
        .count()
}

fn peer_lock(h: &mut Harness, from: NodeId, req: u64, ino: Ino) -> Vec<Action> {
    h.step(Event::Peer {
        from,
        msg: PeerMsg::LockRequest {
            req: OpId(req),
            ino,
            mode: LockMode::Exclusive,
            blocking: true,
            sent: h.honour(),
            clock: 1,
            incarnation: 1,
            waited_ms: 0,
        },
    })
}

/// The end of a silent generation waits for a dead previous root: a lock
/// request, the root's own client's, the delegate's or a third node's, asks the
/// delegate for the subtree, once. Nothing is granted or ended by it.
#[test]
fn a_lock_request_recalls_a_generation_whose_end_waits_for_a_dead_root() {
    for from in [1, 3, 4] {
        let (mut h, dir) = root_behind_a_dead_one(true);
        let out = match from {
            1 => lock(&mut h, 910, dir),
            n => peer_lock(&mut h, n, 910, dir),
        };
        assert_eq!(recalls(&out), 1, "from node {from}: {out:?}");
        assert!(!h.core.dl.gens[&GEN].ended);
        assert!(h
            .meta
            .locks()
            .conflicting(dir, 99, LockMode::Exclusive, h.clk().wait)
            .is_empty());
        let out = peer_lock(&mut h, 4, 911, dir);
        assert_eq!(recalls(&out), 0, "asked twice: {out:?}");
    }
}

/// The delegate's answer to that recall settles the dead root, the generation
/// ends, and the subtree's locks are this root's to grant.
#[test]
fn the_delegates_answer_ends_the_wait() {
    let (mut h, dir) = root_behind_a_dead_one(true);
    let out = lock(&mut h, 920, dir);
    assert_eq!(recalls(&out), 1);
    h.core.dl.gens.get_mut(&GEN).unwrap().recall = RecallPhase::Drained(0);
    let mut out = Vec::new();
    h.core.delegation_sync(h.clk(), &h.meta, &mut out);
    assert!(h.core.dl.gens[&GEN].ended);
}

/// Inside the window the delegate serves its locks: no recall. Nor by an
/// expiry without a request, nor by a root whose lease has run out.
#[test]
fn a_generation_is_not_recalled_for_a_lock_without_need() {
    let (mut h, dir) = root_behind_a_dead_one(false);
    let out = peer_lock(&mut h, 4, 930, dir);
    assert_eq!(recalls(&out), 0, "inside the window: {out:?}");

    let (mut h, _) = root_behind_a_dead_one(true);
    h.advance(2_000);
    h.core.dw.set_until_for_tests(GEN, h.clk().wait);
    let mut out = Vec::new();
    h.core.on_deleg_expiry(h.clk(), GEN, &h.meta, &mut out);
    assert_eq!(recalls(&out), 0, "without a request: {out:?}");

    let (mut h, dir) = root_behind_a_dead_one(true);
    h.advance(60_000);
    let out = peer_lock(&mut h, 4, 931, dir);
    assert_eq!(recalls(&out), 0, "with the lease run out: {out:?}");
}

/// Node 1 holds a lease that is not its own re-claimed one, node 2 is on the
/// roster and wants it, and an epoch's flush is due. `ino` picks what the
/// waiting lock request, if any, is for.
fn flush_round(ino: impl Fn(&mut Harness) -> Option<Ino>) -> (Harness, Vec<Action>) {
    let mut h = Harness::new(1);
    h.core.cfg.delegation = true;
    h.core.cfg.p2p = true;
    peers_on_roster(&mut h, true);
    if let Some(ino) = ino(&mut h) {
        // Before the lease: the request waits for one.
        lock(&mut h, 940, ino);
        assert_eq!(h.core.lock_op_ids().len(), 1, "the request does not wait");
    }
    h.hold(1, None);
    h.core.lease.wanted = vec![2];
    h.step(Event::Control {
        op: OpId(1 << 40),
        req: Control::Epoch {
            open: false,
            active: false,
            frozen: false,
            flushing: true,
            base: 0,
            members: vec![1, 2],
            carrier: None,
            stale_below: 1,
            epoch_id: None,
        },
    });
    assert_eq!(h.meta.locks().live_grants_len(h.clk().wait), 0);
    let mut out = Vec::new();
    h.core.round_release(h.clk(), &h.meta, &mut out);
    (h, out)
}

/// An epoch's flush does not give back the lease a lock request of this node
/// waits for: the flush is over, and a node that wants the lease gets it by the
/// ordinary handoff, after the dwell.
#[test]
fn an_epoch_flush_keeps_the_lease_for_the_nodes_own_lock_request() {
    let (mut h, out) = flush_round(|_| Some(ROOT_INO));
    assert!(
        !h.core.lease.releasing,
        "released before the lock was served"
    );
    assert!(
        out.iter().any(|a| matches!(a, Action::EpochFlushed)),
        "the flush was not reported done: {out:?}"
    );
    // The request still unserved: the ordinary rule hands the lease over.
    h.advance(h.core.cfg.dwell_ms + h.core.cfg.idle_release_ms);
    let (now, cfg) = (h.clk(), h.core.cfg.clone());
    assert!(h.core.lease.wants_handoff(now, &cfg));
}

/// Without a request, or with one another node serves, the flush releases the
/// lease as before.
#[test]
fn an_epoch_flush_releases_the_lease_nobody_here_waits_for() {
    let (h, _) = flush_round(|_| None);
    assert!(h.core.lease.releasing, "kept without a request");
    let (h, _) = flush_round(|h| Some(delegated_to_me(&h.meta, 3)));
    assert!(h.core.lease.releasing, "kept for a delegate's lock");
}

/// Node 3 behind a dead root, whose observation of the lease has lasted the
/// ttl: a waiting request may look again.
fn look_is_due() -> (Harness, Ino) {
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 950, dir);
    wait_out(&mut h, out, TTL_MS - 500, |_| root_lease(end));
    h.advance(1_000);
    assert!(h.core.lock_lease_look_due(h.clk()));
    (h, dir)
}

/// The root itself has no lease to look at, and an acquisition that runs reads
/// the lease on its own.
#[test]
fn a_root_or_a_node_acquiring_does_not_look_at_the_lease() {
    let (mut h, _) = look_is_due();
    let observed = h.core.lease.obs.clone();
    h.hold(2, None);
    h.core.lease.obs = observed;
    assert!(!h.core.lock_lease_look_due(h.clk()), "at the root");

    let (mut h, _) = look_is_due();
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        crate::core::jobs::JobReq::Acquire {
            reason: "test",
            ask_handoff: false,
        },
        &h.meta,
        &mut out,
    );
    assert_eq!(h.core.job(), Some(JobKind::Acquire));
    assert!(!h.core.lock_lease_look_due(h.clk()), "while acquiring");
}

/// A request that does not block has one look at the lease, then it is
/// answered: it does not start over.
#[test]
fn a_non_blocking_lock_request_looks_at_the_lease_once() {
    for blocking in [true, false] {
        let (mut h, dir) = look_is_due();
        let op = OpId(951);
        let out = h.step(Event::Control {
            op,
            req: Control::Lock {
                ino: dir,
                mode: LockMode::Exclusive,
                blocking,
                waited_ms: 0,
            },
        });
        let reads = s3_ops(&out);
        assert!(
            matches!(reads[..], [(_, S3Op::LeaseGet)]),
            "its own look: {out:?}"
        );
        let now = h.clk();
        let looked = h.core.lock_reread_holder(now, op, &h.meta, &mut Vec::new());
        assert_eq!(looked, blocking);
    }
}

/// A root that cannot be reached either is not asked instead of the owner: the
/// request goes on to look at the lease.
#[test]
fn an_unreachable_root_is_not_asked_instead_of_the_owner() {
    let (mut h, _) = delegate_of_a_dead_root();
    h.core.lease.cached_holder = Some(2);
    let now = h.clk();
    assert_eq!(h.core.lock_root_instead_of(now, 1), Some(2));
    h.core.note_p2p_result(now, 2, false);
    assert_eq!(h.core.lock_root_instead_of(now, 1), None);
}

/// A sticky or designated generation is not taken back for a lock request, as
/// for a file operation.
#[test]
fn a_non_stealable_generation_is_not_recalled_for_a_lock() {
    use crate::core::delegate::DelegKind;
    for kind in [DelegKind::Sticky, DelegKind::Designated] {
        let (mut h, dir) = root_behind_a_dead_one(true);
        let g = h.core.dl.gens.get_mut(&GEN).expect("listed");
        g.dirs.values_mut().for_each(|k| *k = kind);
        let mut out = Vec::new();
        h.core
            .deleg_recall_for_lock(h.clk(), dir, &h.meta, &mut out);
        assert_eq!(recalls(&out), 0, "{kind:?}: {out:?}");
    }
}

/// What lease reads a node made while time went by, and what for.
#[derive(Debug, Default)]
struct Reads {
    /// For its lock requests, by the time from the start.
    requests: Vec<u64>,
    /// For its grants' renewals.
    renewals: Vec<u64>,
    /// Acquisitions asked for: when each one's first read went out.
    claims: Vec<u64>,
    /// Events the node handled.
    steps: u32,
}

/// The node alone for `ms`: every timer it sets fires, a lease read is
/// answered after `rtt_ms` with `lease(t)`, and an acquisition's own fails, so
/// that none succeeds.
fn alone(
    h: &mut Harness,
    out: Vec<Action>,
    ms: u64,
    rtt_ms: u64,
    lease: impl Fn(u64) -> Option<Lease>,
) -> Reads {
    enum Due {
        Timer(TimerId),
        Get(OpId, crate::core::S3For),
    }
    let mut reads = Reads::default();
    let mut due: Vec<(u64, Due)> = Vec::new();
    let mut t = 0;
    let mut out = out;
    for _ in 0..200_000 {
        for a in &out {
            match a {
                Action::SetTimer { id, after_ms, .. } => {
                    due.retain(|(_, d)| !matches!(d, Due::Timer(i) if i == id));
                    due.push((t + after_ms, Due::Timer(*id)));
                }
                Action::CancelTimer { id } => {
                    due.retain(|(_, d)| !matches!(d, Due::Timer(i) if i == id));
                }
                Action::S3 {
                    op,
                    req: S3Op::LeaseGet,
                } => {
                    let purpose = h.core.s3[op];
                    match purpose {
                        crate::core::S3For::LockHolder(_) => reads.requests.push(t),
                        crate::core::S3For::LockRenewHolder => reads.renewals.push(t),
                        crate::core::S3For::Job => reads.claims.push(t),
                        _ => {}
                    }
                    due.push((t + rtt_ms, Due::Get(*op, purpose)));
                }
                _ => {}
            }
        }
        reads.steps += 1;
        let Some(next) = (0..due.len()).min_by_key(|i| due[*i].0) else {
            return reads;
        };
        let (at, d) = due.remove(next);
        if at > ms {
            return reads;
        }
        h.advance(at - t);
        t = at;
        out = h.step(match d {
            Due::Timer(id) => Event::Timer { id },
            Due::Get(op, crate::core::S3For::Job) => Event::S3 {
                op,
                result: S3Result::LeaseGet(Err(crate::event::S3Failure("away".into()))),
            },
            Due::Get(op, _) => Event::S3 {
                op,
                result: S3Result::LeaseGet(Ok(lease(t).map(|l| (l, tag())))),
            },
        });
    }
    panic!("no end at {t} ms: {reads:?}");
}

/// A lease that has run out and that this node still does not get (a takeover
/// a rule holds back, an acquisition that fails): each look that changed
/// nothing doubles the wait for the next, up to four per ttl.
#[test]
fn a_look_that_leads_to_no_lease_is_repeated_ever_later() {
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 960, dir);
    let r = alone(&mut h, out, 100_000, 10, |_| Some(root_lease(end)));
    let late = r.requests.iter().filter(|t| **t >= 50_000).count();
    assert!((15..=20).contains(&late), "{late} looks in 5 ttl: {r:?}");
    assert!(r.requests.len() <= 40, "{} looks: {r:?}", r.requests.len());
    assert!(!r.claims.is_empty());
}

/// A lease renewed or taken since is a new matter: once it has run out too, it
/// is looked at again as soon and as often as the first.
#[test]
fn a_lease_that_changed_is_looked_at_soon_again() {
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 964, dir);
    let r = alone(&mut h, out, 100_000, 10, |t| {
        let mut l = root_lease(end);
        if t >= 50_000 {
            l.epoch = 2;
            l.expires_unix_ms += 60_000;
        }
        Some(l)
    });
    let seen = r.requests.iter().find(|t| **t >= 50_000).expect("looks");
    let due = seen + TTL_MS;
    let soon = r
        .requests
        .iter()
        .filter(|t| (due..due + 3_500).contains(*t))
        .count();
    assert!(soon >= 3, "{soon} looks from {due}: {r:?}");

    // Let go by its holder, it is free at once: no ttl to wait for.
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 966, dir);
    let r = alone(&mut h, out, 100_000, 10, |t| {
        let mut l = root_lease(end);
        l.released = t >= 50_000;
        Some(l)
    });
    let seen = *r.requests.iter().find(|t| **t >= 50_000).expect("looks");
    let soon = r
        .requests
        .iter()
        .filter(|t| (seen..seen + 3_500).contains(*t))
        .count();
    assert!(soon >= 3, "{soon} looks from {seen}: {r:?}");
}

/// Reads before the lease can have run out say nothing of a takeover that
/// fails: however many requests came meanwhile, the first look after the ttl
/// comes as soon.
#[test]
fn looks_before_the_ttl_is_over_do_not_put_the_next_one_off() {
    let (mut h, dir) = delegate_of_a_dead_root();
    let end = h.now.0 + TTL_MS as i64;
    for i in 0..5 {
        let out = lock(&mut h, 970 + i, dir);
        let (reads, _) = wait_out(&mut h, out, 0, |_| root_lease(end));
        assert_eq!(reads, vec![0], "request {i}");
        h.advance(1_800);
    }
    let out = lock(&mut h, 975, dir);
    let (reads, acquired) = wait_out(&mut h, out, 40_000, |_| root_lease(end));
    assert_eq!(acquired, Some(TTL_MS - 9_000), "lease reads at {reads:?}");
}

/// However long a rule held the takeover back, a lease that comes free is asked
/// for within a quarter of the ttl and one retry: one let go, and one of a new holder that
/// died after a single renewal.
#[test]
fn a_lease_that_comes_free_late_is_asked_for_soon() {
    let mut worst = [0; 2];
    for (new_holder, worst) in worst.iter_mut().enumerate() {
        for change in (30_000..60_000).step_by(700) {
            let (mut h, dir) = delegate_of_a_dead_root();
            let end = h.now.0 + TTL_MS as i64;
            let out = lock(&mut h, 980, dir);
            let r = alone(&mut h, out, 100_000, 10, |t| {
                let mut l = root_lease(end);
                if t >= change && new_holder == 1 {
                    l.epoch = 2;
                    l.expires_unix_ms += change as i64;
                } else if t >= change {
                    l.released = true;
                }
                Some(l)
            });
            // (A read under way at the change still shows the old lease.)
            let free = change + new_holder as u64 * TTL_MS;
            assert!(
                !r.claims.iter().any(|t| (change + 10..free).contains(t)),
                "asked for a live lease: {r:?}"
            );
            let asked = r.claims.iter().find(|t| **t >= free).expect("never asked");
            *worst = (*worst).max(asked - free);
        }
    }
    assert!(worst.iter().all(|w| *w <= TTL_MS / 4 + 500), "{worst:?}");
}

/// Any read that shows a changed lease ends the wait between two looks: here
/// one of the renewals of another grant, which come more often.
#[test]
fn a_lease_another_read_saw_change_is_looked_at_at_once() {
    for change in (30_000..40_000).step_by(700) {
        let (mut h, dir) = delegate_of_a_dead_root();
        grant_to_renew(&mut h, ROOT_INO, 200_000);
        let end = h.now.0 + TTL_MS as i64;
        let mut out = lock(&mut h, 981, dir);
        h.core.lock_arm_renew_tick(h.clk(), &h.meta, &mut out);
        let r = alone(&mut h, out, 60_000, 10, |t| {
            let mut l = root_lease(end);
            l.released = t >= change;
            Some(l)
        });
        let seen = 10 + r.renewals.iter().find(|t| **t >= change).expect("renews");
        let asked = r
            .claims
            .iter()
            .find(|t| **t >= change)
            .expect("never asked");
        assert!(*asked <= seen + 500, "seen {seen}, asked {asked}: {r:?}");
    }
}

/// A node that may take over no lease does not look at one for that. A
/// forward-only node may take one nobody holds any more
/// (`AuthorityMode::admit_acquire`: admitted, without asking a holder), and if
/// it did not look, its request would wait for ever behind a dead root.
#[test]
fn only_a_node_that_may_claim_looks_at_the_lease() {
    for (who, looks) in [
        ("forward-only", true),
        ("suspended", false),
        ("single writer", false),
        ("retired", false),
    ] {
        let (mut h, dir) = delegate_of_a_dead_root();
        match who {
            "forward-only" => h.core.mode.forward_only = true,
            "suspended" => h.core.mode.suspended = true,
            "single writer" => h.core.cfg.single_writer = true,
            _ => {}
        }
        let end = h.now.0 + TTL_MS as i64;
        let out = lock(&mut h, 961, dir);
        let r = alone(&mut h, out, 40_000, 10, |_| {
            let mut l = root_lease(end);
            if who == "retired" {
                l.retired = vec![3];
            }
            Some(l)
        });
        assert_eq!(r.requests.len() > 1, looks, "{who}: {r:?}");
        assert_eq!(!r.claims.is_empty(), looks, "{who}: {r:?}");
    }
}

/// A delegate cut off from its root, its window over and its subtree not taken
/// back: its client's request has no owner to ask, and the lease, read once,
/// tells nothing new until its ttl has passed. Read again at every answer
/// before, about once per round trip.
#[test]
fn a_request_at_a_delegate_whose_window_is_over_does_not_read_in_a_loop() {
    let (mut h, dir) = delegate_of_a_dead_root();
    h.core.dl.handed_back.clear();
    h.core.dl.mine.get_mut(&GEN).expect("installed").stopped = false;
    let start = h.now.0;
    let out = lock(&mut h, 962, dir);
    let r = alone(&mut h, out, 40_000, 10, |t| {
        Some(root_lease(start + t as i64 + TTL_MS as i64))
    });
    assert!(
        (1..=8).contains(&r.requests.len()),
        "{} reads in 40 s, first {:?}",
        r.requests.len(),
        &r.requests[..r.requests.len().min(5)]
    );
    assert!(r.claims.is_empty(), "claimed a live root's lease: {r:?}");

    // The root is dead: found out as soon as the ttl is over.
    let (mut h, dir) = delegate_of_a_dead_root();
    h.core.dl.handed_back.clear();
    h.core.dl.mine.get_mut(&GEN).expect("installed").stopped = false;
    let end = h.now.0 + TTL_MS as i64;
    let out = lock(&mut h, 965, dir);
    let r = alone(&mut h, out, 40_000, 10, |_| Some(root_lease(end)));
    let first = *r.claims.first().expect("nobody took over");
    assert!((TTL_MS..TTL_MS + 1_000).contains(&first), "{r:?}");
}

/// A grant of this node's on `ino` that has just run out under a program's
/// lock, its I/O parked for a late renewal.
fn lapsing_grant(h: &mut Harness, ino: Ino) {
    h.meta.locks().set_lapse_park_ms(60_000);
    grant_to_renew(h, ino, 1);
    h.advance(10);
    assert!(h.meta.locks().lapse_pending(ino, h.clk()));
}

/// A grant of this node's on `ino` under a program's lock, due to be renewed
/// and good for another `left_ms`.
fn grant_to_renew(h: &mut Harness, ino: Ino, left_ms: u64) {
    let now = h.clk();
    let held = HeldGrant {
        id: GrantId { node: 1, seq: 5 },
        mode: LockMode::Exclusive,
        until: now.honour.plus(left_ms),
        renew_at: now.honour,
        owner: 1,
        recalled: false,
        position: Default::default(),
        renewing: None,
        releasing: false,
        first_use: false,
        idle_since: None,
        installed: now.honour,
        lapsing: None,
        written: false,
        route: None,
        turns: 0,
        laundered: None,
        relaunders: 0,
    };
    h.meta.locks().install_held(ino, held);
    let local = LocalLock {
        owner: 9,
        pid: 1,
        pid_start: 0,
        write: true,
        start: 0,
        end: u64::MAX,
    };
    h.meta.locks().local_set(ino, local, now);
}

/// The renewals of a grant whose root cannot be reached read the lease ever
/// later, up to a forward's timeout: at every answer before.
#[test]
fn renewals_without_an_owner_do_not_read_the_lease_in_a_loop() {
    let (mut h, dir) = delegate_of_a_dead_root();
    lapsing_grant(&mut h, dir);
    let start = h.now.0;
    let mut out = Vec::new();
    h.core.lock_arm_renew_tick(h.clk(), &h.meta, &mut out);
    let r = alone(&mut h, out, 10_000, 10, |t| {
        Some(root_lease(start + t as i64 + TTL_MS as i64))
    });
    assert!(
        (10..=30).contains(&r.renewals.len()),
        "{} reads in 10 s",
        r.renewals.len()
    );
    assert!(r.renewals[1] < 200, "the second waits: {:?}", r.renewals);

    // A grant still good, due since: between the reads the tick keeps to the
    // owner-poll cadence.
    let (mut g, dir) = delegate_of_a_dead_root();
    grant_to_renew(&mut g, dir, 60_000);
    let start = g.now.0;
    let mut out = Vec::new();
    g.core.lock_arm_renew_tick(g.clk(), &g.meta, &mut out);
    let w = alone(&mut g, out, 10_000, 10, |t| {
        Some(root_lease(start + t as i64 + TTL_MS as i64))
    });
    assert!((5..=30).contains(&w.renewals.len()), "{:?}", w.renewals);
    assert!(w.steps < 500, "{} steps in 10 s", w.steps);

    // An owner is found and asked, never answers and is out of reach too: the
    // lease is read soon again, as at first.
    let now = h.clk();
    h.core.dl.handed_back.insert(GEN, (2, now.wait, true));
    let mut out = Vec::new();
    h.core.on_lock_renew_tick(now, &h.meta, &mut out);
    assert!(
        sends(&out)
            .iter()
            .any(|(to, m)| *to == 2 && matches!(m, PeerMsg::LockRenew { .. })),
        "{out:?}"
    );
    h.core.note_p2p_result(now, 2, false);
    let start = h.now.0;
    let r = alone(&mut h, out, 1_000, 10, |t| {
        Some(root_lease(start + t as i64 + TTL_MS as i64))
    });
    assert!(r.renewals.len() >= 3, "{:?}", r.renewals);
}

/// A request behind a lapsing grant looks at the lease also when this node
/// names no root, and when the root it names has let the lease go: another node
/// in reach, or this node itself (an epoch's flush gave the lease back).
#[test]
fn a_lock_request_behind_a_lapsing_grant_takes_a_lease_that_is_free() {
    for root in [None, Some(2), Some(3)] {
        let (mut h, dir) = delegate_of_a_dead_root();
        let mut free = root_lease(h.now.0 + TTL_MS as i64);
        free.released = true;
        h.core.lease.cached_holder = root;
        if let Some(root) = root {
            free.holder = root;
            let now = h.clk();
            h.core.lease.observe(now, Some(&(free.clone(), tag())));
            assert!(h.core.lease.claimable_observed(now, &h.core.cfg));
        }
        lapsing_grant(&mut h, dir);
        let out = lock(&mut h, 963, dir);
        // (No root named: there is no lease at all.)
        let r = alone(&mut h, out, 5_000, 10, |_| root.map(|_| free.clone()));
        assert!(!r.claims.is_empty(), "root {root:?}: {r:?}");
        assert!(r.requests.len() <= 5, "root {root:?}: {r:?}");
    }
}

/// While a failed write keeps this node from minting any grant, the lease is of
/// no use to its request: the epoch's flush gives it back.
#[test]
fn an_epoch_flush_releases_the_lease_a_node_that_mints_nothing_waits_for() {
    let (h, _) = flush_round(|h| {
        h.core.lk_set_cover_unwritten_for_test(true);
        Some(ROOT_INO)
    });
    assert!(h.core.lk_cover_unwritten_for_test());
    assert!(h.core.lease.releasing, "kept without a use");
}
