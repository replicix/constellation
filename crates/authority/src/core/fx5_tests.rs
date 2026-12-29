//! FX-5: the epoch hold's transfer numbers, through the real paths of
//! several cores (one `Harness` per node, their sends carried by hand).
//!
//! A child of `tests` (it uses its `Harness` and helpers).

use super::*;
use crate::core::hold::Adopt;
use crate::core::{CloseWaits, HoldRecord, Reclaim};
use crate::event::{Carrier, HoldOffer, OfferKind, S3Failure, XferNo};
use crate::replica::{hold_faults, GateFact};
use constellation_meta::BackupTx;

/// Epoch members 1..=N, node 1 the carrier and the first hold owner.
struct Cluster {
    hs: Vec<Harness>,
    key: Carrier,
    members: Vec<NodeId>,
    ops: u64,
}

/// The faults are per thread: clear them whatever a test does.
struct Faults;
impl Faults {
    fn read(on: bool) {
        hold_faults::READ.with(|c| c.set(on));
    }
    fn write(on: bool) {
        hold_faults::WRITE.with(|c| c.set(on));
    }
    /// The write reaches the store, then fails (the sync failed).
    fn lands(on: bool) {
        hold_faults::WRITE_LANDS.with(|c| c.set(on));
    }
}
impl Drop for Faults {
    fn drop(&mut self) {
        Faults::read(false);
        Faults::write(false);
        Faults::lands(false);
        hold_faults::MEANWHILE.with(|c| c.set(None));
        hold_faults::AFTER_A_LOOK.with(|c| c.set(None));
        hold_faults::AFTER_THE_LAST_LOOK.with(|c| c.set(None));
        hold_faults::AFTER_DURABLE.with(|c| c.set(None));
        hold_faults::AFTER_A_TENURE.with(|c| c.set(None));
    }
}

impl Cluster {
    /// The epoch of `members` (ids 1..=N) reported active at every node:
    /// node 1 holds the carried lease and so the hold; the others know it
    /// as the holder.
    fn new(members: &[NodeId]) -> Self {
        let mut hs: Vec<Harness> = members.iter().map(|n| Harness::new(*n)).collect();
        hs[0].hold(1, None);
        let lease = hs[0].core.lease.held.as_ref().unwrap().0.clone();
        let key = carrier_of(&lease);
        let mut c = Cluster {
            hs,
            key,
            members: members.to_vec(),
            ops: 100,
        };
        for id in members {
            c.report(*id, true, true, false);
        }
        for h in c.hs.iter_mut().skip(1) {
            h.core.lease.cached_holder = Some(1);
        }
        c
    }

    fn node(&mut self, id: NodeId) -> &mut Harness {
        &mut self.hs[id as usize - 1]
    }

    fn report_event(
        &self,
        carrier: Option<Carrier>,
        open: bool,
        active: bool,
        frozen: bool,
    ) -> Event {
        Event::Control {
            op: OpId(1 << 40),
            req: Control::Epoch {
                epoch_id: None,
                open,
                active,
                frozen,
                flushing: false,
                base: 0,
                members: self.members.clone(),
                carrier,
                stale_below: 1,
            },
        }
    }

    fn report(&mut self, id: NodeId, open: bool, active: bool, frozen: bool) -> Vec<Action> {
        let ev = self.report_event(Some(self.key), open, active, frozen);
        self.node(id).step(ev)
    }

    fn rec(&self, id: NodeId) -> Option<HoldRecord> {
        self.hs[id as usize - 1].meta.epoch_hold_record().unwrap()
    }

    /// The nodes whose core holds the epoch hold.
    fn holders(&self) -> Vec<NodeId> {
        self.members
            .iter()
            .copied()
            .filter(|n| self.hs[*n as usize - 1].core.lease.epoch_held())
            .collect()
    }

    fn op(&mut self) -> OpId {
        self.ops += 1;
        OpId(self.ops)
    }

    /// `taker` starts an acquisition: its `LeaseRequest` (target, request id).
    fn ask(&mut self, taker: NodeId) -> (NodeId, OpId) {
        let op = self.op();
        let out = self.node(taker).step(Event::Control {
            op,
            req: Control::Acquire,
        });
        lease_request(&out).unwrap_or_else(|| panic!("node {taker} sent no epoch request: {out:?}"))
    }

    /// `giver` serves `taker`'s request `req` (its `applied` at the log's head).
    fn serve(&mut self, giver: NodeId, taker: NodeId, req: OpId) -> Vec<Action> {
        let applied = Replica::applied_seq(&self.node(taker).meta).unwrap_or(0);
        self.node(giver).step(Event::Peer {
            from: taker,
            msg: PeerMsg::LeaseRequest {
                req,
                epoch_applied: Some(applied),
            },
        })
    }

    /// `taker` hears `answer` from `giver` to `req`.
    fn hear(
        &mut self,
        taker: NodeId,
        giver: NodeId,
        req: OpId,
        answer: HandoffAnswer,
    ) -> Vec<Action> {
        self.node(taker).step(Event::Peer {
            from: giver,
            msg: PeerMsg::LeaseHandoff { req, answer },
        })
    }

    /// One exchange: `taker` asks, `giver` answers. `lost`: the answer never
    /// arrives (the requester's request timed out first). The answer given.
    fn exchange(&mut self, taker: NodeId, giver: NodeId, lost: bool) -> HandoffAnswer {
        let (to, req) = self.ask(taker);
        assert_eq!(to, giver, "the request went to node {to}");
        let out = self.serve(giver, taker, req);
        let answer = answer_to(&out, taker).unwrap_or_else(|| panic!("no answer: {out:?}"));
        if lost {
            self.node(taker).step(Event::PeerFailed {
                req,
                to: giver,
                outage: false,
            });
        } else {
            self.hear(taker, giver, req, answer);
        }
        answer
    }

    fn offer(&self, n: u32, kind: OfferKind) -> HoldOffer {
        HoldOffer {
            key: self.key,
            n: XferNo(n),
            kind,
        }
    }

    fn held(&self, n: u32, at: Epoch) -> HoldRecord {
        HoldRecord::Held {
            key: self.key,
            n: XferNo(n),
            at,
        }
    }

    fn given(&self, n: u32, to: NodeId) -> HoldRecord {
        HoldRecord::Given {
            key: self.key,
            n: XferNo(n),
            to,
        }
    }

    fn ended(&self, n: u32, reclaim: Reclaim) -> HoldRecord {
        HoldRecord::Ended {
            key: self.key,
            n: XferNo(n),
            reclaim,
        }
    }

    /// Restart `id` from its replica (the same store), the epoch not yet
    /// reported.
    fn restart(&mut self, id: NodeId) {
        let h = self.node(id);
        h.core = Core::new(h.core.cfg.clone());
        let (now, mut out) = (h.clk(), Vec::new());
        h.core.start(now, &h.meta, &mut out);
        h.core.lease.cached_holder = Some(1);
    }
}

fn lease_request(out: &[Action]) -> Option<(NodeId, OpId)> {
    sends(out).into_iter().find_map(|(to, m)| match m {
        PeerMsg::LeaseRequest {
            req,
            epoch_applied: Some(_),
        } => Some((to, *req)),
        _ => None,
    })
}

fn answer_to(out: &[Action], to: NodeId) -> Option<HandoffAnswer> {
    sends(out).into_iter().find_map(|(n, m)| match m {
        PeerMsg::LeaseHandoff { answer, .. } if n == to => Some(*answer),
        _ => None,
    })
}

fn is_hold(answer: &HandoffAnswer, n: u32, kind: OfferKind) -> bool {
    matches!(answer, HandoffAnswer::Hold(o) if o.n == XferNo(n) && o.kind == kind)
}

fn declined(answer: &HandoffAnswer) -> bool {
    matches!(answer, HandoffAnswer::Declined { .. })
}

fn poll(h: &mut Harness) -> Vec<Action> {
    let id = h.core.poll_timer.expect("no poll armed");
    h.step(Event::Timer { id })
}

/// T1: the give persists its record before the answer leaves, and only
/// goes to a member of the epoch; a failed write declines and keeps the hold.
#[test]
fn a_give_persists_its_record_before_the_answer() {
    let mut c = Cluster::new(&[1, 2]);
    assert_eq!(
        c.rec(1),
        Some(c.held(0, 1)),
        "the carrier's adoption is a record"
    );
    let (to, req) = c.ask(2);
    assert_eq!(to, 1);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 1, OfferKind::Transfer), "{answer:?}");
    assert_eq!(c.rec(1), Some(c.given(1, 2)), "persisted with the let-go");
    assert!(!c.node(1).core.lease.epoch_held());
    assert_eq!(c.node(1).core.stats.handoffs_served, 1);

    // A failed write: declined, the hold kept, the record unchanged.
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    Faults::write(true);
    let out = c.serve(1, 2, req);
    Faults::write(false);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    assert_eq!(c.node(1).core.stats.epoch_hold_give_persist_failed, 1);

    // An asker that is no member: declined (G4).
    let mut c = Cluster::new(&[1, 2]);
    let out = c.node(1).step(Event::Peer {
        from: 3,
        msg: PeerMsg::LeaseRequest {
            req: OpId(9),
            epoch_applied: Some(0),
        },
    });
    assert!(declined(&answer_to(&out, 3).unwrap()), "{out:?}");
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_not_member, 1);
}

/// T2 (M1 shape 1): the answer of a hand-back is lost; the former giver
/// asks again and is re-offered the same number, which it takes.
#[test]
fn a_lost_hand_back_is_taken_by_the_former_giver() {
    let mut c = Cluster::new(&[1, 2]);
    assert!(is_hold(&c.exchange(2, 1, false), 1, OfferKind::Transfer));
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(
        c.rec(2),
        Some(c.held(1, 1 + 1)),
        "a transferee journals at the next epoch"
    );
    // 1 asks 2 for the hold back: 2 gives n = 2, the answer is lost.
    c.node(1).core.lease.cached_holder = Some(2);
    let answer = c.exchange(1, 2, true);
    assert!(is_hold(&answer, 2, OfferKind::Transfer), "{answer:?}");
    assert_eq!(c.holders(), Vec::<NodeId>::new(), "nobody holds");
    assert_eq!(c.rec(2), Some(c.given(2, 1)));
    assert_eq!(c.rec(1), Some(c.given(1, 2)));
    assert_eq!(c.node(1).core.stats.epoch_hold_answers_dropped, 0);
    // 1 asks again: 2's record re-offers 2, and 1 takes it.
    let answer = c.exchange(1, 2, false);
    assert!(is_hold(&answer, 2, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![1]);
    assert_eq!(c.rec(1), Some(c.held(2, 1)));
    assert_eq!(c.node(2).core.stats.epoch_hold_reoffers, 1);
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_taken, 1);
    assert_eq!(c.node(1).core.stats.epoch_hold_transfers_taken, 0);
}

/// T4 (shape 5): three members. A stale re-offer from a former holder is
/// refused (the asker has passed it), and a give lost on the way is
/// re-offered and taken by its recipient only. Exactly one holder at every step.
#[test]
fn three_members_a_stale_reoffer_is_refused() {
    let mut c = Cluster::new(&[1, 2, 3]);
    c.exchange(2, 1, false);
    c.node(3).core.lease.cached_holder = Some(2);
    c.exchange(3, 2, false);
    assert_eq!(c.holders(), vec![3]);
    // 2 asks 1 (rotation is not the subject): 1's record Given{1, 2} re-offers 1.
    c.node(2).core.lease.cached_holder = Some(1);
    let (to, req) = c.ask(2);
    assert_eq!(to, 1);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    c.hear(2, 1, req, answer);
    assert_eq!(c.holders(), vec![3], "the stale offer was taken");
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_stale, 1);
    assert_eq!(c.rec(2), Some(c.given(2, 3)), "a refusal changes no record");
    // 3 gives n = 3 to 2, lost; re-offered and taken by 2 only.
    c.node(2).core.lease.cached_holder = Some(3);
    let answer = c.exchange(2, 3, true);
    assert!(is_hold(&answer, 3, OfferKind::Transfer));
    assert_eq!(c.holders(), Vec::<NodeId>::new());
    // (The request that got no answer moved the rotation on; the giver's
    // nudge names the giver again.)
    let answer = c.recover(3, 2);
    assert!(is_hold(&answer, 3, OfferKind::Reoffer));
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.rec(2), Some(c.held(3, 2)));
    assert_eq!(
        c.rec(1),
        Some(c.given(1, 2)),
        "the stale giver's record is left alone"
    );
}

/// T5 (shape 4): crossing re-offers: records G: Given{3, R}, R: Given{2, G}.
/// R takes 3, G refuses 2: exactly one holder.
#[test]
fn crossing_reoffers_are_taken_once() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false); // 1 -> 2 (1)
    c.node(1).core.lease.cached_holder = Some(2);
    c.exchange(1, 2, false); // 2 -> 1 (2)
    c.node(2).core.lease.cached_holder = Some(1);
    c.exchange(2, 1, true); // 1 -> 2 (3), lost
    assert_eq!(c.rec(1), Some(c.given(3, 2)));
    assert_eq!(c.rec(2), Some(c.given(2, 1)));
    assert!(c.holders().is_empty());
    // Both ask in the same step: the requests cross.
    c.node(1).core.lease.cached_holder = Some(2);
    let (_, req1) = c.ask(1);
    let (_, req2) = c.ask(2);
    let out_from_2 = c.serve(2, 1, req1);
    let out_from_1 = c.serve(1, 2, req2);
    let a_to_1 = answer_to(&out_from_2, 1).unwrap();
    let a_to_2 = answer_to(&out_from_1, 2).unwrap();
    assert!(is_hold(&a_to_1, 2, OfferKind::Reoffer), "{a_to_1:?}");
    assert!(is_hold(&a_to_2, 3, OfferKind::Reoffer), "{a_to_2:?}");
    c.hear(1, 2, req1, a_to_1);
    c.hear(2, 1, req2, a_to_2);
    assert_eq!(c.holders(), vec![2], "exactly one holder");
    assert_eq!(c.rec(2), Some(c.held(3, 2)));
    assert_eq!(c.rec(1), Some(c.given(3, 2)));
    assert_eq!(c.node(1).core.stats.epoch_hold_offers_refused_stale, 1);
}

/// A taker with an acquisition waiting at `req` (the answer is made by hand).
fn waiting(c: &mut Cluster, taker: NodeId, giver: NodeId) -> OpId {
    c.node(taker).core.lease.cached_holder = Some(giver);
    let (to, req) = c.ask(taker);
    assert_eq!(to, giver);
    req
}

/// T7: a hold answer, of either kind, is refused outside an active epoch of
/// the taker, from a non-member, for another key.
#[test]
fn a_hold_answer_is_refused_outside_an_active_epoch() {
    for kind in [OfferKind::Transfer, OfferKind::Reoffer] {
        // (a) the epoch closed, (b) froze, (c) was replaced.
        for (label, open, active, frozen) in [
            ("closed", false, false, false),
            ("frozen", true, false, true),
            ("replaced", true, false, false),
        ] {
            let mut c = Cluster::new(&[1, 2]);
            let req = waiting(&mut c, 2, 1);
            c.report(2, open, active, frozen);
            assert!(
                c.node(2).core.job().is_none(),
                "{label}: the report ends the acquisition waiting for the hold"
            );
            c.hear(2, 1, req, HandoffAnswer::Hold(c.offer(1, kind)));
            assert!(
                c.node(2).core.lease.epoch_hold().is_none(),
                "{label} {kind:?}"
            );
            assert_eq!(c.rec(2), None, "{label} {kind:?}");
            let s = c.node(2).core.stats;
            assert_eq!(
                s.epoch_hold_offers_refused_closed + s.epoch_hold_answers_dropped,
                1,
                "{label} {kind:?}: refused by cause"
            );
        }
        // (f) the take checks the epoch itself, whether or not a report
        // ended the acquisition first.
        let mut c = Cluster::new(&[1, 2]);
        let req = waiting(&mut c, 2, 1);
        c.node(2).core.epoch.frozen = true;
        c.hear(2, 1, req, HandoffAnswer::Hold(c.offer(1, kind)));
        assert!(!c.node(2).core.lease.epoch_held(), "(f) {kind:?}");
        assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_closed, 1);
        // (d) from a node that is no member of the epoch.
        let mut c = Cluster::new(&[1, 2]);
        let req = waiting(&mut c, 2, 1);
        c.hear(2, 3, req, HandoffAnswer::Hold(c.offer(1, kind)));
        assert!(!c.node(2).core.lease.epoch_held(), "{kind:?}");
        assert_eq!(c.rec(2), None);
        assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_not_member, 1);
        // (e) for another carried key.
        let mut c = Cluster::new(&[1, 2]);
        let req = waiting(&mut c, 2, 1);
        let other = HoldOffer {
            key: Carrier {
                expires_unix_ms: c.key.expires_unix_ms + 1,
                ..c.key
            },
            n: XferNo(1),
            kind,
        };
        c.hear(2, 1, req, HandoffAnswer::Hold(other));
        assert!(!c.node(2).core.lease.epoch_held(), "{kind:?}");
        assert_eq!(c.rec(2), None);
        assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_key, 1);
    }
}

/// T7 (the original transfer, red on main): the take checks the epoch, not
/// only the phase: a plain transfer answer that reaches a requester whose
/// epoch has closed is not taken.
#[test]
fn a_transfer_answer_after_the_epoch_closed_is_not_taken() {
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 1, OfferKind::Transfer));
    c.report(2, false, false, false);
    c.hear(2, 1, req, answer);
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(c.rec(2), None);
    assert_eq!(c.node(2).core.stats.epoch_hold_transfers_taken, 0);
}

/// T10: a taker that restarts restores its hold from the record, at the
/// epoch it journals under; the giver's re-offer of that number is refused.
#[test]
fn a_restarted_taker_restores_its_hold() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    c.restart(2);
    assert!(
        !c.node(2).core.lease.epoch_held(),
        "not before its epoch is reported"
    );
    c.report(2, true, true, false);
    assert!(
        c.node(2).core.lease.epoch_held(),
        "restored from the record"
    );
    assert_eq!(
        c.node(2).core.lease.epoch_hold(),
        Some(2),
        "at the epoch it journals under"
    );
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    assert_eq!(
        c.node(2).meta.holder_epoch(),
        2,
        "captures under the restored hold"
    );
    assert_eq!(c.holders(), vec![2]);
}

/// T11: duplicate and late answers: the second copy of an answer finds no
/// acquisition (counted as dropped); a stale offer for a fresh acquisition
/// is refused; one adoption in all.
#[test]
fn duplicate_and_late_answers_are_taken_once() {
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    c.hear(2, 1, req, answer);
    assert_eq!(c.holders(), vec![2]);
    c.hear(2, 1, req, answer);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(1, OfferKind::Reoffer)),
    );
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.node(2).core.stats.epoch_hold_answers_dropped, 2);
    assert_eq!(c.node(2).core.stats.epoch_hold_transfers_taken, 1);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    // 2 hands it back (1 takes n = 2); a late copy of 1 for a fresh
    // acquisition of 2 is refused as stale.
    c.node(1).core.lease.cached_holder = Some(2);
    c.exchange(1, 2, false);
    assert_eq!(c.holders(), vec![1]);
    let req = waiting(&mut c, 2, 1);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(1, OfferKind::Reoffer)),
    );
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_stale, 1);
    assert_eq!(c.holders(), vec![1]);
}

/// T12: a take whose record fails to write is declined; once the store
/// works the giver's re-offer is taken.
#[test]
fn a_take_whose_record_fails_is_declined() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    Faults::write(true);
    c.hear(2, 1, req, answer);
    Faults::write(false);
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(c.rec(2), None);
    assert_eq!(c.node(2).core.stats.epoch_hold_take_persist_failed, 1);
    assert!(c.node(2).core.job().is_none(), "the acquisition ended");
    let answer = c.exchange(2, 1, false);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
}

/// T15: an unreadable record (a read error, and a garbage value) blocks
/// every transition; readable at a later event it resumes.
#[test]
fn an_unreadable_hold_record_blocks_every_transition() {
    let _faults = Faults;
    for garbage in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        c.exchange(2, 1, false);
        assert_eq!(c.holders(), vec![2]);
        // Node 2 restarts onto an unreadable record.
        if garbage {
            c.node(2).meta.kv_set("epoch_hold_rec", "garbage").unwrap();
        } else {
            Faults::read(true);
        }
        c.restart(2);
        c.report(2, true, true, false);
        assert!(
            !c.node(2).core.lease.epoch_held(),
            "restored an unreadable record"
        );
        assert!(c.node(2).core.stats.epoch_hold_record_unreadable >= 1);
        // It gives nothing, re-offers nothing, takes nothing.
        let out = c.node(2).step(Event::Peer {
            from: 1,
            msg: PeerMsg::LeaseRequest {
                req: OpId(77),
                epoch_applied: Some(0),
            },
        });
        assert!(declined(&answer_to(&out, 1).unwrap()), "{out:?}");
        c.hear(
            2,
            1,
            OpId(78),
            HandoffAnswer::Hold(c.offer(2, OfferKind::Transfer)),
        );
        assert!(!c.node(2).core.lease.epoch_held());
        // (T5: an offer to an acquisition that waits for it is declined too.)
        let (_, req) = c.ask(2);
        c.hear(
            2,
            1,
            req,
            HandoffAnswer::Hold(c.offer(2, OfferKind::Transfer)),
        );
        assert!(
            !c.node(2).core.lease.epoch_held(),
            "took on an unreadable record"
        );
        assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_record, 1);
        // Readable again at a later event: it resumes (restores).
        if garbage {
            let rec = c.held(1, 2);
            c.node(2)
                .meta
                .persist_epoch_hold_record(Some(&rec))
                .unwrap();
        } else {
            Faults::read(false);
        }
        poll(c.node(2));
        c.report(2, true, true, false);
        assert!(
            c.node(2).core.lease.epoch_held(),
            "garbage {garbage}: not resumed"
        );
        assert_eq!(c.rec(2), Some(c.held(1, 2)));
    }
}

/// T18: a re-offer is declined by cause, each counted once.
#[test]
fn a_reoffer_is_declined_by_cause() {
    // The giver 1 gave n = 1 to 2 (lost): its record re-offers to 2 only.
    let setup = || {
        let mut c = Cluster::new(&[1, 2, 3]);
        c.exchange(2, 1, true);
        c
    };
    // journal unreadable (R8)
    let mut c = setup();
    c.node(1).meta.fail_journal_emptiness_reads_for_tests(1);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert_eq!(
        c.node(1)
            .core
            .stats
            .epoch_hold_reoffers_declined_journal_err,
        1
    );
    // applied behind the giver's head
    let mut c = setup();
    c.node(1).core.ship.head_seq = 5;
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_declined_behind, 1);
    // a requester that is not the recorded recipient (R4): declined, no count of a reoffer
    let mut c = setup();
    let out = c.node(1).step(Event::Peer {
        from: 3,
        msg: PeerMsg::LeaseRequest {
            req: OpId(9),
            epoch_applied: Some(0),
        },
    });
    assert!(declined(&answer_to(&out, 3).unwrap()), "{out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 0);
    // not an active epoch (R2)
    let mut c = setup();
    c.report(1, true, false, true);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_declined_state, 1);
    // a recipient that is no longer a member (R6, a named assertion)
    let mut c = setup();
    let ev = Event::Control {
        op: OpId(1 << 40),
        req: Control::Epoch {
            epoch_id: None,
            open: true,
            active: true,
            frozen: false,
            flushing: false,
            base: 0,
            members: vec![1, 3],
            carrier: Some(c.key),
            stale_below: 1,
        },
    };
    c.node(1).step(ev);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "R6: {out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 0);
    assert_eq!(
        c.node(1).core.stats.epoch_hold_reoffers_declined_not_member,
        1
    );
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_declined_state, 0);
    // a retired giver (R9, a named assertion)
    let mut c = setup();
    c.node(1).core.pr.retired = true;
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "R9: {out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 0);
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_declined_retired, 1);
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers_declined_state, 0);
    // the epoch carries another lease now (R5): declined
    let mut c = setup();
    let other = Carrier {
        node: 3,
        epoch: 1,
        expires_unix_ms: c.key.expires_unix_ms + 7,
    };
    let ev = c.report_event(Some(other), true, true, false);
    c.node(1).step(ev);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "R5: {out:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 0);
    assert_eq!(c.poll_nudge(1, 2), None, "N3: nudged for another lease");
    // and a clean re-offer for contrast
    let mut c = setup();
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(is_hold(&answer_to(&out, 2).unwrap(), 1, OfferKind::Reoffer));
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 1);
}

/// G6: a hold with an unshipped journal, or one whose emptiness cannot be
/// read, is not given; each cause is counted apart, and nothing changes.
#[test]
fn a_give_with_a_journal_is_declined_by_cause() {
    let mut c = Cluster::new(&[1, 2]);
    create_nowait(c.node(1), 1, "row");
    assert!(!Replica::journal_is_empty(&c.node(1).meta).unwrap());
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_journal, 1);
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    let mut c = Cluster::new(&[1, 2]);
    c.node(1).meta.fail_journal_emptiness_reads_for_tests(1);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_journal_err, 1);
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
}

/// G2 and G7 as named assertions: a frozen giver and a retired giver give
/// nothing (and write nothing).
#[test]
fn a_frozen_or_retired_holder_gives_nothing() {
    let mut c = Cluster::new(&[1, 2]);
    c.report(1, true, false, true);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "G2: {out:?}");
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    let mut c = Cluster::new(&[1, 2]);
    c.node(1).core.pr.retired = true;
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "G7: {out:?}");
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_retired, 1);
}

/// G8: the transfer numbers run out: declined, counted by its own cause.
#[test]
fn a_give_with_no_number_left_is_declined_by_cause() {
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.held(u32::MAX, 1);
    c.node(1)
        .meta
        .persist_epoch_hold_record(Some(&rec))
        .unwrap();
    c.node(1).core.pr.hold_rec = HoldRecState::Known(Some(rec));
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "G8: {out:?}");
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(rec), "nothing was written");
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_exhausted, 1);
}

/// A `Released` answer (the S3 handoff's) into an epoch-mode request is
/// refused: it cannot carry a hold.
#[test]
fn a_released_answer_into_an_epoch_request_is_refused() {
    let mut c = Cluster::new(&[1, 2]);
    let req = waiting(&mut c, 2, 1);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Released {
            epoch: 1,
            head_seq: Some(0),
        },
    );
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(c.rec(2), None);
    assert_eq!(c.node(2).core.stats.epoch_hold_released_refused, 1);
}

/// T13, both orders: the carrier is retired while the hold is in flight, and
/// the members abandon the epoch.
/// (a) the abandon is reported, then the late offer arrives: refused.
/// (b) the offer is taken, then the abandon is reported: the hold ends
/// (its record, `Ended`) in the step of the report, before any promise.
#[test]
fn the_carriers_retire_while_the_hold_is_in_flight_ends_the_epoch() {
    // (a)
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    c.report(2, false, false, false);
    c.hear(2, 1, req, answer);
    assert!(
        !c.node(2).core.lease.epoch_held(),
        "(a) a late offer was taken"
    );
    assert_eq!(c.rec(2), None);
    // (b)
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    c.hear(2, 1, req, answer);
    assert_eq!(c.holders(), vec![2]);
    c.report(2, false, false, false);
    assert!(
        !c.node(2).core.lease.epoch_held(),
        "(b) the hold outlived the epoch"
    );
    assert_eq!(
        c.rec(2),
        Some(c.ended(1, Reclaim::Settled)),
        "(b) its end is recorded"
    );
}

/// T14 (the review's not-verified item): a member that restarts with its
/// join gate persisted promises nothing before it relearns its open epoch
/// (`Meta::promise_issue` refuses while the gate stands).
#[test]
fn a_restarted_member_promises_nothing_before_it_relearns_its_epoch() {
    let mut c = Cluster::new(&[1, 2]);
    c.node(2).core.cfg.epoch_slack = 1;
    let now = c.node(2).clk();
    assert!(c.node(2).meta.promise_join_begin(now).unwrap(), "the gate");
    c.restart(2);
    c.node(2).core.cfg.epoch_slack = 1;
    assert!(
        !c.node(2).core.epoch.open,
        "the restarted core knows no epoch yet"
    );
    let key = lease_of(3, 4, c.node(2).now.0 - 10).renewal_key();
    let out = c.node(2).step(Event::Peer {
        from: 3,
        msg: PeerMsg::PromiseRequest { req: OpId(5), key },
    });
    assert!(
        matches!(
            sends(&out).as_slice(),
            [(3, PeerMsg::PromiseReply { granted: false, .. })]
        ),
        "{out:?}"
    );
    assert!(
        !s3_ops(&out)
            .iter()
            .any(|(_, r)| matches!(r, S3Op::HeartbeatPut { .. })),
        "a heartbeat was published: {out:?}"
    );
}

/// `epoch_probe_until_close`, stopped as soon as `stop` holds at a quiet
/// point (no job): S3 back, the polls run, a round probes. Whether the epoch
/// closed.
fn drive_until(
    h: &mut Harness,
    carrier: Carrier,
    object: Lease,
    stop: &dyn Fn(&Harness) -> bool,
) -> bool {
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let mut closed = false;
    for _ in 0..200 {
        let mut next = Vec::new();
        for action in std::mem::take(&mut out) {
            if stop(h) {
                return closed;
            }
            match action {
                Action::EpochClose { .. } => {
                    closed = true;
                    next.extend(h.step(epoch_report(carrier, false, false, false, true)));
                }
                Action::UploadDirtyChunks { op, .. } => next.extend(h.step(Event::UploadsDone {
                    op,
                    result: UploadResult::Done { held: 0 },
                })),
                Action::S3 { op, req } => {
                    let result = match req {
                        S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                        S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                        S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((object.clone(), tag())))),
                        S3Op::LeaseSwap { .. } => S3Result::LeasePut(Ok(tag())),
                        _ => continue,
                    };
                    next.extend(h.step(Event::S3 { op, result }));
                }
                Action::SetTimer {
                    id,
                    kind: TimerKind::Poll,
                    ..
                } => next.extend(h.step(Event::Timer { id })),
                _ => {}
            }
        }
        if stop(h) {
            break;
        }
        if next.is_empty() {
            break;
        }
        h.advance(20);
        out = next;
    }
    closed
}

/// T19: the close waits for its record. The `Ended{Owed}` write fails at the
/// probed round: no `EpochClose`, the hold kept (and the node silent); the
/// next probed round closes. The re-claim's settle writes `Ended{Settled}`.
#[test]
fn the_close_waits_for_its_record() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let object = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
    let carrier = c.key;
    Faults::write(true);
    let closed = drive_until(c.node(1), carrier, object.clone(), &|h| {
        h.core.stats.epoch_hold_end_persist_failed >= 1 && h.core.job().is_none()
    });
    assert!(!closed, "closed without its record");
    assert!(c.node(1).core.lease.epoch_held(), "the hold stays");
    assert!(!c.node(1).core.pr.flush_pending, "silent for nothing");
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    assert!(c.node(1).core.stats.epoch_hold_end_persist_failed >= 1);
    Faults::write(false);
    let (closed, reclaimed) = epoch_probe_until_close(c.node(1), carrier, object);
    assert!(closed, "the next probed round closes");
    assert!(reclaimed.is_some(), "and re-claims the carried lease");
    // The re-claim moved the lease: its settle wrote `Ended { Settled }`.
    assert_eq!(c.rec(1), Some(c.ended(0, Reclaim::Settled)));
}

/// An involuntary end whose `Ended` write fails: the record stays `Held`
/// while memory holds nothing, the node gives and takes nothing, and a
/// restart restores nothing. The persisted gate of each end: a deposition
/// (`lease_lost`), a release in a frozen epoch (`lease_released`), a vanish
/// (`epoch_owes_move`).
#[test]
fn an_involuntary_end_whose_record_fails_is_not_restored() {
    let _faults = Faults;
    // Deposition.
    let mut c = Cluster::new(&[1, 2]);
    let (now, mut out) = (c.node(1).clk(), Vec::new());
    let mine = c.node(1).core.lease.epoch().unwrap();
    let h1 = c.node(1);
    h1.core.deposed(now, 0, mine + 1, mine, &h1.meta, &mut out);
    Faults::write(true);
    poll(c.node(1));
    assert!(!c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)), "the end could not be written");
    assert!(c.node(1).core.stats.epoch_hold_end_persist_failed >= 1);
    // (while dirty it gives nothing)
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "{out:?}");
    Faults::write(false);
    assert!(
        Replica::lost_persisted(&c.hs[0].meta),
        "the gate: lease_lost"
    );
    c.restart(1);
    c.report(1, true, true, false);
    assert!(!c.node(1).core.lease.epoch_held(), "deposition: restored");
    poll(c.node(1));
    assert_eq!(
        c.rec(1),
        Some(c.ended(0, Reclaim::Settled)),
        "retried once the store works"
    );

    // A release in a frozen epoch.
    let mut c = Cluster::new(&[1, 2]);
    c.report(1, true, false, true);
    let release = handoff_release_in_flight(c.node(1));
    Faults::write(true);
    c.node(1).step(Event::S3 {
        op: release,
        result: S3Result::LeasePut(Ok(tag())),
    });
    assert!(!c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)), "the end could not be written");
    Faults::write(false);
    assert!(
        Replica::lease_released(&c.hs[0].meta).is_some(),
        "the gate: lease_released"
    );
    c.restart(1);
    c.report(1, true, true, false);
    assert!(
        !c.node(1).core.lease.epoch_held(),
        "frozen release: restored"
    );
    assert!(
        c.node(1).core.pr.owes_move.is_some(),
        "its move is owed instead"
    );

    // A vanish (a release given up in doubt wipes the hold).
    let mut c = Cluster::new(&[1, 2]);
    Faults::write(true);
    c.node(1).core.lease.release_local();
    let h1 = c.node(1);
    h1.core.owe_given_up_move(true, &h1.meta);
    poll(c.node(1));
    assert!(!c.node(1).core.lease.epoch_held());
    assert_eq!(c.rec(1), Some(c.held(0, 1)), "the end could not be written");
    Faults::write(false);
    assert!(
        Replica::epoch_owes_move(&c.hs[0].meta).is_some(),
        "the gate: epoch_owes_move"
    );
    c.restart(1);
    c.report(1, true, true, false);
    assert!(!c.node(1).core.lease.epoch_held(), "vanish: restored");
}

/// The node closes its epoch as the hold owner (the `Ended { Owed }` record
/// written, `EpochClose` sent), stopped before the re-claim lands.
fn close_the_epoch(c: &mut Cluster, id: NodeId) {
    let object = c.node(1).core.lease.held.as_ref().map(|(l, _)| l.clone());
    let object = object.unwrap_or_else(|| {
        // (The carried lease as S3 shows it.)
        let k = c.key;
        let mut l = lease_of(k.node, k.epoch, k.expires_unix_ms);
        l.holder = k.node;
        l
    });
    let carrier = c.key;
    let closed = drive_until(c.node(id), carrier, object, &|h| {
        matches!(h.core.hold_record(), Some(HoldRecord::Ended { .. })) && !h.core.epoch.open
    });
    assert!(closed, "node {id} did not close");
}

/// MUST 1 (seeds 166, 2236): after the node's own close, a report with the
/// epoch still open (no activation) does not hold it again.
#[test]
fn a_late_report_after_its_own_close_stays_not_held() {
    let mut c = Cluster::new(&[1, 2]);
    close_the_epoch(&mut c, 1);
    assert_eq!(c.rec(1), Some(c.ended(0, Reclaim::Owed)));
    assert!(!c.node(1).core.lease.epoch_held());
    c.report(1, true, false, false);
    c.report(1, true, false, true);
    assert!(
        !c.node(1).core.lease.epoch_held(),
        "held again beside the next holder"
    );
    assert_eq!(c.rec(1), Some(c.ended(0, Reclaim::Owed)));
    assert_eq!(c.node(1).core.stats.epoch_holds_adopted_late, 0);
}

/// MUST 1: the closed-carried activation re-holds at the same number, and
/// an offer at or below it is refused.
#[test]
fn a_closed_carried_rehold_keeps_its_number_and_refuses_a_stale_offer() {
    let mut c = Cluster::new(&[1, 2]);
    close_the_epoch(&mut c, 1);
    // (As if the hold had been taken back at number 3 before the close.)
    let rec = c.ended(3, Reclaim::Owed);
    c.node(1)
        .meta
        .persist_epoch_hold_record(Some(&rec))
        .unwrap();
    c.node(1).core.pr.hold_rec = HoldRecState::Known(Some(rec));
    // The epoch closes, then another activation carries the same lease.
    c.report(1, false, false, false);
    c.report(1, true, true, false);
    assert!(
        c.node(1).core.lease.epoch_held(),
        "the closed lease is held again"
    );
    assert_eq!(c.rec(1), Some(c.held(3, 1)), "the same number");
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 1);
    // It gives n = 4, then hears an offer of 3 (stale), refused.
    c.exchange(2, 1, false);
    assert_eq!(c.rec(1), Some(c.given(4, 2)));
    // (A restart: the close's round is still in flight in this fixture.)
    c.restart(1);
    c.report(1, true, true, false);
    c.node(1).core.lease.cached_holder = Some(2);
    let (_, req) = c.ask(1);
    c.hear(
        1,
        2,
        req,
        HandoffAnswer::Hold(c.offer(3, OfferKind::Reoffer)),
    );
    assert!(!c.node(1).core.lease.epoch_held());
    assert_eq!(c.node(1).core.stats.epoch_hold_offers_refused_stale, 1);
}

/// `close_the_epoch`, then the store says `rec` and the epoch closes for
/// the next activation (not yet reported).
fn close_the_epoch_with(c: &mut Cluster, rec: HoldRecord) {
    close_the_epoch(c, 1);
    c.node(1)
        .meta
        .persist_epoch_hold_record(Some(&rec))
        .unwrap();
    c.node(1).core.pr.hold_rec = HoldRecState::Known(Some(rec));
    c.report(1, false, false, false);
}

/// The node closed its epoch and its store says `rec`; then another
/// activation carries the same lease.
fn closed_carried_activation(c: &mut Cluster, rec: HoldRecord) {
    close_the_epoch_with(c, rec);
    assert!(c.node(1).core.lease.held.is_none(), "the close let go");
    c.report(1, true, true, false);
}

/// MUST 1 (a): a `Given` record of the carried lease forbids the re-hold
/// before the lease is touched: neither the hold nor the lease, and the
/// recipient's re-offer still works.
#[test]
fn a_closed_carried_activation_over_a_given_record_holds_nothing() {
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.given(4, 2);
    closed_carried_activation(&mut c, rec);
    assert!(!c.node(1).core.lease.epoch_held(), "the hold is held again");
    assert!(
        c.node(1).core.lease.held.is_none(),
        "the lease is held again"
    );
    assert_eq!(c.rec(1), Some(c.given(4, 2)));
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 0);
    assert!(c.node(1).core.pr.adopt_retry.is_none());
    // The recipient's later request is still re-offered the same number.
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 4, OfferKind::Reoffer), "{out:?}");
    assert_eq!(c.rec(1), Some(c.given(4, 2)));
}

/// MUST 1 (b): the `Held` write of the closed-carried re-hold fails: no
/// hold; the next poll (or the next report), with the store back, holds
/// again at the same number (not through the fresh path, which the `Ended`
/// record refuses).
#[test]
fn a_closed_carried_rehold_whose_write_fails_is_retried_at_the_same_number() {
    let _faults = Faults;
    for by_poll in [true, false] {
        let mut c = Cluster::new(&[1, 2]);
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        Faults::write(true);
        c.report(1, true, true, false);
        assert!(!c.node(1).core.lease.epoch_held(), "held without a record");
        assert_eq!(c.rec(1), Some(c.ended(3, Reclaim::Owed)));
        assert!(c.node(1).core.stats.epoch_hold_adopt_persist_failed >= 1);
        assert_eq!(c.node(1).core.pr.adopt_retry, Some(Adopt::ClosedCarried));
        Faults::write(false);
        if by_poll {
            let h = c.node(1);
            let (now, mut out) = (h.clk(), Vec::new());
            h.core.arm_poll(now, 0, &mut out);
            poll(h);
        } else {
            c.report(1, true, true, false);
        }
        assert!(
            c.node(1).core.lease.epoch_held(),
            "not re-held (poll {by_poll})"
        );
        assert_eq!(c.rec(1), Some(c.held(3, 1)), "at the same number");
        assert!(c.node(1).core.pr.adopt_retry.is_none());
    }
    // A pending retry does not outlive the epoch.
    let mut c = Cluster::new(&[1, 2]);
    c.node(1).core.pr.adopt_retry = Some(Adopt::ClosedCarried);
    c.report(1, false, false, false);
    assert!(
        c.node(1).core.pr.adopt_retry.is_none(),
        "cleared at the close"
    );
    // Nor an activation's (a `Given` record refuses every adoption, so
    // nothing but the activation itself clears it).
    c.node(1).core.pr.hold_rec = HoldRecState::Known(Some(c.given(4, 2)));
    c.node(1).core.pr.adopt_retry = Some(Adopt::ClosedCarried);
    assert!(!c.node(1).core.epoch.active);
    c.report(1, true, true, false);
    assert!(c.node(1).core.epoch.active);
    assert!(
        c.node(1).core.pr.adopt_retry.is_none(),
        "cleared at the activation"
    );
}

/// The epoch carries the lease that its close let go, and the hold of it is not
/// adopted: for now (its record cannot be written) or at all (`ack=s3`). The replica is
/// no tenure's until then, so a write gets no row, and no answer; it runs once the hold
/// is adopted.
#[test]
fn a_write_waits_for_the_hold_of_a_closed_carried_lease() {
    let _faults = Faults;
    for ack_s3 in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        c.node(1).core.cfg.ack_s3 = ack_s3;
        // (The closing round, whose request nobody answers here.)
        c.node(1).core.job = None;
        c.node(1).core.queued_jobs.clear();
        Faults::write(!ack_s3);
        c.report(1, true, true, false);
        let h = c.node(1);
        assert!(h.core.lease.held.is_some(), "vacuous: no lease");
        assert!(!h.core.lease.epoch_held(), "vacuous: the hold is adopted");
        assert!(h.core.lease.usable(h.clk(), &h.core.cfg), "vacuous: over");

        let rid = h.rid(71);
        let op = h.create("early");
        let mut out = h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        let theirs = Rid {
            node: 2,
            incarnation: 1,
            seq: 72,
        };
        let op = h.create("theirs");
        out.extend(h.step(forward(972, theirs, op, false)));
        let answered = |out: &[Action]| {
            out.iter().find_map(|a| match a {
                Action::Reply { rid: r, reply, .. } if *r == rid => Some(reply.clone()),
                _ => None,
            })
        };
        assert_eq!(answered(&out), None);
        for name in ["early", "theirs"] {
            assert!(h.meta.lookup(ROOT_INO, name).unwrap().is_none(), "{name}");
        }
        assert_eq!(
            h.meta.session().stats().refused_at_write,
            0,
            "sent too early"
        );
        if ack_s3 {
            continue;
        }

        Faults::write(false);
        c.report(1, true, true, false);
        let h = c.node(1);
        assert!(h.core.lease.epoch_held(), "not held again");
        assert!(!h.core.lease.fenced(), "the fence outlives the adoption");
        // S3 is still away; node 2 acknowledges what it is sent.
        let away = || S3Failure("away".into());
        let failed = |req: &S3Op| match req {
            S3Op::LeaseGet => S3Result::LeaseGet(Err(away())),
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Err(away().into())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Err(away())),
            S3Op::HeartbeatRead => S3Result::Heartbeats(Err(away())),
            other => panic!("no write of S3 is expected: {other:?}"),
        };
        let mut seen = 0;
        for _ in 0..50 {
            while seen < out.len() {
                let answer = match &out[seen] {
                    Action::S3 { op, req } => Some(Event::S3 {
                        op: *op,
                        result: failed(req),
                    }),
                    Action::Send {
                        to: 2,
                        msg: PeerMsg::StreamAhead { epoch, txs, .. },
                    } => txs.last().map(|tx| Event::Peer {
                        from: 2,
                        msg: PeerMsg::StreamAheadAck {
                            epoch: *epoch,
                            through: tx.last,
                        },
                    }),
                    _ => None,
                };
                out.extend(answer.into_iter().flat_map(|event| h.step(event)));
                seen += 1;
            }
            h.advance(200);
            let now = h.clk().wait;
            let due: Vec<TimerId> = h
                .core
                .timers
                .iter()
                .filter(|(_, (_, at))| matches!(at, TimerAt::Wait(w) if *w <= now))
                .map(|(id, _)| *id)
                .collect();
            for id in due {
                out.extend(h.step(Event::Timer { id }));
            }
        }
        assert!(h.meta.lookup(ROOT_INO, "early").unwrap().is_some());
        let reply = answered(&out);
        assert!(
            matches!(
                reply,
                Some(ClientReply::Outcome(MutateOutcome::Accepted { .. }))
            ),
            "{reply:?}"
        );
    }
}

/// S3 is back and the epoch stays open: a node says so after a lease TTL, and the one
/// that let the hold go and stopped before its close says that nobody holds it. Reads
/// may be some TTLs apart (a round's uploads); from before an outage they don't count.
#[test]
fn a_node_says_that_its_epoch_stays_open_with_s3_back() {
    for id in [1, 2] {
        let mut c = Cluster::new(&[1, 2]);
        let object = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
        let ended = c.ended(0, Reclaim::Owed);
        let meta = &c.node(1).meta;
        meta.persist_epoch_hold_record(Some(&ended)).unwrap();
        c.restart(1);
        c.report(1, true, true, false);
        assert!(!c.node(1).core.lease.epoch_held(), "premise");
        let (key, ttl) = (c.key, c.node(id).core.cfg.ttl_ms);
        let polls = |h: &mut Harness| drive_until(h, key, object.clone(), &|_| false);
        let hold_ended_here = id == 1;
        let waits = CloseWaits {
            carrier: 1,
            hold_ended_here,
        };
        // Twice: S3 is gone in between.
        for gap in [ttl, 2 * ttl] {
            let h = c.node(id);
            assert!(!polls(h), "closed");
            assert_eq!(h.core.epoch_close_waits(), None, "at once");
            h.advance(gap);
            assert!(!polls(h), "closed");
            assert_eq!(h.core.epoch_close_waits(), Some(waits));
            assert_eq!(h.core.writes_stopped().is_some(), hold_ended_here);
            h.advance(3 * ttl);
            c.report(id, true, true, false);
            let h = c.node(id);
            assert_eq!(h.core.epoch_close_waits(), None);
            assert_eq!(h.core.writes_stopped(), None);
        }
        // One read of the log that S3 does not answer ends it at once.
        let h = c.node(id);
        assert!(!polls(h), "closed");
        h.advance(ttl);
        assert!(!polls(h), "closed");
        assert!(h.core.epoch_close_waits().is_some());
        let mut out = Vec::new();
        h.core.start(h.clk(), &h.meta, &mut out);
        let mut unanswered = 0;
        while unanswered == 0 {
            let mut next = Vec::new();
            for action in std::mem::take(&mut out) {
                match action {
                    Action::S3 {
                        op,
                        req: S3Op::SegmentRun { .. },
                    } => {
                        unanswered += 1;
                        let result = S3Result::SegmentRun(Err(S3Failure("away".into()).into()));
                        next.extend(h.step(Event::S3 { op, result }));
                    }
                    Action::SetTimer {
                        id,
                        kind: TimerKind::Poll,
                        ..
                    } => {
                        next.extend(h.step(Event::Timer { id }));
                    }
                    _ => {}
                }
            }
            assert!(unanswered > 0 || !next.is_empty(), "vacuous: no probe");
            out = next;
        }
        assert_eq!(h.core.epoch_close_waits(), None);
        // The lease has moved on: the epoch closes.
        assert!(!polls(h), "closed");
        assert_eq!(h.core.epoch_close_waits(), None, "it counts anew");
        h.advance(ttl);
        assert!(!polls(h), "closed");
        assert!(h.core.epoch_close_waits().is_some());
        h.core.pr.adopt_retry = Some(Adopt::Fresh);
        assert_eq!(h.core.epoch_close_waits(), None, "it may take the hold yet");
        h.core.pr.adopt_retry = None;
        let mut later = object.clone();
        (later.holder, later.epoch) = (2, later.epoch + 1);
        assert!(drive_until(h, key, later, &|_| false), "not closed");
        assert_eq!(h.core.epoch_close_waits(), None);
    }
}

/// F1 (recheck 2): the `Held` write of a closed-carried re-hold fails after
/// the lease was adopted, and the epoch is replaced and activated again
/// still carrying the lease: the lease is held already, so the closed
/// claim is not found, and the retry must not be dropped (the fresh path
/// meets the `Ended` record and refuses: no hold until the epoch ends).
/// The write fault stays on through the replacement or not.
#[test]
fn a_closed_carried_rehold_whose_write_failed_is_kept_through_a_reactivation() {
    let _faults = Faults;
    for fault_through in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        Faults::write(true);
        c.report(1, true, true, false);
        assert!(
            c.node(1).core.lease.held.is_some(),
            "the closed lease was not adopted (the test is vacuous)"
        );
        assert!(!c.node(1).core.lease.epoch_held());
        assert_eq!(c.rec(1), Some(c.ended(3, Reclaim::Owed)));
        // The epoch is replaced (reported open and not active), then
        // activated again with the same carried lease.
        c.report(1, true, false, false);
        assert!(
            c.node(1).core.lease.held.is_some(),
            "the replacement let go"
        );
        if !fault_through {
            Faults::write(false);
        }
        c.report(1, true, true, false);
        if fault_through {
            assert!(!c.node(1).core.lease.epoch_held());
            Faults::write(false);
            let h = c.node(1);
            let (now, mut out) = (h.clk(), Vec::new());
            h.core.arm_poll(now, 0, &mut out);
            poll(h);
        }
        assert!(
            c.node(1).core.lease.epoch_held(),
            "no hold after the re-activation (fault through {fault_through})"
        );
        assert_eq!(c.rec(1), Some(c.held(3, 1)), "at the same number");
        assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 1);
    }
}

/// F2: the re-hold is counted when its `Held` write succeeded, not at the
/// adoption of the lease.
#[test]
fn a_closed_carried_rehold_is_counted_after_its_write() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.ended(3, Reclaim::Owed);
    close_the_epoch_with(&mut c, rec);
    Faults::write(true);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.held.is_some(), "vacuous: no lease");
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 0);
    Faults::write(false);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 1);
}

/// MUST 1: an unreadable record at the closed-carried activation fails
/// closed: neither hold nor lease, the epoch's move is owed.
#[test]
fn a_closed_carried_activation_over_an_unreadable_record_owes_its_move() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.ended(3, Reclaim::Owed);
    close_the_epoch_with(&mut c, rec);
    assert!(c.node(1).core.lease.held.is_none(), "the close let go");
    c.node(1).core.pr.hold_rec = HoldRecState::Unreadable;
    Faults::read(true);
    c.report(1, true, true, false);
    assert!(!c.node(1).core.lease.epoch_held());
    assert!(
        c.node(1).core.lease.held.is_none(),
        "the lease is held again"
    );
    assert!(c.node(1).core.pr.owes_move.is_some(), "the move is owed");
}

/// SHOULD 2 (deviation 3): an `Ended { Settled }` record re-holds too, at
/// its number.
#[test]
fn a_closed_carried_rehold_after_a_settled_end_keeps_its_number() {
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.ended(3, Reclaim::Settled);
    closed_carried_activation(&mut c, rec);
    assert!(c.node(1).core.lease.epoch_held(), "not held again");
    assert_eq!(c.rec(1), Some(c.held(3, 1)), "the same number");
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 1);
}

/// MUST 1: a crash between the `Ended { Owed }` write and the close's
/// effect: the restart does not re-hold, for the carrier and for a transferee.
#[test]
fn a_crash_after_the_owed_record_closes_without_re_holding() {
    // The carrier.
    let mut c = Cluster::new(&[1, 2]);
    close_the_epoch(&mut c, 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(!c.node(1).core.lease.epoch_held(), "carrier re-held");
    assert_eq!(c.rec(1), Some(c.ended(0, Reclaim::Owed)));
    // A transferee.
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    close_the_epoch(&mut c, 2);
    assert_eq!(c.rec(2), Some(c.ended(1, Reclaim::Owed)));
    c.restart(2);
    c.report(2, true, true, false);
    assert!(!c.node(2).core.lease.epoch_held(), "transferee re-held");
    assert_eq!(c.rec(2), Some(c.ended(1, Reclaim::Owed)));
}

/// R3, a named assertion: a node that holds re-offers nothing, whatever a
/// record might say.
#[test]
fn a_holder_re_offers_nothing() {
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.given(5, 2);
    let (_, req) = c.ask(2);
    let h1 = c.node(1);
    h1.core.pr.hold_rec = HoldRecState::Known(Some(rec));
    // (Not through a step: the end of an event checks the invariant.)
    let mut out = Vec::new();
    h1.core
        .on_lease_request(h1.clk(), 2, req, Some(0), &h1.meta, &mut out);
    let answer = answer_to(&out, 2).unwrap();
    assert!(declined(&answer), "{answer:?}");
    assert_eq!(c.node(1).core.stats.epoch_hold_reoffers, 0);
}

/// MUST 2: the keys of the earlier format are never read: a store that
/// still holds them (`epoch_hold` = "0" meant no hold) is not unreadable.
#[test]
fn the_old_keys_are_ignored() {
    let mut h = Harness::new(1);
    h.meta.kv_set("epoch_hold", "0").unwrap();
    h.meta.kv_set("epoch_hold_ended", "1:7:1").unwrap();
    h.core = Core::new(h.core.cfg.clone());
    let (now, mut out) = (h.clk(), Vec::new());
    h.core.start(now, &h.meta, &mut out);
    assert!(matches!(h.core.pr.hold_rec, HoldRecState::Known(None)));
    h.hold(1, None);
    let lease = h.core.lease.held.as_ref().unwrap().0.clone();
    h.step(epoch_report(carrier_of(&lease), true, true, false, false));
    assert!(h.core.lease.epoch_held(), "adopted: not stalled");
    assert_eq!(h.core.stats.epoch_hold_record_unreadable, 0);
}

// ---- the nudge ----

fn nudge_to(out: &[Action], to: NodeId) -> Option<(Carrier, XferNo)> {
    sends(out).into_iter().find_map(|(n, m)| match m {
        PeerMsg::EpochHoldNudge { key, n: no } if n == to => Some((*key, *no)),
        _ => None,
    })
}

impl Cluster {
    /// `giver` polls (its ordinary round): the nudge it sent to `to`, if any.
    fn poll_nudge(&mut self, giver: NodeId, to: NodeId) -> Option<(Carrier, XferNo)> {
        let h = self.node(giver);
        let mut out = Vec::new();
        // (The poll's handler itself: a round in flight leaves no timer.)
        h.core.on_poll(h.clk(), &h.meta, &mut out);
        nudge_to(&out, to)
    }

    /// `to` hears `giver`'s nudge: what it sends.
    fn hear_nudge(&mut self, to: NodeId, giver: NodeId, key: Carrier, n: XferNo) -> Vec<Action> {
        self.node(to).step(Event::Peer {
            from: giver,
            msg: PeerMsg::EpochHoldNudge { key, n },
        })
    }

    /// The whole recovery of a lost answer: `giver` polls, `to` asks, the
    /// giver re-offers, `to` hears it.
    fn recover(&mut self, giver: NodeId, to: NodeId) -> HandoffAnswer {
        let (key, n) = self
            .poll_nudge(giver, to)
            .unwrap_or_else(|| panic!("node {giver} sent no nudge"));
        let out = self.hear_nudge(to, giver, key, n);
        let (target, req) = lease_request(&out).unwrap_or_else(|| panic!("no ask: {out:?}"));
        assert_eq!(target, giver, "the nudge's giver is asked");
        let out = self.serve(giver, to, req);
        let answer = answer_to(&out, to).unwrap();
        self.hear(to, giver, req, answer);
        answer
    }
}

/// T6 (M2, shape 3): the answer is lost and nobody asks again (the
/// recipient is idle): the giver's round nudges it, its duty acquisition
/// asks the giver and takes the hold, and the epoch closes from there.
#[test]
fn an_idle_recipient_is_nudged_and_the_epoch_closes() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    assert!(c.holders().is_empty());
    assert!(c.node(2).core.job().is_none(), "the recipient is idle");
    let answer = c.recover(1, 2);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    assert_eq!(c.node(1).core.stats.epoch_hold_nudges, 1);
    // S3 is back: the new owner flushes and closes the epoch.
    let carrier = c.key;
    let mut object = lease_of(carrier.node, carrier.epoch, carrier.expires_unix_ms);
    object.holder = carrier.node;
    let closed = drive_until(c.node(2), carrier, object, &|h| {
        matches!(h.core.hold_record(), Some(HoldRecord::Ended { .. })) && !h.core.epoch.open
    });
    assert!(closed, "the epoch did not close");
    assert_eq!(c.rec(2), Some(c.ended(1, Reclaim::Owed)));
}

/// T3 (shape 2): a request that sat queued at the holder past its
/// requester's timeout is served late; the answer finds nobody; the
/// giver's round nudges, and the recovery is the same.
#[test]
fn a_stale_request_served_late_is_recovered_by_the_nudge() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    // 1 asks 2 for the hold back; 2 is paused; 1's request times out.
    c.node(1).core.lease.cached_holder = Some(2);
    let (_, req) = c.ask(1);
    c.node(1).step(Event::PeerFailed {
        req,
        to: 2,
        outage: false,
    });
    assert!(c.node(1).core.job().is_none());
    // 2 serves it later: it gives n = 2; the answer reaches a node with no
    // acquisition waiting for it.
    let out = c.serve(2, 1, req);
    let answer = answer_to(&out, 1).unwrap();
    assert!(is_hold(&answer, 2, OfferKind::Transfer));
    c.hear(1, 2, req, answer);
    assert_eq!(c.node(1).core.stats.epoch_hold_answers_dropped, 1);
    assert!(c.holders().is_empty());
    // 2's round nudges 1; 1 asks 2 and takes.
    let answer = c.recover(2, 1);
    assert!(is_hold(&answer, 2, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![1]);
    assert_eq!(c.rec(1), Some(c.held(2, 1)));
}

/// T8: a frozen giver re-offers nothing and nudges nothing; after the
/// unfreeze the next round nudges and the re-offer is taken.
#[test]
fn a_frozen_giver_reoffers_after_the_unfreeze() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    c.report(1, true, false, true);
    assert_eq!(c.poll_nudge(1, 2), None, "N2: a frozen giver nudges nobody");
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    assert!(declined(&answer_to(&out, 2).unwrap()), "R2: {out:?}");
    c.node(2).step(Event::PeerFailed {
        req,
        to: 1,
        outage: false,
    });
    c.report(1, true, true, false);
    let answer = c.recover(1, 2);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![2]);
}

/// T9: the giver crashes after its record and before its answer left: after
/// the restart its round nudges from the record alone.
#[test]
fn a_giver_crashed_after_its_record_nudges_after_the_restart() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    c.restart(1);
    assert_eq!(c.rec(1), Some(c.given(1, 2)), "the record survived");
    // Not before it knows its epoch: nothing to nudge in.
    assert_eq!(c.poll_nudge(1, 2), None);
    c.report(1, true, true, false);
    let answer = c.recover(1, 2);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![2]);
}

/// T17: the nudge is filtered, and its acquisition is a duty.
#[test]
fn the_nudge_is_filtered_and_its_acquisition_is_a_duty() {
    // A stale nudge (the recipient has passed n) is ignored.
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    let key = c.key;
    let out = c.hear_nudge(2, 1, key, XferNo(1));
    assert!(lease_request(&out).is_none(), "{out:?}");
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_stale, 1);
    // A nudge from a non-member, for another key, or to a holder: ignored.
    let out = c.hear_nudge(2, 3, key, XferNo(9));
    assert!(lease_request(&out).is_none());
    let other = Carrier {
        expires_unix_ms: key.expires_unix_ms + 1,
        ..key
    };
    let out = c.hear_nudge(2, 1, other, XferNo(9));
    assert!(lease_request(&out).is_none());
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_not_member, 1);
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_key, 1);
    let out = c.hear_nudge(2, 1, key, XferNo(9));
    assert!(lease_request(&out).is_none(), "A5: it holds");
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_unfit, 1);
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_state, 0);

    // A nudge during a running acquisition is ignored; honoured at the next round.
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    let (_, req) = c.ask(2);
    let (key, n) = c.poll_nudge(1, 2).unwrap();
    let out = c.hear_nudge(2, 1, key, n);
    assert!(lease_request(&out).is_none(), "{out:?}");
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_busy, 1);
    c.node(2).step(Event::PeerFailed {
        req,
        to: 1,
        outage: false,
    });
    let (key, n) = c.poll_nudge(1, 2).unwrap();
    let out = c.hear_nudge(2, 1, key, n);
    assert!(
        lease_request(&out).is_some(),
        "the next round's nudge: {out:?}"
    );

    // A forward-only node and a suspended node take a hold given to them.
    for mode in [
        AuthorityMode {
            forward_only: true,
            suspended: false,
        },
        AuthorityMode {
            forward_only: false,
            suspended: true,
        },
    ] {
        let mut c = Cluster::new(&[1, 2]);
        c.exchange(2, 1, true);
        c.node(2).core.mode = mode;
        let answer = c.recover(1, 2);
        assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{mode:?}");
        assert_eq!(c.holders(), vec![2], "{mode:?}");
    }
}

/// N4 and N5, named assertions: a node that holds nudges nobody, and nobody
/// is nudged who is no member of the epoch.
#[test]
fn a_holder_and_a_non_member_are_not_nudged() {
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.given(1, 2);
    let h1 = c.node(1);
    h1.core.pr.hold_rec = HoldRecState::Known(Some(rec));
    let mut out = Vec::new();
    h1.core.nudge_hold_recipient(&mut out);
    assert!(out.is_empty(), "N4: a holder nudged: {out:?}");
    let mut c = Cluster::new(&[1, 2, 3]);
    c.exchange(2, 1, true);
    let ev = Event::Control {
        op: OpId(1 << 40),
        req: Control::Epoch {
            epoch_id: None,
            open: true,
            active: true,
            frozen: false,
            flushing: false,
            base: 0,
            members: vec![1, 3],
            carrier: Some(c.key),
            stale_below: 1,
        },
    };
    c.node(1).step(ev);
    assert_eq!(c.poll_nudge(1, 2), None, "N5: a non-member was nudged");
    // And a retired giver nudges nobody (N6).
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    c.node(1).core.pr.retired = true;
    assert_eq!(c.poll_nudge(1, 2), None, "N6");
}

/// A5, the unwritten end: a node whose record still says it holds, while
/// memory holds nothing, ignores a nudge.
#[test]
fn a_node_with_an_unwritten_end_ignores_a_nudge() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    // (The state a failed `Ended` write used to leave, built by hand: such
    // a write now leaves the record unknown until it is rolled back, and
    // the end is written in the same event as the rollback.)
    c.node(2).core.lease.release_local();
    assert!(c.node(2).core.hold_rec_dirty());
    let key = c.key;
    let out = c.hear_nudge(2, 1, key, XferNo(2));
    assert!(lease_request(&out).is_none(), "asked: {out:?}");
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_unfit, 1);
}

/// The restore gate on the key: the record of another lease's hold is not
/// restored when the epoch carries a lease of someone else.
#[test]
fn a_hold_record_of_another_lease_is_not_restored() {
    let mut c = Cluster::new(&[1, 2]);
    assert_eq!(c.rec(1), Some(c.held(0, 1)));
    c.restart(1);
    let other = Carrier {
        node: 2,
        epoch: c.key.epoch + 1,
        expires_unix_ms: c.key.expires_unix_ms + 1,
    };
    let ev = c.report_event(Some(other), true, true, false);
    c.node(1).step(ev);
    assert!(
        !c.node(1).core.lease.epoch_held(),
        "restored for another lease"
    );
}

/// Closing with a `Given` record of the carried lease ends nothing: that
/// node's hold is another's (a direct call of `end_epoch_hold`).
#[test]
fn a_close_with_a_given_record_writes_no_end() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    assert_eq!(c.rec(1), Some(c.given(1, 2)));
    let h1 = c.node(1);
    assert!(!h1.core.end_epoch_hold(&h1.meta, true));
    assert_eq!(c.rec(1), Some(c.given(1, 2)), "a close over a give");
}

/// The closed-carried number belongs to the carrier's own lease only
/// (`adoption_number`, called directly: the one caller passes the carried
/// key, so the guard is defensive).
#[test]
fn the_closed_carried_number_is_for_the_nodes_own_lease() {
    let mut c = Cluster::new(&[1, 2]);
    let (own, other) = (c.key, Carrier { node: 2, ..c.key });
    for key in [own, other] {
        c.node(1).core.pr.hold_rec = HoldRecState::Known(Some(HoldRecord::Ended {
            key,
            n: XferNo(3),
            reclaim: Reclaim::Owed,
        }));
        let number = c.node(1).core.adoption_number(key, Adopt::ClosedCarried);
        assert_eq!(number, (key == own).then_some(XferNo(3)));
        assert_eq!(c.node(1).core.adoption_number(key, Adopt::Fresh), None);
    }
}

// ---- the ask rotation ----

/// T16: an epoch-mode acquisition moves on past a member that declined or
/// stayed silent, never asks a non-member while the members are known, and
/// asks a nudge's giver first.
#[test]
fn the_epoch_ask_rotates_past_a_declining_or_silent_cached_holder() {
    // A cached holder that declines: the next attempt asks the next member
    // (past it, in id order, wrapping).
    let mut c = Cluster::new(&[1, 2, 3, 4]);
    c.node(4).core.lease.cached_holder = Some(2);
    let (to, req) = c.ask(4);
    assert_eq!(to, 2);
    let out = c.serve(2, 4, req);
    let answer = answer_to(&out, 4).unwrap();
    assert!(declined(&answer), "a non-holder declines");
    c.hear(4, 2, req, answer);
    let (to, req) = c.ask(4);
    assert_eq!(to, 3, "past the cached holder that declined");
    // ... and a silent one likewise: the request times out.
    c.node(4).step(Event::PeerFailed {
        req,
        to: 3,
        outage: false,
    });
    let (to, req) = c.ask(4);
    assert_eq!(to, 1, "wrapping");
    c.node(4).step(Event::PeerFailed {
        req,
        to: 1,
        outage: false,
    });
    let (to, _) = c.ask(4);
    assert_eq!(
        to, 2,
        "the rotation visits every member, the skipped one too"
    );
    // The cached holder changes: it is asked again.
    let mut c = Cluster::new(&[1, 2, 3]);
    c.node(3).core.lease.cached_holder = Some(2);
    let (_, req) = c.ask(3);
    c.node(3).step(Event::PeerFailed {
        req,
        to: 2,
        outage: false,
    });
    c.node(3).core.lease.cached_holder = Some(1);
    let (to, _) = c.ask(3);
    assert_eq!(to, 1, "a cached holder that changed is asked first");

    // A connected link of a non-member with a lower id is never asked.
    let mut c = Cluster::new(&[1, 2, 3]);
    let ev = Event::Control {
        op: OpId(1 << 40),
        req: Control::Epoch {
            epoch_id: None,
            open: true,
            active: true,
            frozen: false,
            flushing: false,
            base: 0,
            members: vec![2, 3],
            carrier: Some(c.key),
            stale_below: 1,
        },
    };
    c.node(3).step(ev);
    c.node(3).core.lease.cached_holder = None;
    c.node(3).step(Event::Peers {
        registry_complete: true,
        links: vec![crate::event::PeerLink {
            node: 1,
            connected: true,
            last_seen: None,
            rtt_ms: None,
            since: None,
        }],
        lapses: 0,
    });
    let (to, _) = c.ask(3);
    assert_eq!(to, 2, "a non-member link absorbed the attempt");

    // A nudge's giver is asked first, whatever the cache says.
    let mut c = Cluster::new(&[1, 2, 3]);
    c.exchange(2, 1, true);
    c.node(2).core.lease.cached_holder = Some(3);
    let answer = c.recover(1, 2);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer));
}

/// T1: a hold answer to an S3 handoff request declines (the request that
/// asked for no hold).
#[test]
fn a_hold_answer_to_an_s3_request_declines() {
    let mut h = Harness::new(2);
    h.core.lease.cached_holder = Some(1);
    let out = h.step(Event::Control {
        op: OpId(900),
        req: Control::ClaimOffer { epoch: 1 },
    });
    let req = match sends(&out)[..] {
        [(
            1,
            PeerMsg::LeaseRequest {
                req,
                epoch_applied: None,
            },
        )] => *req,
        ref other => panic!("expected one S3 LeaseRequest: {other:?}"),
    };
    let key = Carrier {
        node: 1,
        epoch: 1,
        expires_unix_ms: h.now.0 + 1_000,
    };
    h.step(Event::Peer {
        from: 1,
        msg: PeerMsg::LeaseHandoff {
            req,
            answer: HandoffAnswer::Hold(HoldOffer {
                key,
                n: XferNo(1),
                kind: OfferKind::Transfer,
            }),
        },
    });
    assert!(!h.core.lease.epoch_held());
    assert!(h.core.job().is_none(), "the acquisition ended");
    assert_eq!(h.core.stats.epoch_hold_offers_refused_mode, 1);
}

/// T6: a node that holds, is retired, is deposed, or has an unwritten end of
/// a hold of its own takes no offer.
#[test]
fn an_offer_is_refused_by_a_node_that_cannot_take_it() {
    // It holds.
    let mut c = Cluster::new(&[1, 2]);
    let req = waiting(&mut c, 2, 1);
    let h2 = c.node(2);
    h2.adopt_hold_at(h2.clk(), 2);
    let rec = c.rec(2);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(5, OfferKind::Transfer)),
    );
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_held, 1);
    assert_eq!(c.rec(2), rec, "a refusal changes no record");
    // Retired.
    let mut c = Cluster::new(&[1, 2]);
    let req = waiting(&mut c, 2, 1);
    c.node(2).core.pr.retired = true;
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(1, OfferKind::Transfer)),
    );
    assert!(!c.node(2).core.lease.epoch_held(), "a retired node took it");
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_unfit, 1);
    // Deposed.
    let mut c = Cluster::new(&[1, 2]);
    let req = waiting(&mut c, 2, 1);
    c.node(2).core.lease.force_lost();
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(1, OfferKind::Transfer)),
    );
    assert!(!c.node(2).core.lease.epoch_held(), "a deposed node took it");
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_unfit, 1);
    // Deposed before a restart: only the persisted flag says so.
    let mut c = Cluster::new(&[1, 2]);
    let req = waiting(&mut c, 2, 1);
    c.node(2).meta.persist_lost(true).unwrap();
    assert!(!c.node(2).core.lease.lost);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(1, OfferKind::Transfer)),
    );
    assert!(!c.node(2).core.lease.epoch_held(), "a deposed node took it");
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_unfit, 1);
    // An end of its own hold not written yet (the record still says Held).
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    let req = waiting(&mut c, 2, 1);
    // (Built by hand, see `a_node_with_an_unwritten_end_ignores_a_nudge`:
    // the record says it holds, memory holds nothing.)
    let rec = c.held(1, 2);
    c.node(2)
        .meta
        .persist_epoch_hold_record(Some(&rec))
        .unwrap();
    c.node(2).core.pr.hold_rec = HoldRecState::Known(Some(rec));
    assert!(c.node(2).core.hold_rec_dirty());
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(7, OfferKind::Transfer)),
    );
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_record, 1);
}

/// A node that sealed the epoch of an offered hold, or cannot read whether it
/// did, takes no offer: a claimant may have been given what it would journal.
#[test]
fn an_offer_of_a_sealed_epoch_is_refused() {
    let unread = constellation_meta::fail_deleg_backup_reads_on_this_thread_for_tests;
    for sealed in [true, false] {
        let mut c = Cluster::new(&[1, 2]);
        let req = waiting(&mut c, 2, 1);
        let rec = c.rec(2);
        assert_eq!(c.node(2).core.epoch_hold_epoch_for(0), 2);
        if sealed {
            c.node(2).core.bk.sealed = 2;
        } else {
            c.node(2).core.bk.sealed_unread = true;
            unread(u32::MAX);
        }
        let offer = HandoffAnswer::Hold(c.offer(1, OfferKind::Transfer));
        c.hear(2, 1, req, offer);
        unread(0);
        let stats = &c.node(2).core.stats;
        assert_eq!(stats.epoch_hold_offers_refused_unfit, 1, "{sealed}");
        assert_eq!(stats.hold_sealed_ended, 0, "never taken: {sealed}");
        assert!(!c.node(2).core.lease.epoch_held(), "{sealed}");
        assert_eq!(c.rec(2), rec, "a refusal changes no record");
    }
}

/// A carrier whose adoption's record fails to write holds nothing and tries
/// again at its next round.
#[test]
fn a_carrier_whose_adoption_record_fails_adopts_at_the_next_round() {
    let _faults = Faults;
    let mut h = Harness::new(1);
    h.hold(1, None);
    let lease = h.core.lease.held.as_ref().unwrap().0.clone();
    Faults::write(true);
    h.step(epoch_report(carrier_of(&lease), true, true, false, false));
    assert!(!h.core.lease.epoch_held(), "adopted without its record");
    assert!(h.core.stats.epoch_hold_adopt_persist_failed >= 1);
    Faults::write(false);
    let mut out = Vec::new();
    h.core.on_poll(h.clk(), &h.meta, &mut out);
    assert!(h.core.lease.epoch_held(), "not retried at the round");
    assert_eq!(
        h.meta.epoch_hold_record().unwrap().map(|r| r.n()),
        Some(XferNo(0))
    );
}

/// A3 to A1 of the nudge, against a node that is idle in the epoch: a
/// nudge from a non-member, for another lease, or in a frozen epoch is
/// ignored (a node that held would refuse them all for another reason).
#[test]
fn an_idle_node_ignores_a_nudge_that_is_not_for_its_epoch() {
    let mut c = Cluster::new(&[1, 2, 3]);
    let key = c.key;
    let other = Carrier {
        expires_unix_ms: key.expires_unix_ms + 1,
        ..key
    };
    // from a node outside the epoch's members (the epoch is [1, 2, 3]; 4 is not)
    let out = c.hear_nudge(3, 4, key, XferNo(9));
    assert!(lease_request(&out).is_none(), "A2: {out:?}");
    // for another carried lease
    let out = c.hear_nudge(3, 1, other, XferNo(9));
    assert!(lease_request(&out).is_none(), "A3: {out:?}");
    // in a frozen epoch
    c.report(3, true, false, true);
    let out = c.hear_nudge(3, 1, key, XferNo(9));
    assert!(lease_request(&out).is_none(), "A1: {out:?}");
    assert_eq!(c.node(3).core.stats.epoch_hold_nudges_ignored_state, 1);
    assert_eq!(c.node(3).core.stats.epoch_hold_nudges_ignored_not_member, 1);
    assert_eq!(c.node(3).core.stats.epoch_hold_nudges_ignored_key, 1);
    // and, as a contrast, an active epoch and a member: asked
    c.report(3, true, true, false);
    let out = c.hear_nudge(3, 1, key, XferNo(9));
    assert!(lease_request(&out).is_some(), "{out:?}");
}

/// The hold owner whose `Ended { Owed }` write fails at the close stays the
/// epoch's authority and not silent for nothing: `flush_pending` (the
/// silence) is set only once the record is written.
#[test]
fn a_close_whose_record_fails_does_not_silence_the_owner() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    // (A row in the journal keeps `flush_pending` from clearing itself.)
    create_nowait(c.node(1), 1, "row");
    let object = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
    let carrier = c.key;
    Faults::write(true);
    let closed = drive_until(c.node(1), carrier, object, &|h| {
        h.core.stats.epoch_hold_end_persist_failed >= 1 && h.core.job().is_none()
    });
    assert!(!closed);
    assert!(
        !c.node(1).core.pr.flush_pending,
        "silent although it did not close"
    );
    assert!(c.node(1).core.lease.epoch_held());
}

/// F3 (round 1 SHOULD 1): a record write that fails after it reached the
/// store (set, then the sync failed) leaves the store ahead of memory. The
/// store is rolled back to the record memory holds before any transition,
/// and nothing transitions meanwhile. A declined give: the store says
/// `Given` while the node keeps its hold.
#[test]
fn a_give_whose_sync_fails_after_the_set_is_rolled_back() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    Faults::lands(true);
    let out = c.serve(1, 2, req);
    Faults::lands(false);
    let answer = answer_to(&out, 2).unwrap();
    assert!(declined(&answer), "{out:?}");
    c.hear(2, 1, req, answer);
    assert!(c.node(1).core.lease.epoch_held(), "the hold is kept");
    assert_eq!(
        c.rec(1),
        Some(c.given(1, 2)),
        "the fault did not reach the store (the test is vacuous)"
    );
    // The rollback itself fails: still blocked, nothing is given.
    Faults::write(true);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(declined(&answer), "{out:?}");
    c.hear(2, 1, req, answer);
    assert_eq!(c.rec(1), Some(c.given(1, 2)), "no write got through");
    // (Declined by the unknown record, not by a write that failed again.)
    assert_eq!(c.node(1).core.stats.epoch_gives_declined_record, 1);
    assert_eq!(c.node(1).core.stats.epoch_hold_give_persist_failed, 1);
    assert!(c.node(1).core.lease.epoch_held());
    Faults::write(false);
    // The next event puts the store back to what memory holds.
    poll(c.node(1));
    assert_eq!(c.rec(1), Some(c.held(0, 1)), "the store stayed ahead");
    let held = c.held(0, 1);
    assert_eq!(c.node(1).core.hold_record(), Some(&held));
    assert!(c.node(1).core.lease.epoch_held());
    // And the node gives again as before.
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 1, OfferKind::Transfer), "{out:?}");
    assert_eq!(c.rec(1), Some(c.given(1, 2)));
}

/// Any event at `id` (the hold record is made known again at every one).
fn tick(c: &mut Cluster, id: NodeId) {
    c.node(id).step(Event::Peer {
        from: 1,
        msg: PeerMsg::SegmentPublished { seq: 0, epoch: 0 },
    });
}

/// F3: a take whose sync fails after the set: the store says `Held` for a
/// node that holds nothing. Rolled back at the next event that can write,
/// and the giver's re-offer is then taken from a store that agrees.
#[test]
fn a_take_whose_sync_fails_after_the_set_is_rolled_back() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    Faults::lands(true);
    c.hear(2, 1, req, answer);
    Faults::lands(false);
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(
        c.rec(2),
        Some(c.held(1, 2)),
        "the fault did not reach the store (the test is vacuous)"
    );
    // The store still fails: still ahead, and the node still holds nothing.
    tick(&mut c, 2);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    assert!(!c.node(2).core.lease.epoch_held());
    Faults::write(false);
    tick(&mut c, 2);
    assert_eq!(c.rec(2), None, "the store stayed ahead");
    let answer = c.exchange(2, 1, false);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
}

/// F3: while the store cannot be rolled back no offer is taken (the record
/// is unknown), and the rollback then runs before the next take.
#[test]
fn an_offer_is_refused_while_the_store_is_rolled_back() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let (_, req) = c.ask(2);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    Faults::write(true);
    // (The state a failed write leaves: memory keeps the previous record.)
    c.node(2).core.pr.hold_rec = HoldRecState::RollingBack(None);
    c.hear(2, 1, req, answer);
    assert!(
        !c.node(2).core.lease.epoch_held(),
        "took with a store ahead"
    );
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_record, 1);
    assert_eq!(c.rec(2), None, "a refusal writes nothing");
    // The rollback fails at every event, counted at each, logged once.
    assert_eq!(c.node(2).core.stats.epoch_hold_rollback_failed, 1);
    assert!(c.node(2).core.pr.hold_rec_warned);
    tick(&mut c, 2);
    assert_eq!(c.node(2).core.stats.epoch_hold_rollback_failed, 2);
    assert!(c.node(2).core.pr.hold_rec_warned);
    Faults::write(false);
    tick(&mut c, 2);
    assert!(
        !c.node(2).core.pr.hold_rec_warned,
        "the warning is armed again"
    );
    assert!(matches!(
        c.node(2).core.pr.hold_rec,
        HoldRecState::Known(None)
    ));
    let answer = c.exchange(2, 1, false);
    assert!(is_hold(&answer, 1, OfferKind::Reoffer), "{answer:?}");
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
}

/// S1 (review): a closed-carried activation over a record a failed write
/// left to be rolled back: with the store back it re-holds at its number
/// (the rollback lands first); with the store still failing it owes the
/// move and holds nothing.
#[test]
fn a_closed_carried_activation_rolls_the_record_back_first() {
    let _faults = Faults;
    for store_back in [true, false] {
        let mut c = Cluster::new(&[1, 2]);
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        c.node(1).core.pr.hold_rec = HoldRecState::RollingBack(Some(rec));
        Faults::write(!store_back);
        c.report(1, true, true, false);
        if store_back {
            assert!(c.node(1).core.lease.epoch_held(), "not re-held");
            assert_eq!(c.rec(1), Some(c.held(3, 1)), "at its number");
        } else {
            assert!(!c.node(1).core.lease.epoch_held());
            assert!(c.node(1).core.lease.held.is_none(), "the lease is held");
            assert!(c.node(1).core.pr.owes_move.is_some(), "the move is owed");
        }
    }
}

/// S3 (review), the real path: a hold that went away without a close, its
/// `Ended` write failing cleanly, leaves the record unknown: an offer and a
/// nudge are refused meanwhile, and the first event with the store back
/// rolls it back and writes the end.
#[test]
fn a_failed_end_write_blocks_offers_and_nudges_until_the_store_is_back() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    Faults::write(true);
    c.node(2).core.lease.release_local();
    tick(&mut c, 2);
    assert!(c.node(2).core.pr.hold_rec.is_unknown(), "vacuous: known");
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    let key = c.key;
    let out = c.hear_nudge(2, 1, key, XferNo(9));
    assert!(lease_request(&out).is_none(), "asked: {out:?}");
    let req = waiting(&mut c, 2, 1);
    c.hear(
        2,
        1,
        req,
        HandoffAnswer::Hold(c.offer(9, OfferKind::Transfer)),
    );
    assert!(!c.node(2).core.lease.epoch_held());
    assert_eq!(c.node(2).core.stats.epoch_hold_offers_refused_record, 1);
    assert_eq!(c.rec(2), Some(c.held(1, 2)), "nothing was written");
    Faults::write(false);
    tick(&mut c, 2);
    assert_eq!(c.rec(2), Some(c.ended(1, Reclaim::Settled)));
    assert!(!c.node(2).core.pr.hold_rec.is_unknown());
}

/// S5 (review): a retained closed-carried retry does not outlive the lease
/// it was for: the re-activation carries another lease of this node, and
/// nothing is held at the old number.
#[test]
fn a_kept_closed_carried_retry_does_not_hold_another_lease() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    let rec = c.ended(3, Reclaim::Owed);
    close_the_epoch_with(&mut c, rec);
    Faults::write(true);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.held.is_some(), "vacuous: not adopted");
    assert_eq!(c.node(1).core.pr.adopt_retry, Some(Adopt::ClosedCarried));
    c.report(1, true, false, false);
    Faults::write(false);
    let other = Carrier {
        expires_unix_ms: c.key.expires_unix_ms + 7,
        ..c.key
    };
    let ev = c.report_event(Some(other), true, true, false);
    c.node(1).step(ev);
    let old = c.key;
    if let Some(HoldRecord::Held { key, n, .. }) = c.rec(1) {
        assert_ne!(key, old, "held the old lease");
        assert_eq!(n, XferNo(0), "not a fresh number");
    }
    assert!(
        !c.node(1).core.lease.epoch_held() || c.node(1).core.my_carried_key() == Some(other),
        "holds a lease that is not the carried one"
    );
}

/// A peer's forwarded request (node 2), a settle or an op.
fn forward(req: u64, rid: Rid, op: MutateOp, settle: bool) -> Event {
    Event::Peer {
        from: 2,
        msg: PeerMsg::MutateRequest {
            req: OpId(req),
            rid,
            op,
            acked_through: 0,
            deps: constellation_meta::Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle,
            routed_gen: 0,
            touched_gen: 0,
            inbox_ever: false,
            echo: None,
            df: Default::default(),
        },
    }
}

/// The fact `acquire_won` writes for the claim at `epoch` (tail epoch `tail`).
fn gate_fact(epoch: Epoch, tail: Option<Epoch>) -> GateFact {
    GateFact { epoch, tail }
}

fn pend(h: &Harness, epoch: Epoch) {
    h.meta
        .persist_takeover_gate_pending(Some(gate_fact(epoch, None)))
        .expect("write the pending-gate fact");
}

/// The takeover gate of a claim whose marker PUT failed (what is pending
/// when the epoch closes in the pins).
fn pending_gate(epoch: Epoch) -> PendingGate {
    PendingGate {
        epoch,
        takeover: true,
        marker_shipped: false,
        drained: true,
        fast_prev: false,
        backup_tail_epoch: None,
        shippable: false,
        fence_only: false,
    }
}

/// `node`'s hold is fenced by a gate that only fences, and nothing settles,
/// executes or is refused for good in it: a settle of a rid this node never
/// ran, and a new op, both forwarded (`seq` makes the names unique).
fn assert_fenced_and_quiet(c: &mut Cluster, node: NodeId, seq: u64, what: &str) {
    let before = c.node(node).core.stats.settles_refused;
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq,
    };
    let name = format!("settled{seq}");
    let op = c.node(node).create(&name);
    let out = c.node(node).step(forward(900 + seq, rid, op, true));
    assert_eq!(
        c.node(node).core.stats.settles_refused,
        before,
        "{what}: a settle was refused for good in a fenced hold: {out:?}"
    );
    assert!(
        c.node(node)
            .meta
            .completed_outcome(rid)
            .expect("read the outcome")
            .is_none(),
        "{what}: the settle journaled an outcome before the gate's re-ship"
    );
    let rid = Rid {
        seq: seq + 1,
        ..rid
    };
    let name = format!("ahead{seq}");
    let op = c.node(node).create(&name);
    let out = c.node(node).step(forward(901 + seq, rid, op, false));
    assert!(
        c.node(node)
            .meta
            .lookup(ROOT_INO, &name)
            .expect("lookup")
            .is_none(),
        "{what}: an op executed in a fenced hold: {out:?}"
    );
    let gate = c.node(node).core.lease.gate;
    assert!(
        gate.is_some_and(|g| g.fence_only && !g.shippable),
        "{what}: the hold is not fenced by a fence-only gate: {gate:?}"
    );
    assert!(c.node(node).core.lease.fenced(), "{what}: not fenced");
    assert_eq!(
        c.node(node).core.stats.ungated_exec_on_gated_hold,
        0,
        "{what}: the tripwire fired"
    );
}

/// Brehold (`flex-tight-late-applied` lr seeds 136 and 1812): a lease whose
/// takeover gate is still pending (its marker PUT failed; the tail it
/// re-ships not yet back) when its continuation epoch closes. The close
/// lets the lease go locally and keeps it as the closed claim; the next
/// activation carries it and the node holds it again (`ClosedCarried`).
/// The re-held tenure is the gated one: nothing may settle or execute in it
/// before the gate's journal work is done. Fails before: the re-hold
/// adopted the lease with no gate, a forwarded settle was refused for good
/// (`Abandoned` journaled) and a forwarded op executed ahead of the tail.
/// Approximates the gate with a fixture (`takeover`, marker not shipped,
/// no tail epoch) and the claim's durable fact; the sim pins take the real
/// path.
#[test]
fn a_closed_carried_rehold_keeps_the_pending_takeover_gate() {
    let mut c = Cluster::new(&[1, 2]);
    c.node(1).core.lease.gate = Some(pending_gate(1));
    pend(c.node(1), 1);
    assert!(c.node(1).core.lease.fenced(), "the fixture is not gated");
    let rec = c.ended(3, Reclaim::Owed);
    close_the_epoch_with(&mut c, rec);
    assert!(c.node(1).core.lease.held.is_none(), "the close let go");
    assert!(
        c.node(1).core.pr.closed_lease.is_some(),
        "the close kept no closed claim (the test is vacuous)"
    );
    c.report(1, true, true, false);
    assert!(
        c.node(1).core.lease.epoch_held(),
        "not held again (the test is vacuous)"
    );
    assert_eq!(c.node(1).core.stats.epoch_closed_leases_reheld, 1);
    assert_eq!(
        c.node(1).core.stats.epoch_rehold_gate_carried,
        1,
        "the path did not run"
    );
    assert_fenced_and_quiet(&mut c, 1, 40, "the re-hold");
    // The tenure is the gated one still: owed, not driven.
    let carried = c.node(1).core.lease.gate;
    assert!(
        carried.is_some_and(|g| g.epoch == 1 && g.takeover && !g.marker_shipped),
        "the re-hold dropped the pending gate: {carried:?}"
    );
}

/// The re-hold's `Held` write fails after the lease was adopted (a retry is
/// pending): the lease stands fenced meanwhile, and the retry, by a poll or
/// by a report, keeps the gate (N1: the retry goes through `carries_mine`,
/// not the closed-claim branch). A close that arrives before the retry lets
/// the lease go again, and the next re-hold is fenced as well.
#[test]
fn a_closed_carried_rehold_whose_write_fails_keeps_the_gate() {
    let _faults = Faults;
    for close_first in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        c.node(1).core.lease.gate = Some(pending_gate(1));
        pend(c.node(1), 1);
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        Faults::write(true);
        c.report(1, true, true, false);
        assert!(!c.node(1).core.lease.epoch_held(), "held without a record");
        assert!(
            c.node(1).core.lease.held.is_some(),
            "the lease was not adopted (the test is vacuous)"
        );
        assert!(
            c.node(1)
                .core
                .lease
                .gate
                .is_some_and(|g| g.fence_only && g.epoch == 1),
            "adopted open while its hold is retried (close first {close_first})"
        );
        if close_first {
            Faults::write(false);
            c.report(1, false, false, false);
            assert!(c.node(1).core.lease.held.is_none(), "the close let go");
            c.report(1, true, true, false);
        } else {
            Faults::write(false);
            c.report(1, true, true, false);
        }
        assert!(
            c.node(1).core.lease.epoch_held(),
            "not re-held (close first {close_first})"
        );
        assert_fenced_and_quiet(&mut c, 1, 50, "the retried re-hold");
    }
}

/// A restarted hold owner whose lease's takeover gate was pending comes
/// back fenced (hole (i): the restore adopted no gate). The fact is written
/// after the `Held` record here (a re-claim in doubt that lands in the
/// epoch, over a hold recorded earlier), so no record could carry a flag.
#[test]
fn a_restarted_hold_owner_with_a_pending_gate_is_restored_fenced() {
    let mut c = Cluster::new(&[1, 2]);
    assert_eq!(c.rec(1), Some(c.held(0, 1)), "the record is the hold's");
    pend(c.node(1), 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(
        c.node(1).core.lease.epoch_held(),
        "not restored (the test is vacuous)"
    );
    assert_eq!(c.node(1).core.stats.epoch_restore_fenced, 1);
    assert_fenced_and_quiet(&mut c, 1, 60, "the restore");
    // Without the fact the same restart is not fenced (the test is not a
    // blanket fence).
    let mut c = Cluster::new(&[1, 2]);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held());
    assert!(c.node(1).core.lease.gate.is_none(), "fenced without a fact");
    assert_eq!(c.node(1).core.stats.epoch_restore_fenced, 0);
}

/// A restart into the open epoch before the hold was recorded (the
/// activation carried the gated claim, the `Held` write never landed): the
/// late adoption is fenced too (hole (a): there is no record that could
/// carry a flag).
#[test]
fn a_late_adoption_of_a_pending_gate_is_fenced() {
    let mut c = Cluster::new(&[1, 2]);
    c.node(1)
        .meta
        .persist_epoch_hold_record(None)
        .expect("erase the record");
    pend(c.node(1), 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(
        c.node(1).core.lease.epoch_held(),
        "not adopted late (the test is vacuous)"
    );
    assert_eq!(c.node(1).core.stats.epoch_holds_adopted_late, 1);
    assert_eq!(c.node(1).core.stats.epoch_adopt_late_fenced, 1);
    assert_fenced_and_quiet(&mut c, 1, 70, "the late adoption");
}

/// An unreadable fact is a pending gate (fail closed), and a fact of
/// another epoch is none of this lease's.
#[test]
fn an_unreadable_or_foreign_gate_fact_decides_on_the_safe_side() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2]);
    hold_faults::GATE_READ.with(|f| f.set(true));
    c.restart(1);
    c.report(1, true, true, false);
    hold_faults::GATE_READ.with(|f| f.set(false));
    assert!(c.node(1).core.lease.epoch_held());
    assert_eq!(
        c.node(1).core.stats.epoch_restore_fenced,
        1,
        "an unreadable fact did not fence"
    );
    // (d) A fact of another epoch (a lost tenure's, a closed claim that was
    // taken over): an unrelated re-hold carries no gate.
    let mut c = Cluster::new(&[1, 2]);
    let foreign = c.key.epoch + 7;
    pend(c.node(1), foreign);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held());
    assert!(
        c.node(1).core.lease.gate.is_none(),
        "a foreign fact fenced the hold"
    );
}

/// (f) A gate that completes in the epoch hold clears the fact: the close
/// and the next re-hold carry no gate (a finished gate is not resurrected).
/// A failed clear leaves the fact (a restart fences, the safe side) and this
/// process, whose gate did complete, neither fences nor fires the tripwire
/// (S3).
#[test]
fn a_completed_gate_is_not_carried_to_a_later_rehold() {
    let _faults = Faults;
    for clear_fails in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        let done = PendingGate {
            marker_shipped: true,
            takeover: false,
            ..pending_gate(1)
        };
        c.node(1).core.lease.gate = Some(done);
        pend(c.node(1), 1);
        hold_faults::GATE_WRITE.with(|f| f.set(clear_fails));
        let mut out = Vec::new();
        let (now, h) = (c.node(1).clk(), c.node(1));
        let step = h.core.complete_gate(now, &h.meta, &mut out);
        hold_faults::GATE_WRITE.with(|f| f.set(false));
        assert!(
            matches!(step, crate::core::jobs::GateStep::Done),
            "the fixture gate did not complete"
        );
        assert!(c.node(1).core.lease.gate.is_none());
        let fact = c
            .node(1)
            .meta
            .takeover_gate_pending()
            .expect("read the fact");
        if clear_fails {
            assert_eq!(
                fact,
                Some(gate_fact(1, None)),
                "the failed clear dropped it"
            );
            assert_eq!(c.node(1).core.stats.gate_fact_clear_failed, 1);
        } else {
            assert_eq!(fact, None, "the completed gate left its fact");
        }
        // Close, then another activation re-holds: no gate; no tripwire.
        let rec = c.ended(3, Reclaim::Owed);
        close_the_epoch_with(&mut c, rec);
        c.report(1, true, true, false);
        assert!(
            c.node(1).core.lease.epoch_held(),
            "not re-held (clear fails {clear_fails})"
        );
        assert!(
            c.node(1).core.lease.gate.is_none(),
            "a finished gate was carried (clear fails {clear_fails})"
        );
        let h = c.node(1);
        h.core.tripwire_ungated_exec(&h.meta);
        assert_eq!(h.core.stats.ungated_exec_on_gated_hold, 0);
        if clear_fails {
            // A restart forgets the exemption: the fact fences.
            c.restart(1);
            c.report(1, true, true, false);
            assert!(
                c.node(1).core.lease.gate.is_some_and(|g| g.fence_only),
                "a restart ignored the fact a failed clear left"
            );
        }
    }
}

/// The fact of an earlier attempt of the same claim cannot be read: the claim
/// that landed is not adopted, and the fact stays as it is. Fails before: it
/// was written again without the tail it named, which no gate then re-ships.
#[test]
fn a_claim_whose_prior_gate_fact_cannot_be_read_is_not_adopted() {
    let _faults = Faults;
    let mut h = Harness::new(1);
    h.core.cfg.takeover_promise_check = false;
    let prior = GateFact {
        epoch: 2,
        tail: Some(1),
    };
    h.meta.persist_takeover_gate_pending(Some(prior)).unwrap();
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
    let (get, _) = only_s3(&out);
    let acts = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((lease_of(3, 1, h.now.0 - 1), tag())))),
    });
    hold_faults::GATE_READ.with(|f| f.set(true));
    let seen = drive_job_from(&mut h, acts);
    hold_faults::GATE_READ.with(|f| f.set(false));
    assert!(seen.contains("LeaseSwap"), "the CAS never went out: {seen}");
    assert!(h.core.lease.held.is_none(), "the claim was adopted");
    assert_eq!(
        h.meta.takeover_gate_pending().expect("read the fact"),
        Some(prior)
    );
}

/// MUST1: a claim whose "takeover gate pending" write fails is not adopted.
/// The real claim job (tail read, gap check, CAS) lands the lease, the fact
/// cannot be written, and the node adopts nothing, ships no marker, claims
/// nothing for an epoch (`epoch_claim_view`) and, restarted, holds no epoch
/// unfenced: the fact must be durable before any adopt, `Held` write or
/// claim ack.
#[test]
fn a_claim_whose_gate_fact_write_fails_is_not_adopted() {
    let _faults = Faults;
    let mut h = Harness::new(1);
    h.core.cfg.takeover_promise_check = false;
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
    let (get, _) = only_s3(&out);
    let acts = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((lease_of(3, 1, h.now.0 - 1), tag())))),
    });
    hold_faults::GATE_WRITE.with(|f| f.set(true));
    let seen = drive_job_from(&mut h, acts);
    hold_faults::GATE_WRITE.with(|f| f.set(false));
    assert!(seen.contains("LeaseSwap"), "the CAS never went out: {seen}");
    assert_eq!(h.core.stats.gate_fact_write_failed, 1, "{seen}");
    assert!(
        h.core.lease.held.is_none(),
        "the claim was adopted unfenced"
    );
    assert!(h.core.lease.gate.is_none() && !h.core.lease.epoch_held());
    assert!(
        !seen.contains("SegmentPut"),
        "a marker shipped for an unadopted claim: {seen}"
    );
    assert!(
        h.core.epoch_claim_view(h.clk()).held.is_none(),
        "the node would ack a lease whose fact is not durable"
    );
    assert_eq!(h.meta.takeover_gate_pending().expect("read the fact"), None);
    // A restart: the node holds nothing and claims nothing for an epoch (an
    // activation can carry only a lease some member acked, and this node
    // acked none), so no hold of the unadopted lease can come unfenced; its
    // own re-claim (M4) re-gates the lease and writes the fact again.
    let mut c = Cluster::new(&[1, 2]);
    c.hs[0] = h;
    c.restart(1);
    let n = c.node(1);
    assert!(!n.core.lease.epoch_held() && n.core.lease.held.is_none());
    assert!(n.core.epoch_claim_view(n.clk()).held.is_none());
}

/// The set point failing after the lease landed is covered above; a clear
/// that meets another epoch's fact leaves it alone (a transferee's gate sets
/// none), and a gate that completed and cleared its own fact leaves a restart
/// unfenced.
#[test]
fn a_completed_gate_clears_only_its_own_epochs_fact() {
    let mut c = Cluster::new(&[1, 2]);
    pend(c.node(1), 9);
    let done = PendingGate {
        marker_shipped: true,
        takeover: false,
        ..pending_gate(1)
    };
    c.node(1).core.lease.gate = Some(done);
    let mut out = Vec::new();
    let (now, h) = (c.node(1).clk(), c.node(1));
    let step = h.core.complete_gate(now, &h.meta, &mut out);
    assert!(matches!(step, crate::core::jobs::GateStep::Done));
    assert_eq!(
        c.node(1)
            .meta
            .takeover_gate_pending()
            .expect("read the fact"),
        Some(gate_fact(9, None)),
        "another epoch's fact was cleared"
    );
    // Its own fact, cleared by its completion: a restart is not fenced.
    let mut c = Cluster::new(&[1, 2]);
    pend(c.node(1), 1);
    c.node(1).core.lease.gate = Some(PendingGate {
        marker_shipped: true,
        takeover: false,
        ..pending_gate(1)
    });
    let mut out = Vec::new();
    let (now, h) = (c.node(1).clk(), c.node(1));
    let step = h.core.complete_gate(now, &h.meta, &mut out);
    assert!(matches!(step, crate::core::jobs::GateStep::Done));
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held(), "not restored");
    assert!(
        c.node(1).core.lease.gate.is_none(),
        "a restart after a completed gate was fenced"
    );
}

/// M2: a gate that only fences is never driven: a restored fenced hold with
/// an acquisition job queued and S3 reachable ships no marker and the gate
/// stays pending (a marker built from emptied state would name no tail, and
/// the pass would unfence the epoch before the tail is back).
#[test]
fn a_fence_only_gate_is_never_driven() {
    let mut c = Cluster::new(&[1, 2]);
    pend(c.node(1), 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.gate.is_some_and(|g| g.fence_only));
    for reason in ["fenced-hold-1", "fenced-hold-2"] {
        let h = c.node(1);
        h.core
            .queued_jobs
            .push_back(crate::core::jobs::JobReq::Acquire {
                reason,
                ask_handoff: false,
            });
        let (now, mut out) = (h.clk(), Vec::new());
        h.core.nudge(now, &mut out);
        let mut acts = out;
        for _ in 0..30 {
            acts.extend(poll_if_armed(h));
            let Some((op, req)) = acts.iter().find_map(|a| match a {
                Action::S3 { op, req } => Some((*op, req.clone())),
                _ => None,
            }) else {
                break;
            };
            assert!(
                !matches!(req, S3Op::SegmentPut { .. }),
                "a fence-only gate shipped a marker: {req:?}"
            );
            let result = match req {
                S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
                S3Op::LeaseGet => {
                    let l = h.core.lease.held.as_ref().map(|(l, _)| l.clone());
                    S3Result::LeaseGet(Ok(l.map(|l| (l, tag()))))
                }
                _ => break,
            };
            acts = h.step(Event::S3 { op, result });
        }
        assert!(
            h.core
                .lease
                .gate
                .is_some_and(|g| g.fence_only && !g.marker_shipped),
            "the fence-only gate was driven"
        );
        assert!(h.core.lease.epoch_held(), "the hold went");
    }
}

/// The poll timer's firing, when one is armed.
fn poll_if_armed(h: &mut Harness) -> Vec<Action> {
    match h.core.poll_timer {
        Some(id) => h.step(Event::Timer { id }),
        None => Vec::new(),
    }
}

/// S5, crash at each step: gate pending (the fact) -> `Held` -> `Ended{Owed}`
/// -> re-hold -> `Held` -> close -> re-claim. At each state a restart brings
/// the node back with nothing settled or executed before the tail is back:
/// fenced where it holds, not holding where the record says the epoch
/// closed.
#[test]
fn a_crash_at_each_step_of_a_pending_gate_comes_back_fenced_or_not_holding() {
    let mut c = Cluster::new(&[1, 2]);
    // 1. The gate is pending and the first epoch's hold is recorded.
    c.node(1).core.lease.gate = Some(pending_gate(1));
    pend(c.node(1), 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held(), "step 1: not restored");
    assert_fenced_and_quiet(&mut c, 1, 80, "crash in the first epoch");
    // 2. The epoch closed (`Ended{Owed}`): a crash re-holds nothing.
    let rec = c.ended(0, Reclaim::Owed);
    c.node(1).core.lease.gate = Some(pending_gate(1));
    c.node(1)
        .meta
        .persist_epoch_hold_record(Some(&rec))
        .expect("write the end");
    c.restart(1);
    c.report(1, true, true, false);
    assert!(
        !c.node(1).core.lease.epoch_held() && c.node(1).core.lease.gate.is_none(),
        "step 2: held after a close that was recorded"
    );
    // 3. The in-process re-hold (closed claim) is fenced; a crash in it
    // restores fenced.
    let mut c = Cluster::new(&[1, 2]);
    c.node(1).core.lease.gate = Some(pending_gate(1));
    pend(c.node(1), 1);
    let rec = c.ended(3, Reclaim::Owed);
    close_the_epoch_with(&mut c, rec);
    c.report(1, true, true, false);
    assert_fenced_and_quiet(&mut c, 1, 90, "the re-hold");
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held(), "step 3: not restored");
    assert_fenced_and_quiet(&mut c, 1, 100, "crash in the re-held epoch");
    // 4. The re-held epoch closes: the claim is let go with no gate (the
    // re-claim's own gate does the work); the fact stays until that gate
    // completes, so a third re-hold is fenced again.
    c.report(1, false, false, false);
    assert!(
        c.node(1).core.lease.gate.is_none(),
        "step 4: the gate stayed"
    );
    assert!(
        c.node(1)
            .meta
            .takeover_gate_pending()
            .expect("read the fact")
            .is_some(),
        "step 4: the fact went before the gate completed"
    );
}

/// The claim at node 1 of node 3's expired lease, driven through the real
/// job: tail read, gap check, CAS, then the marker's PUT, which is returned
/// as `marker`. The harness has node 1 as a backup of node 3's epoch 1 when
/// `tail` rows are given (the role and the rows are on disk).
fn claim_up_to_the_marker(tail: &[BackupTx]) -> (Harness, OpId) {
    let mut h = Harness::new(1);
    h.core.cfg.takeover_promise_check = false;
    if !tail.is_empty() {
        let role = constellation_meta::BackupRole {
            holder: 3,
            epoch: 1,
            config_version: 2,
        };
        Replica::set_backup_role(&h.meta, role).expect("set the role");
        assert!(
            h.meta.backup_append(1, tail).is_ok(),
            "the tail was not stored"
        );
        // (As the watch's seal of the epoch it backed, before the claim.)
        assert!(Replica::backup_seal(&h.meta, 1), "the seal was not stored");
        h.core.bk.sealed = 1;
        h.core.bk.role = Some(role);
        h.core.bk.acked = tail.iter().map(|t| t.last).max().unwrap_or(0);
    }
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
    let (get, req) = only_s3(&out);
    assert!(matches!(req, S3Op::LeaseGet), "{req:?}");
    let out = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((lease_of(3, 1, h.now.0 - 1), tag())))),
    });
    let (tail_get, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentRun { .. }), "{req:?}");
    let out = h.step(Event::S3 {
        op: tail_get,
        result: S3Result::SegmentRun(Ok(Vec::new())),
    });
    let (gap, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentGap { from: 1 }), "{req:?}");
    let out = h.step(Event::S3 {
        op: gap,
        result: S3Result::SegmentGap(Ok(None)),
    });
    let (cas, req) = only_s3(&out);
    assert!(matches!(req, S3Op::LeaseSwap { .. }), "{req:?}");
    let out = h.step(Event::S3 {
        op: cas,
        result: S3Result::LeasePut(Ok(tag())),
    });
    let (marker, req) = only_s3(&out);
    assert!(matches!(req, S3Op::SegmentPut { .. }), "{req:?}");
    (h, marker)
}

/// A tail row of node 2's op `seq`, a create of `name`.
fn tail_row(first: u64, seq: u64, name: &str) -> BackupTx {
    BackupTx {
        first,
        last: first,
        records: vec![
            constellation_meta::LogRecord::Create {
                parent: ROOT_INO,
                name: name.into(),
                ino: (1 << 40) | seq,
                mode: 0o644,
                uid: 0,
                gid: 0,
                time_ns: 10,
            },
            constellation_meta::LogRecord::Completed {
                rid: Rid {
                    node: 2,
                    incarnation: 1,
                    seq,
                },
            },
        ],
        origin: (0, 0),
    }
}

/// A real claim writes the pending-gate fact before it adopts the lease
/// (with the tail epoch its gate re-ships) and the gate's completion clears
/// it: the fact is level-triggered at the gate's own set and clear sites.
#[test]
fn a_claim_writes_the_pending_gate_fact_and_the_completed_gate_clears_it() {
    let (mut h, marker) = claim_up_to_the_marker(&[tail_row(1, 11, "carried")]);
    let gate = h.core.lease.gate.expect("the claim carries no gate");
    assert_eq!(gate.backup_tail_epoch, Some(1), "the claim names no tail");
    assert_eq!(
        h.meta.takeover_gate_pending().expect("read the fact"),
        Some(gate_fact(gate.epoch, Some(1))),
        "the claim wrote no fact before it adopted the lease"
    );
    let acts = h.step(Event::S3 {
        op: marker,
        result: S3Result::SegmentPut(Ok(())),
    });
    let d = drive_job_from(&mut h, acts);
    assert!(
        h.core.lease.gate.is_none(),
        "the gate did not complete: {d}"
    );
    assert_eq!(
        h.meta.takeover_gate_pending().expect("read the fact"),
        None,
        "the completed gate left its fact"
    );
}

/// The S3 requests of a job answered as an empty, healthy store would,
/// until it asks for nothing more.
fn drive_job_from(h: &mut Harness, mut acts: Vec<Action>) -> String {
    let mut seen = String::new();
    for _ in 0..40 {
        let Some((op, req)) = s3_ops(&acts)
            .into_iter()
            .find(|(_, r)| !matches!(r, S3Op::HeartbeatRead))
            .map(|(o, r)| (o, r.clone()))
        else {
            break;
        };
        seen.push_str(&format!("{req:?};"));
        let result = match req {
            S3Op::SegmentPut { .. } => S3Result::SegmentPut(Ok(())),
            S3Op::LeaseSwap { .. } => S3Result::LeasePut(Ok(tag())),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            S3Op::InboxDrain { .. } => S3Result::InboxDrain(Ok(Vec::new())),
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            other => panic!("unexpected S3 op: {other:?}"),
        };
        acts = h.step(Event::S3 { op, result });
    }
    seen
}

/// S1, the re-claim's equivalence end to end, with a real tail: a claim of
/// a predecessor's lease with a stored backup tail whose marker PUT fails
/// (gate pending), an epoch that closes and carries the lease again (held
/// fenced, a settle of a tail row held), and a second close; the re-claim
/// then re-ships the same tail (the same `backup_tail_epoch`), the tail's
/// rows are executed (none skipped as done, none lost: `reclaim_gate_lost_
/// tail` 0), and the settle held meanwhile is answered from the dedup, not
/// refused. In-memory state the first setup consumed (`abandoned_claim`,
/// `fetched`, the permit) is not rebuilt: as after a crash inside the gate.
#[test]
fn a_re_claim_after_a_fenced_hold_re_ships_the_same_tail() {
    let (mut h, marker) = claim_up_to_the_marker(&[tail_row(1, 11, "carried")]);
    let first = h.core.lease.gate.expect("no gate");
    // The marker PUT fails: the gate stays pending (S3 cut).
    let _ = h.step(Event::S3 {
        op: marker,
        result: S3Result::SegmentPut(Err(crate::event::CasFailure::Failed("cut".into()))),
    });
    assert_eq!(
        h.core.lease.gate,
        Some(first),
        "the gate did not stay pending"
    );
    assert!(
        h.core.bk.sealed >= 1 || h.core.bk.role.is_some(),
        "the claim kept no role (the test is vacuous)"
    );
    let lease = h.core.lease.held.as_ref().expect("no lease").0.clone();
    let mut c = Cluster::new(&[1, 2]);
    c.hs[0] = h;
    c.key = carrier_of(&lease);
    // The continuation epoch carries the claim: held with the real gate.
    let acts = c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held(), "the epoch was not held");
    assert_eq!(c.node(1).core.lease.gate, Some(first));
    drop(acts);
    // It closes, and carries the same lease again: held fenced.
    close_the_epoch(&mut c, 1);
    c.report(1, false, false, false);
    c.report(1, true, true, false);
    assert!(c.node(1).core.lease.epoch_held(), "not re-held");
    assert_eq!(c.node(1).core.stats.epoch_rehold_gate_carried, 1);
    assert_fenced_and_quiet(&mut c, 1, 110, "the re-hold");
    // A settle of a row of the tail waits: held, not refused for good.
    let rid = Rid {
        node: 2,
        incarnation: 1,
        seq: 11,
    };
    let op = c.node(1).create("carried");
    let before = c.node(1).core.stats.settles_refused;
    c.node(1).step(forward(120, rid, op.clone(), true));
    assert_eq!(c.node(1).core.stats.settles_refused, before);
    // The second close, then the re-claim of the same lease (its flush's
    // re-claim reads the lease first).
    let out = c.report(1, false, false, false);
    assert!(c.node(1).core.lease.held.is_none(), "the close let go");
    let h = c.node(1);
    let mut out = out;
    if !s3_ops(&out)
        .iter()
        .any(|(_, r)| matches!(r, S3Op::LeaseGet))
    {
        h.core.enqueue_job(
            h.clk(),
            crate::core::jobs::JobReq::Acquire {
                reason: "test",
                ask_handoff: false,
            },
            &h.meta,
            &mut out,
        );
    }
    let mut own = lease.clone();
    own.expires_unix_ms = h.now.0 + 5_000;
    // (A round of the closed epoch, its S3 request never answered by this
    // test's close: it ends, as a cut S3 ends it.)
    h.core.job = None;
    h.core.queued_jobs.clear();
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
    let mut acts = out;
    // (The tail read, the gap check, the CAS, as for any claim.)
    let mut puts = 0;
    let mut idle = 0;
    let mut seen = String::new();
    for _ in 0..120 {
        if let Some(op) = acts.iter().find_map(|a| match a {
            Action::UploadDirtyChunks { op, .. } => Some(*op),
            _ => None,
        }) {
            acts = h.step(Event::UploadsDone {
                op,
                result: UploadResult::Done { held: 0 },
            });
            continue;
        }
        let Some((op, req)) = s3_ops(&acts)
            .into_iter()
            .find(|(_, r)| !matches!(r, S3Op::HeartbeatRead))
            .map(|(o, r)| (o, r.clone()))
        else {
            // (A round in flight, or the queued re-claim not started yet.)
            idle += 1;
            if idle > 40 || (puts == 1 && h.core.lease.gate.is_none()) {
                break;
            }
            h.advance(300);
            acts = poll_if_armed(h);
            continue;
        };
        seen.push_str(&format!(
            "{};",
            format!("{req:?}").split(' ').next().unwrap_or("")
        ));
        let result = match req {
            S3Op::SegmentPut { .. } => {
                puts += 1;
                // The re-claim's gate carries the same tail.
                let g = h.core.lease.gate.expect("no gate at the marker");
                assert_eq!(
                    g.backup_tail_epoch, first.backup_tail_epoch,
                    "the re-claim's gate lost the tail"
                );
                assert!(!g.fence_only && g.takeover, "{g:?}");
                S3Result::SegmentPut(Ok(()))
            }
            S3Op::LeaseSwap { .. } => S3Result::LeasePut(Ok(tag())),
            S3Op::InboxRun { .. } => S3Result::InboxRun(Ok(Vec::new())),
            S3Op::InboxDrain { .. } => S3Result::InboxDrain(Ok(Vec::new())),
            S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
            S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
            S3Op::LeaseGet => {
                let body = h
                    .core
                    .lease
                    .held
                    .as_ref()
                    .map_or(own.clone(), |(l, _)| l.clone());
                S3Result::LeaseGet(Ok(Some((body, tag()))))
            }
            other => panic!("unexpected S3 op: {other:?}"),
        };
        acts = h.step(Event::S3 { op, result });
    }
    assert_eq!(
        puts, 1,
        "the re-claim shipped no marker of its own: {seen} job {:?} gate {:?} held {} stats takeovers {}",
        h.core.job(),
        h.core.lease.gate,
        h.core.lease.held.is_some(),
        h.core.stats.takeovers
    );
    assert!(
        h.core.lease.gate.is_none(),
        "the re-claim's gate did not complete"
    );
    assert_eq!(h.core.stats.reclaim_gate_lost_tail, 0);
    assert_eq!(
        h.core.stats.tail_done_skipped, 0,
        "tail rows skipped as done"
    );
    assert_eq!(h.core.stats.tail_abandoned_over_executed, 0);
    assert!(
        matches!(
            h.meta.completed_outcome(rid).expect("read the outcome"),
            Some(constellation_meta::CompletedOutcome::Executed { .. })
        ),
        "the tail's row was not executed by the re-claim's gate"
    );
    assert!(h
        .meta
        .lookup(ROOT_INO, "carried")
        .expect("lookup")
        .is_some());
    assert_eq!(h.meta.takeover_gate_pending().expect("read the fact"), None);
    // The held settle, asked again, is answered from the dedup.
    let out = h.step(forward(121, rid, op, true));
    let refused = h.core.stats.settles_refused;
    assert_eq!(refused, 0, "the settle was refused for good: {out:?}");
}

/// A restored, fenced hold of node 1.
fn restored_fenced() -> Cluster {
    let mut c = Cluster::new(&[1, 2]);
    pend(c.node(1), 1);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(
        c.node(1).core.lease.gate.is_some_and(|g| g.fence_only),
        "not restored fenced (the test is vacuous)"
    );
    c
}

/// An inbox drain that lands on a fence-only gate runs nothing: the drain is
/// a step of the gate's journal work, which cannot run inside an epoch (it
/// would execute older epochs' batches before the tail is back).
#[test]
fn a_drain_landing_on_a_fence_only_gate_runs_nothing() {
    let mut c = restored_fenced();
    let h = c.node(1);
    let now = h.clk();
    h.core.gate_drain = Some((1, OpId(77), now.wait));
    let mut out = Vec::new();
    h.core.on_gate_drain(
        now,
        1,
        OpId(77),
        S3Result::InboxDrain(Ok(Vec::new())),
        &h.meta,
        &mut out,
    );
    assert!(
        h.core.lease.gate.is_some_and(|g| !g.drained),
        "the drain ran under the fence"
    );
}

/// A marker PUT's landing is no step of a fence-only gate: no bookkeeping,
/// nothing announced, the sequence untouched.
#[test]
fn a_marker_landing_on_a_fence_only_gate_changes_nothing() {
    let mut c = restored_fenced();
    let h = c.node(1);
    let (now, next) = (h.clk(), h.core.ship.next_seq);
    let mut out = Vec::new();
    h.core
        .marker_landed(now, next, &h.meta, &mut out)
        .expect("marker_landed");
    assert!(out.is_empty(), "{out:?}");
    assert_eq!(h.core.ship.next_seq, next);
    assert!(h.core.lease.gate.is_some_and(|g| !g.marker_shipped));
}

/// A marker asked of a fence-only gate (a retry of the first epoch's gate,
/// in flight when the lease was held again) ships nothing and ends its job
/// rather than holding the slot.
#[test]
fn a_marker_for_a_fence_only_gate_ships_nothing_and_ends_its_job() {
    let mut c = restored_fenced();
    let h = c.node(1);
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
    let (now, mut out) = (h.clk(), Vec::new());
    h.core.issue_marker(now, 0, &h.meta, &mut out);
    assert!(
        out.iter().all(|a| !matches!(
            a,
            Action::S3 {
                req: S3Op::SegmentPut { .. },
                ..
            }
        )),
        "a marker shipped for a fence-only gate: {out:?}"
    );
    assert!(h.core.job().is_none(), "the job holds the slot");
    assert!(h.core.lease.gate.is_some_and(|g| g.fence_only));
}

/// The ungated-execution tripwire fires on a hold whose lease's gate is
/// owed and which has none in force, counts, and is silent when the gate is
/// there or nothing is owed (`debug_assert` panics in debug builds, after
/// the counter).
#[test]
fn the_ungated_execution_tripwire_counts_only_an_owed_gate_in_force_of_none() {
    let mut c = restored_fenced();
    let fire = |h: &mut Harness| {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            h.core.tripwire_ungated_exec(&h.meta)
        }));
    };
    let h = c.node(1);
    fire(h);
    assert_eq!(
        h.core.stats.ungated_exec_on_gated_hold, 0,
        "fired under a gate"
    );
    h.core.lease.gate = None;
    fire(h);
    assert_eq!(h.core.stats.ungated_exec_on_gated_hold, 1, "did not fire");
    h.meta
        .persist_takeover_gate_pending(None)
        .expect("clear the fact");
    // (This process is the fact's only writer: the cached view is dropped
    // for the edit made behind its back.)
    h.core.bk.gate_fact_cache = crate::core::backup::GateFactCache::Unknown;
    fire(h);
    assert_eq!(
        h.core.stats.ungated_exec_on_gated_hold, 1,
        "fired with nothing owed"
    );
}

/// F-b as a tripwire: a settle about to be refused for good while this node
/// holds the rid's row in a tail it owes, within the tail's contiguous
/// hold, is counted (the op happened in that tail); a rid with no row, or
/// whose row lies above the hold, is not.
#[test]
fn a_settle_refused_over_a_row_of_an_owed_tail_is_counted() {
    let rid = |seq| Rid {
        node: 2,
        incarnation: 1,
        seq,
    };
    // Rows 1 and 3 (a gap at 2): contiguous through 1.
    let (mut h, _) = claim_up_to_the_marker(&[tail_row(1, 11, "a"), tail_row(3, 13, "c")]);
    assert_eq!(
        Replica::backup_acked(&h.meta, 1),
        Some(1),
        "the tail is not as the test needs it"
    );
    let op = h.create("x");
    let refuse = |h: &mut Harness, seq| {
        let _ = h
            .core
            .settle_refusal(rid(seq), Some(&op), crate::core::Asker::Remote, &h.meta);
        h.core.stats.settle_refused_with_row_in_unshipped_tail
    };
    assert_eq!(refuse(&mut h, 99), 0, "a rid with no row was counted");
    assert_eq!(refuse(&mut h, 13), 0, "a row above the hold was counted");
    assert_eq!(
        refuse(&mut h, 11),
        1,
        "a row within the hold was not counted"
    );
}

/// S1's tripwire: a re-claim whose gate names no tail although the fact of
/// the gate it follows named one and the tail is still stored is counted.
#[test]
fn a_re_claim_that_lost_its_tail_is_counted() {
    // (The tail is stored; the claim finds no role to name it by.)
    let mut h = Harness::new(1);
    h.core.cfg.takeover_promise_check = false;
    h.meta
        .backup_append(1, &[tail_row(1, 11, "carried")])
        .expect("stored");
    h.meta
        .persist_takeover_gate_pending(Some(gate_fact(2, Some(1))))
        .expect("write the fact");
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
    let (get, _) = only_s3(&out);
    let acts = h.step(Event::S3 {
        op: get,
        result: S3Result::LeaseGet(Ok(Some((lease_of(3, 1, h.now.0 - 1), tag())))),
    });
    let seen = drive_job_from(&mut h, acts);
    assert!(
        h.core.stats.takeovers >= 1,
        "the claim did not land: {seen}"
    );
    assert_eq!(h.core.stats.reclaim_gate_lost_tail, 1);
}

/// A gate that only fences fences, and ships nothing: the view's gates.
#[test]
fn a_fence_only_gate_fences_and_nothing_ships() {
    let cfg = Config::defaults(1, 1);
    let now = Now::same(5_000_000);
    let mut h = Harness::new(1);
    h.hold(1, Some(PendingGate::fence_only(1)));
    assert!(h.core.lease.fenced());
    assert_eq!(h.core.lease.new_mutation_epoch(now, &cfg), None);
    assert_eq!(h.core.lease.ship_epoch(now, &cfg), None);
    assert_eq!(h.core.lease.journal_ship_epoch(now, &cfg), None);
}

/// U7t (ADR-87): a transfer of the hold to a node that runs `ack=s3` is
/// refused (T7) before any record is written: the node holds nothing and
/// its acquisition ends. The setting is per mount, so a carried lease of
/// another node's policy reaches it. The giver's record stays `Given`.
#[test]
fn a_transfer_is_not_taken_under_ack_s3() {
    let mut c = Cluster::new(&[1, 2]);
    c.node(2).core.cfg.ack_s3 = true;
    let (to, req) = c.ask(2);
    assert_eq!(to, 1);
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).unwrap();
    assert!(is_hold(&answer, 1, OfferKind::Transfer), "{answer:?}");
    c.hear(2, 1, req, answer);
    assert!(
        !c.node(2).core.lease.epoch_held(),
        "the hold was adopted under ack=s3"
    );
    assert_eq!(c.rec(2), None, "a record of a hold this node never took");
    assert_eq!(c.node(2).core.stats.epoch_hold_refused_under_s3, 1);
    assert_eq!(c.node(2).core.stats.epoch_hold_adopted_under_s3, 0);
    assert_eq!(c.node(2).core.stats.epoch_hold_transfers_taken, 0);
    assert!(c.node(2).core.job.is_none(), "the acquisition did not end");
    assert_eq!(c.holders(), Vec::<NodeId>::new());
    assert_eq!(c.rec(1), Some(c.given(1, 2)));
    // The same offer without ack=s3 is taken (the test's premise).
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    assert_eq!(c.holders(), vec![2]);
    assert_eq!(c.node(2).core.stats.epoch_hold_refused_under_s3, 0);
}

/// U7p (ADR-87): a hold persisted under another `ack` setting is not
/// restored at a restart under `ack=s3`: the node holds nothing and owes
/// the epoch's move.
#[test]
fn a_persisted_hold_is_not_restored_under_ack_s3() {
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, false);
    assert_eq!(c.rec(2), Some(c.held(1, 2)));
    c.node(2).core.cfg.ack_s3 = true;
    c.restart(2);
    c.report(2, true, true, false);
    assert!(!c.node(2).core.lease.epoch_held(), "restored under ack=s3");
    assert_eq!(c.node(2).core.stats.epoch_hold_refused_under_s3, 1);
    assert_eq!(c.node(2).core.stats.epoch_hold_adopted_under_s3, 0);
    assert!(
        c.node(2).core.pr.owes_move.is_some(),
        "its move is owed instead"
    );
    assert_eq!(c.node(2).meta.holder_epoch(), 0, "captures under no hold");
}

/// U7n (ADR-87): a node under `ack=s3` ignores the giver's nudge: asking
/// for a hold it would refuse only repeats the refusal at every round.
#[test]
fn a_nudge_is_ignored_under_ack_s3() {
    let nudge = |c: &mut Cluster| {
        let key = c.key;
        c.node(2).step(Event::Peer {
            from: 1,
            msg: PeerMsg::EpochHoldNudge { key, n: XferNo(1) },
        })
    };
    let mut c = Cluster::new(&[1, 2]);
    let out = nudge(&mut c);
    assert!(
        lease_request(&out).is_some(),
        "premise: a node without ack=s3 asks: {out:?}"
    );
    let mut c = Cluster::new(&[1, 2]);
    c.node(2).core.cfg.ack_s3 = true;
    let out = nudge(&mut c);
    assert!(lease_request(&out).is_none(), "{out:?}");
    assert_eq!(c.node(2).core.stats.epoch_hold_nudges_ignored_unfit, 1);
}

/// What a node does about the lease object `object` with S3 back: whether it
/// closed its epoch, whom it asked for promises or kept rows, and whether it
/// sent a lease CAS (answered as landed). Its poll runs, then an
/// acquisition.
fn claim_of(h: &mut Harness, key: Carrier, object: &Lease) -> (bool, BTreeSet<NodeId>, bool) {
    claim_answered(h, key, object, |_| Ok(tag())).0
}

/// [`claim_of`] with `answer` for the CAS of a lease, and what the node does then.
fn claim_answered(
    h: &mut Harness,
    key: Carrier,
    object: &Lease,
    mut answer: impl FnMut(&Lease) -> Result<replicix_objcas::LeaseTag, CasFailure>,
) -> ((bool, BTreeSet<NodeId>, bool), Vec<Action>) {
    let (mut closed, mut asked, mut swapped) = (false, BTreeSet::new(), false);
    h.step(roster_ev(vec![1, 2], h.clk().wait));
    h.core
        .lease
        .observe(h.clk(), Some(&(object.clone(), tag())));
    h.advance(10);
    let mut out = h.step(roster_ev(vec![1, 2], h.clk().wait));
    h.core.start(h.clk(), &h.meta, &mut out);
    for round in 0..200 {
        if round == 100 {
            out.extend(h.step(Event::Control {
                op: OpId(900),
                req: Control::Acquire,
            }));
        }
        for (to, m) in sends(&out) {
            if matches!(m, PeerMsg::SealTail { .. } | PeerMsg::PromiseRequest { .. }) {
                asked.insert(to);
            }
        }
        let mut next = Vec::new();
        for action in std::mem::take(&mut out) {
            match action {
                Action::EpochClose { .. } => {
                    closed = true;
                    next.extend(h.step(epoch_report(key, false, false, false, true)));
                }
                Action::UploadDirtyChunks { op, .. } => next.extend(h.step(Event::UploadsDone {
                    op,
                    result: UploadResult::Done { held: 0 },
                })),
                Action::S3 { op, req } => {
                    let result = match req {
                        S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                        S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                        S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((object.clone(), tag())))),
                        S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                        S3Op::LeaseSwap { lease, .. } => {
                            swapped = true;
                            S3Result::LeasePut(answer(&lease))
                        }
                        _ => continue,
                    };
                    next.extend(h.step(Event::S3 { op, result }));
                }
                Action::SetTimer {
                    id,
                    kind: TimerKind::Poll,
                    ..
                } if round < 100 => next.extend(h.step(Event::Timer { id })),
                _ => {}
            }
        }
        out = next;
        if swapped {
            break;
        }
        // (Past the object's end: a taker claims too.)
        h.advance(200);
    }
    ((closed, asked, swapped), out)
}

/// A carrier's power loss under its hold: a row a member acknowledged was not
/// on the carrier's disk yet. The restart takes the hold up again from its
/// record and closes the epoch, but that record no longer proves that its
/// journal has every row: with a CAS that was in doubt still landing, the
/// claim asks the member. Fails without the rule for a hold from before the
/// start: the claim went over the member's rows. Without a power loss the
/// hold owner asks nobody.
#[test]
fn a_hold_taken_up_again_after_a_power_loss_is_no_proof_of_its_rows() {
    for power_loss in [false, true] {
        // Before the cluster: the store in it ends before the folder goes.
        let dir = tempfile::tempdir().unwrap();
        let mut c = Cluster::new(&[1, 2]);
        let (key, held) = (c.key, c.held(0, 1));
        let carried = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
        let earlier = Lease {
            expires_unix_ms: carried.expires_unix_ms - 1,
            holder_wait_ms: carried.holder_wait_ms - 1,
            ..carried.clone()
        };
        let on_disk = |h: &mut Harness| {
            h.meta = Meta::open(dir.path()).unwrap();
            h.meta.set_node_prefix(1).unwrap();
            h.meta.settle_deleg_grant_horizon(h.clk()).unwrap();
        };
        let h = c.node(1);
        on_disk(h);
        h.meta.set_holder_epoch(1);
        h.meta
            .persist_epoch(
                "1-1",
                &[1, 2],
                &Default::default(),
                0,
                "active",
                Some((1, 1)),
            )
            .unwrap();
        h.meta.persist_epoch_hold_record(Some(&held)).unwrap();
        h.meta.arm_power_loss_for_tests().unwrap();

        // A client's op, answered once member 2 has its row.
        let (rid, op) = (h.rid(1), h.create("kept"));
        h.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        let through = h.meta.journal_tip().unwrap();
        let out = h.step(Event::Peer {
            from: 2,
            msg: PeerMsg::StreamAheadAck { epoch: 1, through },
        });
        let answered = |a: &Action| matches!(a, Action::Reply { rid: r, .. } if *r == rid);
        assert!(out.iter().any(answered), "{out:?}");

        if power_loss {
            let gone = Meta::open_in_memory().unwrap();
            std::mem::replace(&mut h.meta, gone).drop_losing_unsynced_for_tests();
            on_disk(h);
            c.restart(1);
            c.report(1, true, true, false);
            assert_eq!(c.holders(), [1], "the hold is taken up again");
        }
        let h = c.node(1);
        let kept = h.meta.journal_tip().unwrap() == through;
        assert_eq!(kept, !power_loss);

        // S3 is back and shows the lease before the carried one, whose CAS is
        // in doubt; the owner closes the epoch. Then that CAS lands.
        h.core.lease.held = None;
        h.core.lease.last_seen = Some(earlier);
        assert!(h.core.end_epoch_hold(&h.meta, true));
        h.step(epoch_report(key, false, false, false, true));
        h.core.lease.note_object(&carried);
        h.core.cfg.kept_fetch_skipped = false;
        h.core.cfg.takeover_promise_check = false;
        let (_, asked, swapped) = claim_of(h, key, &carried);
        let want = BTreeSet::from_iter(power_loss.then_some(2));
        assert_eq!((asked, swapped), (want, !power_loss), "{power_loss}");
    }
}

/// The holder restarts under its hold, and the renewal its claim covers never
/// landed. The members answer nothing before the lease moves, so a claim asks
/// them nothing.
#[test]
fn a_restarted_holder_claims_a_lease_from_before_the_claimed_renewal() {
    let mut h = Harness::new(1);
    renewal_out(&mut h, 0);
    let object = h.core.lease.held.as_ref().unwrap().0.clone();
    let carried = acks(&mut h, "2-1");
    h.step(epoch_report(carried, true, true, false, false));
    restarted(&mut h);
    h.step(epoch_report(carried, true, true, false, false));
    assert!(h.core.lease.epoch_held(), "the hold is not restored");
    h.core.cfg.kept_fetch_skipped = false;
    h.core.cfg.takeover_promise_check = false;
    let got = claim_of(&mut h, carried, &object);
    assert_eq!(
        got,
        (true, BTreeSet::new(), true),
        "(closed, asked, swapped)"
    );
}

/// Node 1's renewal landed and got no answer; then it acked an epoch with node 2,
/// which is active. The lease as S3 has it.
fn after_an_unanswered_renewal() -> (Cluster, Lease) {
    let mut hs = vec![Harness::new(1), Harness::new(2)];
    let (op, sent) = renewal_out(&mut hs[0], 0);
    hs[0].step(Event::S3 {
        op,
        result: S3Result::LeasePut(Err(CasFailure::Failed("timed out".into()))),
    });
    let key = acks(&mut hs[0], "2-1");
    let members = vec![1, 2];
    let mut c = Cluster {
        hs,
        key,
        members: members.clone(),
        ops: 100,
    };
    for id in members {
        c.report(id, true, true, false);
    }
    c.node(2).core.lease.cached_holder = Some(1);
    assert_eq!(c.holders(), [1]);
    (c, sent)
}

/// S3 is back for the other member first and shows the renewed lease. The hold of the
/// epoch stands, so the member does not leave it, nor claim the lease.
#[test]
fn a_member_stays_in_an_epoch_after_an_unanswered_renewal() {
    let (mut c, object) = after_an_unanswered_renewal();
    let key = c.key;
    let got = claim_of(c.node(2), key, &object);
    assert_eq!(got, (false, BTreeSet::new(), false));
}

/// The same with the hold given to node 2: node 1 does not claim its lease again
/// beside it.
#[test]
fn a_giver_claims_nothing_after_an_unanswered_renewal() {
    let (mut c, object) = after_an_unanswered_renewal();
    let key = c.key;
    c.exchange(2, 1, false);
    assert_eq!(c.holders(), [2]);
    c.node(1).core.cfg.kept_fetch_skipped = false;
    let got = claim_of(c.node(1), key, &object);
    assert_eq!(got, (false, BTreeSet::new(), false));
}

/// ADR-118: this node promises the epoch `1-1` of `members` and acks it, as
/// `EpochManager::handle_propose_checked`: the gate, the row, then the claim and the seals.
fn joins(h: &mut Harness, members: &[NodeId]) -> crate::core::EpochAckClaim {
    let clk = h.clk();
    assert!(h.meta.promise_join_begin(clk).unwrap());
    h.meta
        .join_epoch("1-1", members, &Default::default(), 1, None)
        .unwrap();
    let view = h.core.epoch_claim_view(clk);
    crate::core::EpochAckClaim {
        node: h.core.cfg.node_id,
        claim: view.claim(members),
        known: view.known,
        sealed: h.meta.sealed_bodies().unwrap(),
    }
}

/// Node 1 with a lease, its ack for an epoch with node 2, and the lease.
fn an_early_ack() -> (Harness, crate::core::EpochAckClaim, Lease) {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let lease = h.core.lease.held.as_ref().unwrap().0.clone();
    let ack = joins(&mut h, &[1, 2]);
    assert!(ack.claim.is_some_and(|c| c.may_carry));
    (h, ack, lease)
}

/// Node `h` answers node 3's claim of `lease`: whether it sealed the tenure. `closed_hold`:
/// node 3 had the hold of the epoch that carries it, and closed it.
fn seals_for(h: &mut Harness, lease: &Lease, closed_hold: bool) -> bool {
    let seals = h.core.stats.seal_kept_refused_epoch_open;
    h.step(Event::Peer {
        from: 3,
        msg: PeerMsg::SealTail {
            req: OpId(70),
            epoch: lease.epoch,
            config_version: lease.config_version,
            from: 0,
            key: lease.renewal_key(),
            kept: true,
            tenure: (lease.holder, lease.epoch),
            closed_hold,
        },
    });
    let refused = h.core.stats.seal_kept_refused_epoch_open > seals;
    let sealed = h.meta.sealed_tenures().unwrap();
    let sealed = sealed.contains(&(lease.holder, lease.epoch));
    assert_ne!(sealed, refused);
    sealed
}

/// Node 2 sealed node 1's lease for the claim of node 3, and that claim came too late: node 1
/// had written its lease again. Once node 2 has seen that, it acknowledges the rows of an
/// epoch that carries the lease. If it refused them, no other member of a pair could, and the
/// epoch would never end. It is the same at node 1, asked before it took its lease back.
#[test]
fn a_seal_for_a_claim_that_came_too_late_ends_with_the_next_body() {
    type Write = fn(&mut Lease);
    let writes: [(&str, bool, Write); 6] = [
        ("nothing yet", true, |_| {}),
        ("a waiter", true, |l| l.wanted_by.push(3)),
        // (Node 3 may try again with the answers that it has: the key is the same.)
        ("a change of the backups", true, |l| {
            *l = l.reconfigured(vec![2], replicix_objcas::AckPolicy::Backup)
        }),
        ("a renewal", false, |l| l.holder_wait_ms += 1),
        ("a re-claim after a restart", false, |l| {
            l.config_version += 1;
            l.holder_wait_ms = 1;
        }),
        // (Also one whose last renewal this node did not see.)
        ("a release", true, |l| {
            l.config_version += 1;
            l.holder_wait_ms += 1;
            l.released = true;
        }),
    ];
    for me in [1, 2] {
        for (what, refuses, write) in writes {
            let (_, _, lease) = an_early_ack();
            let mut h = Harness::new(me);
            assert!(seals_for(&mut h, &lease, false));
            let mut now = lease.clone();
            write(&mut now);
            h.core.lease.note_object(&now);
            assert_eq!(h.core.sealed_hold_stream(1, 1), refuses, "{me}: {what}");

            // The hold of the epoch is at the next number, at the other member.
            h.core.epoch.open = true;
            h.core.pr.carried = Some(carrier_of(&now));
            let hold = h.core.sealed_hold_stream(2, 3 - me);
            let ended = now.released;
            assert_eq!(hold, refuses && !ended, "{me}: {what}, the hold");
        }
    }
}

/// What the end of a seal rests on, at the lease store itself: once S3 has had a later body,
/// a claim that is still under way can't land. If it has landed, though its answer was lost,
/// no later body of the old tenure follows it.
#[test]
fn a_late_claim_and_a_later_body_exclude_each_other() {
    use replicix_objcas::{LeaseMode, LeaseStore};
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let (_, _, lease) = an_early_ack();
    let claim = Lease {
        holder: 3,
        epoch: 2,
        config_version: 0,
        ..lease.clone()
    };
    let mut renewed = lease.clone();
    renewed.holder_wait_ms += 1;
    let mut reclaimed = renewed.clone();
    reclaimed.config_version += 1;
    for later in [renewed, reclaimed] {
        for claim_first in [false, true] {
            let (claims, writes) = rt.block_on(async {
                let store = std::sync::Arc::new(object_store::memory::InMemory::new());
                let leases = LeaseStore::new(store, "p0", LeaseMode::Cas);
                let read = leases.try_create(&lease).await.unwrap();
                if claim_first {
                    let claims = leases.try_swap(&claim, &read).await.is_ok();
                    (claims, leases.try_swap(&later, &read).await.is_ok())
                } else {
                    let writes = leases.try_swap(&later, &read).await.is_ok();
                    (leases.try_swap(&claim, &read).await.is_ok(), writes)
                }
            });
            assert_eq!((claims, writes), (claim_first, !claim_first));
        }
    }
}

/// The order of the reads does not matter. An old read gives no proof unless its body is later
/// than the sealed one, and after a fence, or a claim that landed, none counts.
#[test]
fn an_old_read_ends_no_seal_that_still_counts() {
    let (_, _, first) = an_early_ack();
    let mut second = first.clone();
    second.holder_wait_ms += 10;
    let taken = Lease {
        holder: 3,
        epoch: 2,
        ..second.clone()
    };
    let fenced = second.fenced_for_retirement(1, 0);
    assert_eq!(fenced.retired_tenure(), Some(1));
    let older = Lease {
        config_version: taken.config_version + 1,
        holder_wait_ms: 0,
        ..second.clone()
    };
    // The body that was sealed, the reads in the order in which they arrive, the outcome.
    let cases: [(&str, &Lease, Vec<&Lease>, bool); 7] = [
        ("an older body", &second, vec![&first], true),
        ("the same body", &second, vec![&second, &first], true),
        ("sealed again later", &second, vec![&second], true),
        ("later, then older", &first, vec![&second, &first], false),
        ("the claim landed", &second, vec![&taken, &second], true),
        ("a fence", &fenced, vec![&second], true),
        // (By the version and the end of the later lease that names its tail.)
        ("an older tenure", &older, vec![&second], true),
    ];
    for (what, sealed, reads, counts) in cases {
        for restart in [false, true] {
            let mut h = Harness::new(2);
            // (An earlier claim that came to nothing.)
            assert!(seals_for(&mut h, &first, false));
            seal_as(&mut h, sealed);
            if restart {
                h.core.bk.sealed_tenures.clear();
                h.core.bk.sealed_unread = true;
                assert!(h.core.backup_sealed_known(&h.meta));
            }
            for read in reads.iter().copied() {
                h.core.lease.note_object(read);
            }
            let refuses = h.core.sealed_hold_stream(1, 1);
            assert_eq!(refuses, counts, "{what}, restarted {restart}");
        }
    }
}

/// Node `h` seals the tenure that a claim of `lease` would end, as of that body.
fn seal_as(h: &mut Harness, lease: &Lease) {
    let tenure = (lease.holder, lease.retired_tenure().unwrap_or(lease.epoch));
    let body = (lease.config_version, &lease.renewal_key());
    let done = h.core.seal_lease_tenure(tenure, body, false, &h.meta);
    assert_eq!(done, Some(true));
}

/// Node 2 sealed node 1's lease for a claim that came too late, and then claims the renewed
/// lease itself: its own seal is of that body before its claim goes out.
#[test]
fn a_claimant_raises_the_seal_that_it_has() {
    let (_, _, lease) = an_early_ack();
    let mut h = Harness::new(2);
    assert!(seals_for(&mut h, &lease, false));
    let mut renewed = lease.clone();
    renewed.holder_wait_ms += 1;
    h.core.lease.note_object(&renewed);
    assert!(!h.core.sealed_hold_stream(1, 1), "setup");
    assert!(h.core.prepare_tail_for_claim(&renewed, &h.meta));
    assert!(h.core.sealed_hold_stream(1, 1));
}

/// Node 2 promised an epoch with node 1 and its core has not heard of it: the epoch may
/// carry node 1's lease, so node 2 seals it only for the owner of the epoch's hold.
#[test]
fn a_promise_that_the_core_has_not_heard_of_refuses_a_seal() {
    let (_, _, lease) = an_early_ack();
    for promised in [false, true] {
        let mut h = Harness::new(2);
        if promised {
            joins(&mut h, &[1, 2]);
        }
        assert_eq!(seals_for(&mut h, &lease, false), !promised);
        assert!(seals_for(&mut h, &lease, true));
    }
}

/// A change of the root's mode.
fn chmod_root(mode: u32) -> MutateOp {
    MutateOp::Setattr {
        ino: ROOT_INO,
        mode: Some(mode),
        uid: None,
        gid: None,
        size: None,
        atime_ns: None,
        mtime_ns: None,
    }
}

fn root_mode(h: &Harness) -> u32 {
    h.meta.getattr(ROOT_INO).unwrap().unwrap().mode & 0o777
}

/// The write of [`write_meanwhile`], of node 1.
const LATE: Rid = Rid {
    node: 1,
    incarnation: 1,
    seq: 900,
};

/// A write of the FUSE fast path, on another thread than the core.
fn write_meanwhile(meta: &constellation_meta::Meta) {
    let _class = constellation_meta::PendingClass::set(meta.session().published_class());
    // (Refused, with nothing written, once the hold is over in the store.)
    let _ = constellation_meta::execute_mutate(meta, &chmod_root(0o700), Some(LATE));
}

/// Whether `h`'s journal says that the late write ran.
fn late_ran(h: &Harness) -> bool {
    ran(h, LATE)
}

/// Whether `h`'s journal says that `op` ran.
fn ran(h: &Harness, op: Rid) -> bool {
    let rows = Replica::take_journal(&h.meta, 100).unwrap();
    rows.iter()
        .any(|(_, r)| matches!(r, constellation_meta::LogRecord::Completed { rid } if *rid == op))
}

/// The fast path writes while the owner's core gives the hold away. Before the store stops
/// taking writes, the hold is not given; after it, the write is refused. Fails before: the row
/// stayed in the journal of a node that no longer has the hold.
#[test]
fn a_write_while_the_hold_is_given_away_is_not_left_behind() {
    let _faults = Faults;
    for (hook, in_time) in [
        (&hold_faults::AFTER_A_LOOK, true),
        (&hold_faults::AFTER_THE_LAST_LOOK, false),
        (&hold_faults::MEANWHILE, false),
    ] {
        let mut c = Cluster::new(&[1, 2]);
        hook.with(|w| w.set(Some(write_meanwhile)));
        let (_, req) = c.ask(2);
        let out = c.serve(1, 2, req);
        let answer = answer_to(&out, 2).expect("an answer");
        let kept = matches!(answer, HandoffAnswer::Declined { .. });
        assert_eq!(kept, in_time);
        let h = c.node(1);
        assert_eq!(late_ran(h), kept);
        assert_eq!(h.core.lease.epoch_held(), kept);
        assert_eq!(h.meta.holder_epoch() != 0, kept);
        if kept {
            // The hold goes on as before.
            let class = h.meta.session().published_class();
            assert!(class.gated() && !class.is_archive(), "{class:?}");
            create_nowait(h, 1, "next");
            assert_eq!(c.rec(1), Some(c.held(0, 1)));
        }
    }
}

thread_local! {
    /// What [`write_and_read_meanwhile`] saw.
    static READ_WAITS: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// [`write_meanwhile`], then a read of what it changed, if it ran.
fn write_and_read_meanwhile(meta: &constellation_meta::Meta) {
    write_meanwhile(meta);
    if !Replica::journal_is_empty(meta).unwrap() {
        let keys = [constellation_meta::ReadKey::Ino(ROOT_INO)];
        READ_WAITS.with(|w| w.set(Some(meta.durability_pending(&keys))));
    }
}

/// A give that is declined leaves the hold's rules in place for the writes and reads of other
/// threads, at every moment: a row has the class of the hold, and a read of it waits for a
/// member. Fails with the rules taken back before the give is certain: the row was the
/// archive's, which a later gate may drop, while a member's word could answer its client.
#[test]
fn a_declined_give_never_leaves_the_rules_of_the_hold() {
    let _faults = Faults;
    let mut wrong = Vec::new();
    for (what, hook, record_fails) in [
        // The record cannot be written: the write comes right after the tenure is back.
        (
            "after the tenure is back",
            &hold_faults::AFTER_A_TENURE,
            true,
        ),
        // A row that is in time declines the give, wherever the rules are published.
        (
            "after the rules are published",
            &hold_faults::AFTER_DURABLE,
            false,
        ),
    ] {
        READ_WAITS.with(|w| w.set(None));
        let mut c = Cluster::new(&[1, 2]);
        let (_, req) = c.ask(2);
        hold_faults::WRITE.with(|w| w.set(record_fails));
        hook.with(|w| w.set(Some(write_and_read_meanwhile)));
        let out = c.serve(1, 2, req);
        hold_faults::WRITE.with(|w| w.set(false));
        let kept = declined(&answer_to(&out, 2).expect("an answer"));
        assert!(
            hook.with(std::cell::Cell::take).is_none(),
            "{what}: no write"
        );
        let h = c.node(1);
        assert!(kept || !record_fails, "{what}");
        let class = Replica::journal_class_of_rid(&h.meta, LATE).map(|(_, class)| class);
        let of_the_hold = class.is_some_and(|class| class.gated() && !class.is_archive());
        let read_waits = READ_WAITS.with(std::cell::Cell::get);
        // (After a give the store refuses the write.)
        let right = if kept {
            of_the_hold && read_waits == Some(true)
        } else {
            class.is_none()
        };
        if !right {
            wrong.push((what, kept, class, read_waits));
        }
    }
    assert!(
        wrong.is_empty(),
        "(when, declined, class of the row, a read waits): {wrong:?}"
    );
}

/// The messages in `todo`, and what follows from them, between the nodes until a client has
/// its answer: at most `rounds` of 100 ms. The answers to clients, by node.
/// `acked`: a member acknowledges any row; otherwise the member's core decides.
fn exchange_messages(
    c: &mut Cluster,
    mut todo: Vec<(NodeId, Action)>,
    rounds: usize,
    acked: bool,
) -> Vec<(NodeId, Rid, ClientReply)> {
    let mut answers = Vec::new();
    for _ in 0..rounds {
        if !answers.is_empty() {
            break;
        }
        while !todo.is_empty() {
            let (id, action) = todo.remove(0);
            match action {
                Action::Send {
                    to,
                    msg: PeerMsg::StreamAhead { epoch, txs, .. },
                } if acked => {
                    // (A member acknowledges a hold's rows.)
                    let Some(through) = txs.last().map(|t| t.last) else {
                        continue;
                    };
                    let msg = PeerMsg::StreamAheadAck { epoch, through };
                    let out = c.node(id).step(Event::Peer { from: to, msg });
                    todo.extend(out.into_iter().map(|a| (id, a)));
                }
                Action::Send { to, msg } if c.members.contains(&to) => {
                    let out = c.node(to).step(Event::Peer { from: id, msg });
                    todo.extend(out.into_iter().map(|a| (to, a)));
                }
                Action::Reply { rid, reply, .. } => answers.push((id, rid, reply)),
                _ => {}
            }
        }
        for id in c.members.clone() {
            let h = c.node(id);
            h.advance(100);
            let now = h.clk().wait;
            let due: Vec<TimerId> = h
                .core
                .timers
                .iter()
                .filter(|(_, (_, at))| matches!(at, TimerAt::Wait(w) if *w <= now))
                .map(|(id, _)| *id)
                .collect();
            for timer in due {
                let out = h.step(Event::Timer { id: timer });
                todo.extend(out.into_iter().map(|a| (id, a)));
            }
        }
    }
    answers
}

/// The write that the store refused during the give goes through the core, as every refused
/// one: it runs once, at the new owner, and its client hears that it did.
#[test]
fn a_write_refused_while_the_hold_is_given_away_runs_at_the_new_owner() {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2, 3]);
    let (_, req) = c.ask(2);
    hold_faults::MEANWHILE.with(|w| w.set(Some(write_meanwhile)));
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).expect("an answer");
    c.hear(2, 1, req, answer);
    assert_eq!(c.holders(), [2]);
    assert!(!late_ran(c.node(1)), "it ran at the giver");
    let out = c.node(1).step(Event::Submit {
        policy: Policy::Client,
        rid: LATE,
        op: chmod_root(0o700),
        tag: Default::default(),
    });
    let todo = out.into_iter().map(|a| (1, a)).collect();
    let answers = exchange_messages(&mut c, todo, 30, true);
    assert_eq!(root_mode(c.node(2)), 0o700);
    assert!(late_ran(c.node(2)) && !late_ran(c.node(1)));
    let [(1, LATE, ClientReply::Outcome(MutateOutcome::Accepted { .. }))] = &answers[..] else {
        panic!("{answers:?}");
    };
}

/// A crash of either node during a give leaves one owner: the giver until its record says
/// `Given`, then the taker once it hears of it (again). What was confirmed is in the log: the
/// journal is empty at every give.
#[test]
fn a_crash_while_the_hold_is_given_away_leaves_one_owner() {
    // The giver, after its tenure ended in the store and before the record.
    let mut c = Cluster::new(&[1, 2]);
    let h = c.node(1);
    h.core.clear_holder_epoch(&h.meta);
    c.restart(1);
    c.report(1, true, true, false);
    assert_eq!(c.holders(), [1]);
    assert_ne!(c.node(1).meta.holder_epoch(), 0);
    // The giver, after the record and before its answer is heard.
    let mut c = Cluster::new(&[1, 2]);
    c.exchange(2, 1, true);
    c.restart(1);
    c.report(1, true, true, false);
    assert!(c.holders().is_empty(), "the record says that it is given");
    assert_eq!(c.node(1).meta.holder_epoch(), 0);
    c.recover(1, 2);
    assert_eq!(c.holders(), [2]);
    // The taker, before it hears the answer, and after.
    for heard in [false, true] {
        let mut c = Cluster::new(&[1, 2]);
        c.exchange(2, 1, !heard);
        c.restart(2);
        c.report(2, true, true, false);
        if !heard {
            assert!(c.holders().is_empty());
            c.recover(1, 2);
        }
        assert_eq!(c.holders(), [2], "heard: {heard}");
        assert_ne!(c.node(2).meta.holder_epoch(), 0);
    }
}

/// `claimant` takes the lease `object` once S3 is back, with `slack`: the claim, its
/// collection of the kept rows and its gate.
fn claims_after_the_epoch(c: &mut Cluster, claimant: NodeId, slack: u32, object: &Lease) {
    for id in c.members.clone() {
        let members = c.members.clone();
        let h = c.node(id);
        h.core.cfg.epoch_slack = slack;
        h.core.lease.held = None;
        h.core
            .lease
            .observe(h.clk(), Some(&(object.clone(), tag())));
        h.advance(30_000);
        let roster = roster_ev(members, h.clk().wait);
        h.step(roster);
    }
    // (A restart: `close_the_epoch` leaves a job open.)
    let h = c.node(claimant);
    let mut out = Vec::new();
    h.core = Core::new(h.core.cfg.clone());
    h.core.start(h.clk(), &h.meta, &mut out);
    out.extend(h.step(roster_ev(vec![1, 2, 3], h.clk().wait)));
    out.extend(c.report(claimant, false, false, false));
    let mut todo: Vec<(NodeId, Action)> = out.into_iter().map(|a| (claimant, a)).collect();
    let mut swapped = false;
    for round in 0..400 {
        if round >= 60 && round % 20 == 0 {
            let out = c.node(claimant).step(Event::Control {
                op: OpId(9_000 + round),
                req: Control::Acquire,
            });
            todo.extend(out.into_iter().map(|a| (claimant, a)));
        }
        let mut next = Vec::new();
        for (id, action) in std::mem::take(&mut todo) {
            let (to, event) = match action {
                Action::Send { to, msg } if c.members.contains(&to) => {
                    (to, Event::Peer { from: id, msg })
                }
                Action::UploadDirtyChunks { op, .. } => {
                    let result = UploadResult::Done { held: 0 };
                    (id, Event::UploadsDone { op, result })
                }
                Action::SetTimer {
                    id: timer,
                    kind: TimerKind::Poll,
                    ..
                } if round < 60 => (id, Event::Timer { id: timer }),
                Action::RefreshRoster => {
                    let now = c.node(id).clk().wait;
                    (id, roster_ev(c.members.clone(), now))
                }
                Action::S3 { op, req } => {
                    let result = match req {
                        S3Op::SegmentRun { .. } => S3Result::SegmentRun(Ok(Vec::new())),
                        S3Op::SegmentGap { .. } => S3Result::SegmentGap(Ok(None)),
                        S3Op::LeaseGet => S3Result::LeaseGet(Ok(Some((object.clone(), tag())))),
                        S3Op::HeartbeatRead => S3Result::Heartbeats(Ok(Vec::new())),
                        S3Op::LeaseSwap { .. } => {
                            swapped |= id == claimant;
                            S3Result::LeasePut(Ok(tag()))
                        }
                        _ => continue,
                    };
                    (id, Event::S3 { op, result })
                }
                _ => continue,
            };
            let out = c.node(to).step(event);
            next.extend(out.into_iter().map(|a| (to, a)));
        }
        todo = next;
        if swapped {
            break;
        }
        for id in c.members.clone() {
            c.node(id).advance(100);
        }
    }
    assert!(swapped, "no claim");
    let h = c.node(claimant);
    if let Some(gate) = h.core.lease.gate.as_mut() {
        gate.marker_shipped = true;
        gate.drained = true;
    }
    h.core.complete_gate(h.clk(), &h.meta, &mut Vec::new());
}

/// The stores of nodes 1 to 3 say that the epoch is `state`.
fn epoch_is(c: &mut Cluster, state: &str) {
    for id in [1, 2, 3] {
        let meta = &c.node(id).meta;
        meta.persist_epoch(
            "1-1",
            &[1, 2, 3],
            &Default::default(),
            0,
            state,
            Some((1, 1)),
        )
        .unwrap();
    }
}

/// Nodes 1 to 3 in an epoch whose next claim collects the kept rows.
fn with_kept_rows(c: &mut Cluster) {
    epoch_is(c, "active");
    for id in [1, 2, 3] {
        let h = c.node(id);
        h.core.cfg.kept_fetch_skipped = false;
        h.step(roster_ev(vec![1, 2, 3], h.clk().wait));
    }
}

/// S3 is back, `owner` closes the epoch, and `claimant` takes the lease `object` over.
fn s3_is_back(c: &mut Cluster, owner: NodeId, claimant: NodeId, slack: u32, object: &Lease) {
    close_the_epoch(c, owner);
    epoch_is(c, "closed");
    for id in [1, 2, 3] {
        c.report(id, false, false, false);
    }
    claims_after_the_epoch(c, claimant, slack, object);
}

/// Node 1's fast path writes while node 1 gives the hold to node 2, which then changes the same
/// file. `refused`: node 2 told node 1's client that the late write never ran, and node 3 holds
/// that row. Then `claimant` takes the lease over. What went wrong, if anything did.
fn a_claim_after_a_late_write(slack: u32, refused: bool, claimant: NodeId) -> Vec<&'static str> {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2, 3]);
    let object = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
    with_kept_rows(&mut c);
    let (_, req) = c.ask(2);
    hold_faults::MEANWHILE.with(|w| w.set(Some(write_meanwhile)));
    let out = c.serve(1, 2, req);
    let answer = answer_to(&out, 2).expect("an answer");
    c.hear(2, 1, req, answer);
    let h = c.node(2);
    let class = constellation_meta::PendingClass::set(h.meta.session().published_class());
    constellation_meta::execute_mutate(&h.meta, &chmod_root(0o750), Some(h.rid(1))).unwrap();
    assert_eq!(root_mode(h), 0o750);
    if refused {
        let code = constellation_types::Code::Canceled;
        Replica::journal_refusal(&h.meta, LATE, code, None).unwrap();
    }
    for t in h.meta.journal_txs_from(1, 100).unwrap() {
        // (What a member does with a batch of the owner's stream.)
        let member = &c.node(3).meta;
        Replica::install_streamed(member, 2, 2, t.first, t.last, &t.records, true, t.origin)
            .unwrap();
    }
    drop(class);
    s3_is_back(&mut c, 2, claimant, slack, &object);
    let h = c.node(claimant);
    let mut wrong = Vec::new();
    if late_ran(h) {
        wrong.push("it ran");
    }
    if root_mode(h) != 0o750 {
        wrong.push("it replaced the newer change");
    }
    wrong
}

/// A late write of the giver does not come back with the next claim, whoever claims and however
/// many nodes may be missing. Fails before: it ran in all six cases, also where its client could
/// have been told that it never will.
#[test]
fn a_write_while_the_hold_is_given_away_does_not_come_back_with_a_claim() {
    let mut wrong = Vec::new();
    for slack in [0, 1] {
        for (refused, claimant) in [(true, 3), (false, 2), (true, 2)] {
            let found = a_claim_after_a_late_write(slack, refused, claimant);
            if !found.is_empty() {
                wrong.push((slack, refused, claimant, found));
            }
        }
    }
    assert!(wrong.is_empty(), "(slack, refused, claimant): {wrong:?}");
}

/// The late write of [`write_back_meanwhile`], of node 2.
const BACK: Rid = Rid {
    node: 2,
    incarnation: 1,
    seq: 900,
};

/// [`write_meanwhile`] of node 2's fast path.
fn write_back_meanwhile(meta: &constellation_meta::Meta) {
    let _class = constellation_meta::PendingClass::set(meta.session().published_class());
    let _ = constellation_meta::execute_mutate(meta, &chmod_root(0o700), Some(BACK));
}

/// Node 2 gives the hold back to node 1, whose lease the epoch continues, while node 2's fast
/// path writes. The write's client is then answered through the core, the members decide by
/// themselves what they acknowledge, and `claimant` takes the lease over: what the client heard
/// during the outage, and whether the write is there in the end.
fn a_hand_back_with_a_late_write(slack: u32, claimant: NodeId) -> (ClientReply, bool) {
    let _faults = Faults;
    let mut c = Cluster::new(&[1, 2, 3]);
    let object = c.node(1).core.lease.held.as_ref().unwrap().0.clone();
    with_kept_rows(&mut c);
    for id in [2, 3] {
        // (They have applied the log of the lease's own epoch, and their driver has told
        // them which continuation epoch is active.)
        c.node(id).core.ship.max_epoch = 1;
        c.node(id).core.pr.epoch_id = Some("1-1".into());
    }
    c.exchange(2, 1, false);
    assert_eq!(c.holders(), [2]);
    let (_, req) = c.ask(1);
    hold_faults::MEANWHILE.with(|w| w.set(Some(write_back_meanwhile)));
    let out = c.serve(2, 1, req);
    let answer = answer_to(&out, 1).expect("an answer");
    c.hear(1, 2, req, answer);
    assert_eq!(c.holders(), [1]);
    // Node 1 goes on writing, so it does not give the hold away again.
    let (_, out) = create_nowait(c.node(1), 1, "other");
    let todo = out.into_iter().map(|a| (1, a)).collect();
    let answers = exchange_messages(&mut c, todo, 30, false);
    let [(1, _, ClientReply::Outcome(MutateOutcome::Accepted { .. }))] = &answers[..] else {
        panic!("{answers:?}");
    };
    let out = c.node(2).step(Event::SubmitInDoubt {
        policy: Policy::Client,
        rid: BACK,
        op: chmod_root(0o700),
        tag: Default::default(),
    });
    let todo = out.into_iter().map(|a| (2, a)).collect();
    let mut answers = exchange_messages(&mut c, todo, 600, false);
    assert_eq!(answers.len(), 1, "{answers:?}");
    let (id, rid, heard) = answers.remove(0);
    assert_eq!((id, rid), (2, BACK));
    // (Its requests to S3 were never answered: a restart ends them.)
    c.restart(1);
    c.report(1, true, true, false);
    assert_eq!(c.holders(), [1]);
    s3_is_back(&mut c, 1, claimant, slack, &object);
    let h = c.node(claimant);
    (heard, ran(h, BACK) || root_mode(h) == 0o700)
}

/// What a client heard is what happened, also when the hold went back to the lease's own node,
/// whose rows the members take during the outage. Fails before: the client heard that its write
/// had not happened, and it was there once node 2 had claimed the lease.
#[test]
fn a_write_refused_after_the_hold_was_given_back_stays_refused() {
    let mut wrong = Vec::new();
    for (slack, claimant) in [(0, 3), (0, 2), (0, 1), (1, 3), (1, 2), (1, 1)] {
        let (heard, there) = a_hand_back_with_a_late_write(slack, claimant);
        let accepted = matches!(heard, ClientReply::Outcome(MutateOutcome::Accepted { .. }));
        if accepted != there {
            wrong.push((slack, claimant, heard, there));
        }
    }
    assert!(
        wrong.is_empty(),
        "(slack, claimant, heard, is there): {wrong:?}"
    );
}
