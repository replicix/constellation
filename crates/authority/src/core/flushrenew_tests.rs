//! A root unmounts, and its lease is so close to its end that it may not ship
//! under it. It used to try the release at once, over the rows in its journal,
//! which the release's guard refuses: the unmount left them on its disk with S3
//! in reach. A child of `tests`.

use super::*;

const STOP: OpId = OpId(905);

/// Node 1, root of epoch 1 with a write to ship, `left` ms before its lease
/// ends.
fn root_with_a_row(left: u64) -> Harness {
    let mut h = Harness::new(1);
    h.hold(1, None);
    let out = h.step(Event::Submit {
        policy: Policy::Client,
        rid: h.rid(1),
        op: h.create("a"),
        tag: Default::default(),
    });
    assert!(!replies(&out).is_empty(), "premise: the write is answered");
    assert!(rows(&h) > 0, "premise");
    h.advance(10_000 - left);
    let honour_left = h.core.lease.honour_left_ms(h.clk(), &h.core.cfg);
    assert_eq!(honour_left, Some(left as i64), "premise");
    h
}

/// As close to its end as may not ship any more.
fn near_its_end() -> Harness {
    root_with_a_row(Harness::new(1).core.cfg.expiry_margin_ms)
}

/// Another node's, or this node's own, change of the lease object.
type Edit = fn(&mut Lease);

/// The lease object in S3, and what happens to it and to the answers.
struct Store {
    object: Lease,
    changes: usize,
    /// Changes of the object, each before the CAS of this number.
    edits: Vec<(usize, Edit)>,
    /// The answer of this CAS instead, which does not reach S3.
    lost: Option<(usize, CasFailure)>,
    /// This CAS lands, and its answer is that of a second request.
    sent_twice: Option<usize>,
    /// How long a CAS takes.
    ms: u64,
    asked: Vec<&'static str>,
    /// The object as the rows were shipped.
    shipped_under: Option<Lease>,
}

impl Store {
    fn of(h: &Harness) -> Self {
        Self {
            object: h.core.lease.held.as_ref().expect("held").0.clone(),
            changes: 0,
            edits: Vec::new(),
            lost: None,
            sent_twice: None,
            ms: 0,
            asked: Vec::new(),
            shipped_under: None,
        }
    }

    fn write(&mut self, lease: Lease) -> replicix_objcas::LeaseTag {
        self.object = lease;
        self.changes += 1;
        tag_after(self.changes)
    }

    fn swap(
        &mut self,
        lease: &Lease,
        over: &replicix_objcas::LeaseTag,
    ) -> Result<replicix_objcas::LeaseTag, CasFailure> {
        let nth = self.asked.iter().filter(|a| **a == "renew").count();
        if let Some((_, failure)) = self.lost.as_ref().filter(|(n, _)| *n == nth) {
            return Err(failure.clone());
        }
        for (_, edit) in self.edits.clone().iter().filter(|(n, _)| *n == nth) {
            let mut edited = self.object.clone();
            edit(&mut edited);
            self.write(edited);
        }
        if *over != tag_after(self.changes) {
            return Err(CasFailure::Conflict);
        }
        let tag = self.write(lease.clone());
        if self.sent_twice == Some(nth) {
            return Err(CasFailure::Conflict);
        }
        Ok(tag)
    }

    /// Unmounts `h`: whether the answer is clean.
    fn unmount(&mut self, h: &mut Harness) -> bool {
        let mut clean = None;
        let mut out = h.step(Event::Control {
            op: STOP,
            req: Control::Shutdown,
        });
        while !out.is_empty() {
            let mut next = Vec::new();
            for action in &out {
                match action {
                    Action::UploadDirtyChunks { op, .. } => {
                        next.extend(h.step(Event::UploadsDone {
                            op: *op,
                            result: UploadResult::Done { held: 0 },
                        }))
                    }
                    Action::Publish { op, .. } => {
                        next.extend(h.step(Event::PublishDone { op: *op, ok: true }))
                    }
                    Action::ControlDone { op, result } if *op == STOP => {
                        clean = Some(result.is_ok())
                    }
                    Action::S3 { op, req } => {
                        let result = self.answer(h, req);
                        next.extend(h.step(Event::S3 { op: *op, result }));
                    }
                    _ => {}
                }
            }
            out = next;
        }
        assert!(h.core.stopped(), "it goes on: {:?}", self.asked);
        clean.expect("not answered")
    }

    fn answer(&mut self, h: &mut Harness, req: &S3Op) -> S3Result {
        match req {
            S3Op::LeaseSwap { lease, tag } => {
                assert_eq!((lease.holder, lease.epoch), (1, 1), "another tenure");
                self.asked
                    .push(if lease.released { "release" } else { "renew" });
                h.advance(self.ms);
                S3Result::LeasePut(self.swap(lease, tag))
            }
            S3Op::LeaseGet => {
                self.asked.push("read");
                let object = (self.object.clone(), tag_after(self.changes));
                S3Result::LeaseGet(Ok(Some(object)))
            }
            S3Op::SegmentPut { .. } => {
                self.asked.push("ship");
                assert_eq!((self.object.holder, self.object.epoch), (1, 1), "shipped");
                self.shipped_under = Some(self.object.clone());
                S3Result::SegmentPut(Ok(()))
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}

/// The rows on this node's disk only.
fn rows(h: &Harness) -> u64 {
    h.meta.unshipped().unwrap().journal
}

/// It renews the lease it holds, in its epoch, ships, and releases.
#[test]
fn an_unmounting_root_renews_a_lease_near_its_end_and_ships() {
    let mut h = near_its_end();
    let mut s3 = Store::of(&h);
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew", "ship", "release"]);
    assert!(clean && s3.object.released);
    assert_eq!(rows(&h), 0);
}

/// The renewal got no answer or was not sent: nothing is shipped, nothing else
/// asked, and the rows stay.
#[test]
fn an_unmounting_root_ships_nothing_when_its_renewal_fails() {
    for failure in [CasFailure::Failed("timed out".into()), CasFailure::NotSent] {
        let mut h = near_its_end();
        let before = rows(&h);
        let mut s3 = Store::of(&h);
        s3.lost = Some((1, failure.clone()));
        let clean = s3.unmount(&mut h);
        assert_eq!(s3.asked, ["renew"], "{failure:?}");
        assert!(!clean, "{failure:?}");
        assert_eq!(rows(&h), before, "{failure:?}");
    }
}

fn wish(lease: &mut Lease) {
    lease.wanted_by.push(2);
}

/// Another node's wish for the lease came in between: the renewal goes once
/// more, and the wish stays in the object. A second one in between is one too
/// many.
#[test]
fn a_wish_for_the_lease_costs_an_unmounting_root_one_more_renewal() {
    let mut h = near_its_end();
    let mut s3 = Store::of(&h);
    s3.edits = vec![(1, wish)];
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew", "read", "renew", "ship", "release"]);
    assert!(clean);
    let shipped_under = s3.shipped_under.expect("shipped");
    assert_eq!(shipped_under.wanted_by, [2], "the wish is lost");
    assert_eq!(rows(&h), 0);

    let mut h = near_its_end();
    let before = rows(&h);
    let mut s3 = Store::of(&h);
    s3.edits = vec![(1, wish), (2, |l| l.wanted_by.push(3))];
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew", "read", "renew"]);
    assert!(!clean);
    assert_eq!(s3.object.wanted_by, [2, 3], "a wish is lost");
    assert_eq!(rows(&h), before);
}

/// This node's own change of the backup set or a mark landed in between, sent
/// before the unmount, its answer still on the way: the renewal goes once more,
/// over it.
#[test]
fn an_own_change_of_the_lease_costs_an_unmounting_root_one_more_renewal() {
    let mut h = near_its_end();
    let mut s3 = Store::of(&h);
    let version = s3.object.config_version;
    s3.edits = vec![(1, |l| {
        l.config_version += 1;
        l.granted_delegations = true;
    })];
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew", "read", "renew", "ship", "release"]);
    assert!(clean);
    let shipped_under = s3.shipped_under.expect("shipped");
    assert_eq!(shipped_under.config_version, version + 1, "it is undone");
    assert!(shipped_under.granted_delegations, "it is undone");
    assert_eq!(rows(&h), 0);
}

/// The renewal landed, and the store's client sent it again: the object is this
/// node's own, and it goes on.
#[test]
fn a_renewal_that_landed_unseen_counts_for_an_unmounting_root() {
    let mut h = near_its_end();
    let mut s3 = Store::of(&h);
    s3.sent_twice = Some(1);
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew", "read", "renew", "ship", "release"]);
    assert!(clean);
    assert_eq!(rows(&h), 0);
}

/// What the read shows is no longer this node's lease as it held it: nothing is
/// written over it, and nothing is shipped.
#[test]
fn an_unmounting_root_ships_nothing_after_a_takeover() {
    let changes: [(&str, Edit); 4] = [
        ("taken over", |l| (l.holder, l.epoch) = (2, 2)),
        ("this node, a later epoch", |l| l.epoch = 2),
        ("released", |l| l.released = true),
        ("another renewal", |l| l.holder_wait_ms += 1),
    ];
    for (what, change) in changes {
        let mut h = near_its_end();
        let before = rows(&h);
        let mut s3 = Store::of(&h);
        s3.edits = vec![(1, change)];
        let clean = s3.unmount(&mut h);
        assert_eq!(s3.asked, ["renew", "read"], "{what}");
        assert!(!clean, "{what}");
        assert_eq!(rows(&h), before, "{what}");
    }
}

/// The answer to the renewal took so long that the renewed lease is near its
/// end too: it counts from the request. Nothing is shipped under it, and it is
/// not renewed again.
#[test]
fn an_unmounting_root_ships_nothing_under_a_renewal_that_took_too_long() {
    let mut h = near_its_end();
    let before = rows(&h);
    let mut s3 = Store::of(&h);
    s3.ms = h.core.cfg.ttl_ms - h.core.cfg.expiry_margin_ms;
    let clean = s3.unmount(&mut h);
    assert_eq!(s3.asked, ["renew"]);
    assert!(!clean);
    assert_eq!(rows(&h), before);
}

/// A lease with enough left is not renewed, nor is one near its end when there
/// is nothing to ship.
#[test]
fn an_unmounting_root_renews_only_for_rows_it_may_not_ship() {
    let mut h = root_with_a_row(Harness::new(1).core.cfg.expiry_margin_ms + 1);
    let mut s3 = Store::of(&h);
    assert!(s3.unmount(&mut h));
    assert_eq!(s3.asked, ["ship", "release"]);
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.advance(9_999);
    let mut s3 = Store::of(&h);
    assert!(s3.unmount(&mut h));
    assert_eq!(s3.asked, ["release"]);
}
