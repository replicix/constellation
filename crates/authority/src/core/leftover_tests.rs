//! What a takeover gate's drain leaves for the holder tick runs before any
//! newer batch of the same requester, whatever happens to the gate or the
//! lease in between. A child of `tests`.

use super::*;
use constellation_store_s3::inbox::InboxBatch;

/// The bucket as far as a claim and the inbox see it.
struct Bucket {
    lease: Option<Lease>,
    batches: Vec<InboxBatch>,
    /// The LIST of the older epochs' inbox fails (S3 is cut).
    list_fails: bool,
    /// The inbox reads answered, in order: a LIST's epoch bound, or a run's
    /// epoch and requester.
    reads: Vec<Read>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Read {
    List { below: Epoch, gated: bool },
    Run { epoch: Epoch, node: NodeId },
}

impl Bucket {
    fn new(batches: Vec<InboxBatch>) -> Self {
        Self {
            lease: None,
            batches,
            list_fails: false,
            reads: Vec::new(),
        }
    }

    fn answer(&mut self, req: &S3Op, gated: bool) -> S3Result {
        let down = || crate::event::S3Failure("cut".into());
        match req {
            S3Op::LeaseGet => S3Result::LeaseGet(Ok(self.lease.clone().map(|l| (l, tag())))),
            S3Op::LeaseCreate { lease } | S3Op::LeaseSwap { lease, .. } => {
                self.lease = Some(lease.clone());
                S3Result::LeasePut(Ok(tag()))
            }
            S3Op::InboxDrain { below_epoch } => {
                self.reads.push(Read::List {
                    below: *below_epoch,
                    gated,
                });
                if self.list_fails {
                    return S3Result::InboxDrain(Err(down()));
                }
                let mut found: Vec<_> = self
                    .batches
                    .iter()
                    .filter(|b| b.epoch < *below_epoch)
                    .cloned()
                    .collect();
                found.sort_by_key(|b| (b.epoch, b.node, b.n));
                S3Result::InboxDrain(Ok(found))
            }
            S3Op::InboxRun {
                epoch, node, from, ..
            } => {
                self.reads.push(Read::Run {
                    epoch: *epoch,
                    node: *node,
                });
                let mut run: Vec<_> = self
                    .batches
                    .iter()
                    .filter(|b| b.epoch == *epoch && b.node == *node && b.n >= *from)
                    .cloned()
                    .collect();
                run.sort_by_key(|b| b.n);
                S3Result::InboxRun(Ok(run))
            }
            S3Op::InboxDelete { key } => {
                self.batches.retain(|b| b.key() != *key);
                S3Result::InboxDelete(Ok(()))
            }
            other => answer_from_bucket(other, &lease_of(1, 1, 0), &mut None),
        }
    }

    fn lists(&self, gated: bool) -> usize {
        self.reads
            .iter()
            .filter(|r| matches!(r, Read::List { gated: g, .. } if *g == gated))
            .count()
    }
}

/// Answers everything `out` asks of S3 and of the uploader until it is quiet.
fn settle(h: &mut Harness, bucket: &mut Bucket, mut out: Vec<Action>) {
    for _ in 0..200 {
        let mut next = Vec::new();
        for a in &out {
            match a {
                Action::S3 { op, req } => {
                    let result = bucket.answer(req, h.core.lease.gate.is_some());
                    next.extend(h.step(Event::S3 { op: *op, result }));
                }
                Action::UploadDirtyChunks { op, .. } => next.extend(h.step(Event::UploadsDone {
                    op: *op,
                    result: UploadResult::Done { held: 0 },
                })),
                _ => {}
            }
        }
        if next.is_empty() {
            return;
        }
        out = next;
    }
    panic!("never quiet: {out:?}");
}

fn acquire(h: &mut Harness, bucket: &mut Bucket) {
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        super::super::jobs::JobReq::Acquire {
            reason: "test",
            ask_handoff: false,
        },
        &h.meta,
        &mut out,
    );
    settle(h, bucket, out);
}

fn tick(h: &mut Harness, bucket: &mut Bucket) {
    h.advance(h.core.cfg.sync_interval_ms.max(1));
    let mut out = Vec::new();
    h.core.inbox_holder_tick(h.clk(), &h.meta, &mut out);
    settle(h, bucket, out);
}

fn configured(node: NodeId, incarnation: u32) -> Core {
    let mut cfg = Harness::new(node).core.cfg.clone();
    cfg.inbox = true;
    cfg.takeover_promise_check = false;
    cfg.incarnation = incarnation;
    Core::new(cfg)
}

/// Node 1 as the holder of epoch 2, its takeover gate (of node 3's expired
/// lease) drained and open.
fn first_tenure(bucket: &mut Bucket) -> Harness {
    let mut h = Harness::new(1);
    h.core = configured(1, 1);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    bucket.lease = Some(lease_of(3, 1, h.now.0 - 1));
    acquire(&mut h, bucket);
    let held = h.core.lease.held.as_ref().expect("the lease is held");
    assert_eq!((held.0.holder, held.0.epoch), (1, 2));
    assert!(h.core.lease.gate.is_none(), "the first gate is open");
    assert_eq!((bucket.lists(true), bucket.lists(false)), (1, 0));
    bucket.reads.clear();
    h
}

fn at_epoch(mut batch: InboxBatch, epoch: Epoch) -> InboxBatch {
    batch.epoch = epoch;
    batch
}

fn exists(h: &Harness, name: &str) -> bool {
    h.meta.child_ino(ROOT_INO, name).unwrap().is_some()
}

/// Fires every timer that is due.
fn fire_due(h: &mut Harness) -> Vec<Action> {
    let now = h.clk();
    let due: Vec<TimerId> = h
        .core
        .timers
        .iter()
        .filter(|(_, (_, at))| match at {
            TimerAt::Honour(m) => m.0 <= now.honour.0,
            TimerAt::Wait(m) => m.0 <= now.wait.0,
        })
        .map(|(id, _)| *id)
        .collect();
    due.into_iter()
        .flat_map(|id| h.step(Event::Timer { id }))
        .collect()
}

/// Requester 2 created `f` in a batch of epoch 1 and removed it in one of
/// epoch 2: both ran, in that order.
fn older_ran_first(h: &Harness, bucket: &Bucket) {
    let runs: Vec<Epoch> = bucket
        .reads
        .iter()
        .filter_map(|r| match r {
            Read::Run { epoch, node: 2 } => Some(*epoch),
            _ => None,
        })
        .collect();
    assert!(runs.contains(&2), "premise: polled: {:?}", bucket.reads);
    assert_eq!(runs.first(), Some(&1), "{:?}", bucket.reads);
    assert!(!exists(h, "f"), "the unlink ran before its create");
}

/// The gate's drain left a batch for the tick and the round that would open
/// the gate fails: its tick must not drop the batch. The requester's newer
/// batch of this epoch waits behind it (create `f`, then unlink `f`).
/// Fails before: the leftover is dropped, the gate opens drained, and the
/// newer batch runs alone.
#[test]
fn a_drained_gates_leftovers_outlive_a_failed_round() {
    let create = Harness::new(2).create("f");
    let unlink = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
    };
    let mut bucket = Bucket::new(vec![
        inbox_batch(2, 0, 7, &create),
        at_epoch(inbox_batch(2, 0, 8, &unlink), 2),
    ]);
    let mut h = Harness::new(1);
    h.core = configured(1, 1);
    let mut out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut out);
    let roster = roster_ev_seq(next_roster_seq(), vec![1, 2], true, h.clk().wait);
    h.step(roster);
    bucket.lease = Some(lease_of(3, 1, h.now.0 - 1));
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        super::super::jobs::JobReq::Acquire {
            reason: "test",
            ask_handoff: false,
        },
        &h.meta,
        &mut out,
    );
    // The drain's answer is held back until a renewal is out beside it.
    let mut drain = None;
    let mut renewal = None;
    for _ in 0..2_000 {
        let mut next = Vec::new();
        for a in &out {
            match a {
                Action::S3 {
                    op,
                    req: req @ S3Op::InboxDrain { .. },
                } => drain = Some((*op, bucket.answer(req, true))),
                Action::S3 {
                    op,
                    req: S3Op::LeaseSwap { .. },
                } if drain.is_some() => renewal = Some(*op),
                Action::S3 { op, req } => {
                    let result = bucket.answer(req, true);
                    next.extend(h.step(Event::S3 { op: *op, result }));
                }
                Action::UploadDirtyChunks { op, .. } => next.extend(h.step(Event::UploadsDone {
                    op: *op,
                    result: UploadResult::Done { held: 0 },
                })),
                _ => {}
            }
        }
        if renewal.is_some() {
            break;
        }
        if next.is_empty() {
            h.advance(100);
            next = fire_due(&mut h);
        }
        out = next;
    }
    let (drain, batches) = drain.expect("premise: the gate drains");
    let renewal = renewal.expect("premise: a renewal beside the drain");
    let out = h.step(Event::S3 {
        op: drain,
        result: batches,
    });
    settle(&mut h, &mut bucket, out);
    assert!(h.core.lease.gate.is_some_and(|g| g.drained), "premise");
    assert_eq!(h.core.inbox.leftover_batches(), 1, "premise");
    let out = h.step(Event::S3 {
        op: renewal,
        result: S3Result::LeasePut(Err(CasFailure::Failed("cut".into()))),
    });
    assert!(h.core.lease.gate.is_some(), "premise: the round failed");
    settle(&mut h, &mut bucket, out);
    for _ in 0..100 {
        h.advance(100);
        let out = fire_due(&mut h);
        settle(&mut h, &mut bucket, out);
    }
    assert!(h.core.lease.gate.is_none(), "premise: the gate opened");
    older_ran_first(&h, &bucket);
}

/// Node 1's open tenure of epoch 2 whose drain left requester 2's create of
/// `f`; the unlink waits under epoch 2.
fn tenure_with_a_leftover(bucket: &mut Bucket) -> Harness {
    let mut h = first_tenure(bucket);
    let roster = roster_ev_seq(next_roster_seq(), vec![1, 2], true, h.clk().wait);
    let out = h.step(roster);
    settle(&mut h, bucket, out);
    let unlink = MutateOp::Unlink {
        parent: ROOT_INO,
        name: "f".into(),
    };
    let create = inbox_batch(2, 0, 7, &Harness::new(2).create("f"));
    let stale = WaitMs(h.clk().wait.0 - 2 * h.core.dl_t().inbox_read_fresh as i64);
    let mut out = Vec::new();
    h.core
        .inbox_drain(h.clk(), vec![create.clone()], stale, &h.meta, &mut out)
        .unwrap();
    assert_eq!(h.core.inbox.leftover_batches(), 1, "premise");
    bucket.batches = vec![create, at_epoch(inbox_batch(2, 0, 8, &unlink), 2)];
    bucket.reads.clear();
    h
}

/// A tick while the lease is past its margin, or in the last section of a
/// release that then fails: the tenure goes on without a claim, so no drain
/// finds the batch again. Fails before: dropped, and the newer batch runs
/// alone.
#[test]
fn leftovers_outlive_a_tick_outside_the_open_tenure() {
    for releasing in [false, true] {
        let mut bucket = Bucket::new(Vec::new());
        let mut h = tenure_with_a_leftover(&mut bucket);
        let held = h.core.lease.held.clone().expect("held").0;
        if releasing {
            h.core.lease.releasing = true;
        } else {
            h.advance(h.core.cfg.ttl_ms);
        }
        let mut out = Vec::new();
        h.core.inbox_holder_tick(h.clk(), &h.meta, &mut out);
        assert!(s3_ops(&out).is_empty(), "premise: not an open tenure");
        h.core.lease.releasing = false;
        let end = h.now.plus(10_000).0;
        let renewed = Lease {
            expires_unix_ms: end,
            holder_expires_ms: end,
            holder_wait_ms: end,
            ..held
        };
        h.core.lease.renewed(h.clk(), renewed, tag());
        for _ in 0..4 {
            tick(&mut h, &mut bucket);
        }
        older_ran_first(&h, &bucket);
    }
}

/// The leftovers of a tenure that ended are the next claim's to find: its
/// drain replaces what was remembered.
#[test]
fn a_claims_drain_replaces_the_leftovers_of_an_ended_tenure() {
    let mut bucket = Bucket::new(Vec::new());
    let mut h = tenure_with_a_leftover(&mut bucket);
    h.core.lease.mark_lost(3, 3, 2);
    let mut out = Vec::new();
    h.core.inbox_holder_tick(h.clk(), &h.meta, &mut out);
    assert!(s3_ops(&out).is_empty());
    h.core.lease.clear_lost();
    // Node 3 ran the create and deleted its batch.
    bucket.batches.clear();
    bucket.lease = Some(Lease {
        released: true,
        ..lease_of(3, 3, h.now.0 - 1)
    });
    acquire(&mut h, &mut bucket);
    assert_eq!(h.core.lease.epoch(), Some(4), "premise");
    assert_eq!(bucket.lists(true), 1);
    assert_eq!(h.core.inbox.leftover_batches(), 0);
    assert!(
        !bucket.reads.contains(&Read::Run { epoch: 1, node: 2 }),
        "{:?}",
        bucket.reads
    );
}

/// While a requester's leftover waits for its re-read, nothing it sent under
/// this epoch is asked for.
#[test]
fn a_requester_with_a_leftover_is_not_polled() {
    let mut bucket = Bucket::new(Vec::new());
    let mut h = tenure_with_a_leftover(&mut bucket);
    for _ in 0..3 {
        h.advance(h.core.cfg.sync_interval_ms.max(1));
        let mut out = Vec::new();
        h.core.inbox_holder_tick(h.clk(), &h.meta, &mut out);
        assert!(
            !s3_ops(&out).iter().any(|(_, r)| matches!(
                r,
                S3Op::InboxRun {
                    epoch: 2,
                    node: 2,
                    ..
                }
            )),
            "{out:?}"
        );
    }
    assert_eq!(h.core.inbox.leftover_batches(), 1);
}
