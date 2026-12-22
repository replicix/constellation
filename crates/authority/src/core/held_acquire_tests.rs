//! W2 C4 (L2): an acquisition of this node's own usable lease does not read
//! it. A child of `tests` (it uses its `Harness` and helpers).

use super::*;
use crate::core::jobs::{JobReq, LEAVE_ACQUIRE_REASON};

/// Queue an acquisition for `reason` and return what it did at once.
fn acquire(h: &mut Harness, reason: &'static str) -> Vec<Action> {
    let mut out = Vec::new();
    h.core.enqueue_job(
        h.clk(),
        JobReq::Acquire {
            reason,
            ask_handoff: true,
        },
        &h.meta,
        &mut out,
    );
    out
}

fn skipped(h: &Harness) -> u64 {
    h.core.stats.acquire_held_without_read + h.core.stats.acquire_held_without_read_gate
}

/// W2 (`sticky-s4-merge` seed 956 with slow lease reads, on the C3 lane): a
/// holder whose own lease is usable, with no takeover gate, starts an
/// acquisition (an own op went down the lease path while its renewal was in
/// flight; the renewal landed before the job started). The acquisition read
/// the lease (a second under slow reads) only to classify it `Plan::Held`,
/// and held the job slot meanwhile: the rows journaled in that second (there,
/// a delegate's cut row) did not ship, and the requester's settle, woken by
/// that segment, came back after the root had started a handoff. The read
/// decides nothing a usable lease does not already say; the acquisition ends
/// at once and the next round ships.
/// (The job is queued directly here: the sim's route to it is an own op that
/// finds the lease unusable an instant before the renewal lands.)
/// Fails on the parent: the acquisition reads the lease and holds the slot.
#[test]
fn a_holder_with_a_usable_lease_acquires_without_reading_it() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    assert!(
        h.core.lease.usable(h.clk(), h.core.config()),
        "the lease is usable"
    );
    assert!(h.core.lease.gate.is_none() && !h.core.lease.lost);
    assert!(h.core.job().is_none(), "the slot is busy before the test");
    let out = acquire(&mut h, "fuse-acquire");
    assert!(
        !s3_ops(&out)
            .iter()
            .any(|(_, op)| matches!(op, S3Op::LeaseGet)),
        "the holder read its own usable lease: {out:?}"
    );
    assert_ne!(
        h.core.job(),
        Some(JobKind::Acquire),
        "an acquisition of a held, usable lease holds the job slot"
    );
    assert_eq!(h.core.stats.acquire_held_without_read, 1);
    // A row journaled now ships at the next round.
    let rid = h.rid(1);
    let mut acts = h.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: h.create("a"),
        tag: Default::default(),
    });
    let mut poll_out = Vec::new();
    h.core.start(h.clk(), &h.meta, &mut poll_out);
    let poll = timers(&poll_out, TimerKind::Poll)[0];
    acts.extend(h.step(Event::Timer { id: poll }));
    let d = drive_job(&mut h, acts);
    assert!(d.puts >= 1, "nothing shipped while the acquisition ran");
}

/// Every state the rule excludes takes the read as before (T956b): the
/// tenure released, releasing, a gate that only fences, a seal this node
/// cannot read, a seal at the tenure's epoch.
#[test]
fn an_acquisition_of_a_held_lease_in_any_other_state_still_reads_it() {
    type Setup = fn(&mut Harness);
    let rows: [(&str, Setup); 5] = [
        ("released", |h| {
            h.core.lease.held.as_mut().expect("held").0.released = true
        }),
        ("releasing", |h| h.core.lease.releasing = true),
        ("fence-only gate", |h| {
            h.core.lease.gate = Some(PendingGate::fence_only(1))
        }),
        ("seal unread", |h| h.core.bk.sealed_unread = true),
        ("sealed at the epoch", |h| h.core.bk.sealed = 1),
    ];
    for (what, setup) in rows {
        let mut h = Harness::new(1);
        h.hold(1, None);
        setup(&mut h);
        let out = acquire(&mut h, "fuse-acquire");
        assert!(
            s3_ops(&out)
                .iter()
                .any(|(_, op)| matches!(op, S3Op::LeaseGet)),
            "{what}: no read: {out:?}"
        );
        assert_eq!(skipped(&h), 0, "{what}");
        assert_eq!(h.core.job(), Some(JobKind::Acquire), "{what}");
    }
}

/// The rule sits after the early-outs (T956c): a node inside its handoff
/// pause, a continuation epoch open, a leave with an epoch open all end the
/// acquisition unacquired with no read, as before; none of them takes the
/// skip (which would report the acquisition done).
#[test]
fn the_early_outs_keep_their_place_before_the_skip() {
    type Setup = fn(&mut Harness);
    let rows: [(&str, &'static str, Setup); 3] = [
        ("handoff pause", "fuse-acquire", |h| {
            h.core.lease.pause_until = h.clk().wait.plus(5_000)
        }),
        ("epoch open", "fuse-acquire", |h| h.core.epoch.open = true),
        ("leave in an open epoch", LEAVE_ACQUIRE_REASON, |h| {
            h.core.epoch.open = true
        }),
    ];
    for (what, reason, setup) in rows {
        let mut h = Harness::new(1);
        h.hold(1, None);
        setup(&mut h);
        let out = acquire(&mut h, reason);
        assert!(
            !s3_ops(&out)
                .iter()
                .any(|(_, op)| matches!(op, S3Op::LeaseGet)),
            "{what}: a read: {out:?}"
        );
        assert_eq!(skipped(&h), 0, "{what}: the skip was taken");
        assert_eq!(h.core.job(), None, "{what}: the acquisition did not end");
    }
}

/// A held lease whose takeover gate is pending goes to the gate as
/// `Plan::Held` took it: no read, the marker is shipped first (M9 of the C3
/// review, 427's shape).
#[test]
fn a_holder_in_its_gate_goes_to_the_gate_without_reading_the_lease() {
    let mut h = Harness::new(1);
    h.hold(
        1,
        Some(PendingGate {
            epoch: 1,
            takeover: true,
            marker_shipped: false,
            drained: false,
            fast_prev: false,
            backup_tail_epoch: None,
            shippable: false,
            fence_only: false,
        }),
    );
    let out = acquire(&mut h, "fuse-acquire");
    let ops = s3_ops(&out);
    assert!(
        !ops.iter().any(|(_, op)| matches!(op, S3Op::LeaseGet)),
        "the lease was read: {out:?}"
    );
    assert!(
        ops.iter()
            .any(|(_, op)| matches!(op, S3Op::SegmentPut { .. })),
        "the gate's marker was not issued: {out:?}"
    );
    assert_eq!(h.core.stats.acquire_held_without_read_gate, 1);
    assert_eq!(h.core.job_phase().as_deref(), Some("Marker"));
}

/// The skip is synchronous (S1): many acquisitions queued at once each end
/// at once, one action count, no nested job; and what the claim path left
/// behind is cleared as the classification clears it (M3).
#[test]
fn acquisitions_of_a_held_lease_end_at_once_and_clear_the_claim_state() {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.core.bk.abandon = Some(Lease::granted("p0", 2, 7, 1_000).renewal_key());
    let mut sizes = Vec::new();
    for _ in 0..8 {
        let out = acquire(&mut h, "fuse-acquire");
        sizes.push(out.len());
        assert_eq!(h.core.job(), None);
    }
    assert_eq!(h.core.stats.acquire_held_without_read, 8);
    assert!(
        sizes[1..].iter().all(|n| *n == sizes[1]) && sizes.iter().all(|n| *n <= 8),
        "the actions per skipped acquisition are not constant and small: {sizes:?}"
    );
    assert_eq!(h.core.bk.abandon, None, "a claim's leftover survived");
}
