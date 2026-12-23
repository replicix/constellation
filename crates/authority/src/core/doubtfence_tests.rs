//! ADR-88 (doubtfence), phase 1: the core-side fences and journaled
//! refusals. A child of `tests`: it uses its `Harness` and the designation
//! helpers of `route_fence_root`. Each directed test here fails on the tree
//! before the fix for the behaviour it names; the ones marked guard pass on
//! both and pin a rule the fix must keep.

use super::route_fence_root::{
    batch_of, create_in, cross_op, drain_poll, forward as rf_forward, has_outcome, outcome_to,
    rid_of, sticky_root,
};
use super::*;
use crate::event::DoubtFence;
use crate::ids::HonourMs;
use constellation_meta::{CompletedOutcome, FloorPins, OwnChunks, StaleWhy};

/// A peer's forward `req` of `op` as rid `(from, 1, seq)`, with the floor
/// `acked_through` and the given echo and replay flag.
#[allow(clippy::too_many_arguments)]
fn fwd(
    from: NodeId,
    req: u64,
    seq: u64,
    op: MutateOp,
    (settle, acked_through): (bool, u64),
    echo: Option<crate::event::Echo>,
    df: DoubtFence,
) -> Event {
    Event::Peer {
        from,
        msg: PeerMsg::MutateRequest {
            req: OpId(req),
            rid: rid_of(from, seq),
            op,
            acked_through,
            deps: constellation_meta::Position::ZERO,
            applied: 0,
            tag: Default::default(),
            settle,
            routed_gen: 0,
            touched_gen: 0,
            inbox_ever: false,
            echo,
            df,
        },
    }
}

fn reply_to(out: &[Action], to: NodeId, req: u64) -> Option<MutateOutcome> {
    sends(out).into_iter().find_map(|(t, m)| match m {
        PeerMsg::MutateReply {
            req: r, outcome, ..
        } if t == to && *r == OpId(req) => Some(outcome.clone()),
        _ => None,
    })
}

fn window(h: &Harness) -> u64 {
    h.core.dl_t().settle_window
}

fn lone_root() -> Harness {
    let mut h = Harness::new(1);
    h.hold(1, None);
    h.echo_off();
    h
}

fn executed(h: &Harness, from: NodeId, seq: u64) -> bool {
    matches!(
        h.meta.completed_outcome(rid_of(from, seq)),
        Ok(Some(CompletedOutcome::Executed { .. }))
    )
}

// ---- DF2: the answer equals the decider's row (seed 438) ----

/// D7: every final refusal of a forward is journaled before it is answered,
/// a rid that was never in an inbox included: an untouched `EROFS` under an
/// unreachable designation and a cross-subtree `EXDEV`. Fails on the parent:
/// the refusal was answered at once and nothing was journaled (row 8).
#[test]
fn doubtfence_d7_every_final_refusal_of_a_forward_is_journaled() {
    let (mut h, d1, _gen) = sticky_root();
    let ro = create_in(&h, d1, "f1");
    let mut out = h.step(fwd(2, 1, 1, ro, (false, 0), None, Default::default()));
    assert!(
        has_outcome(&h, 2, 1),
        "the refusal is journaled before it is answered: {out:?}"
    );
    out.extend(h.archive_lands());
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::Errno(Code::ReadOnly)),
        "{out:?}"
    );
    let xd = cross_op(&h, d1);
    let mut out = h.step(fwd(2, 2, 2, xd, (false, 0), None, Default::default()));
    assert!(has_outcome(&h, 2, 2), "the EXDEV is journaled: {out:?}");
    out.extend(h.archive_lands());
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::Errno(Code::CrossDevice)),
        "{out:?}"
    );
    assert!(h.core.stats.final_refusals_journaled >= 2);
    assert_eq!(h.core.stats.unjournaled_final_refusals, 0);
}

/// D7b, seed 438's client-visible order: node 2 forwards rid R (a
/// cross-subtree rename under a designation whose holder is out of reach) as
/// q1 and, its forward timing out, again as q2. The root meets q2 first and
/// answers `EXDEV`, which node 2 relays to its client. Then the designation
/// ends, and q1 (inside its echo budget) arrives. Fails on the parent: the
/// `EXDEV` was never journaled, so q1 runs the rename the client was told
/// failed. The fix dedups q1 to the journaled `EXDEV`.
#[test]
fn doubtfence_d7b_438_reversed_order() {
    let (mut h, d1, gen) = sticky_root();
    let op = cross_op(&h, d1);
    // q2, the current request, is delivered first (q1 is still in transit).
    let q1_echo = h.echo_now(window(&h));
    let mut out = h.step(fwd(
        2,
        2,
        1,
        op.clone(),
        (false, 0),
        None,
        Default::default(),
    ));
    out.extend(h.archive_lands());
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::Errno(Code::CrossDevice)),
        "the client hears EXDEV: {out:?}"
    );
    // The designation ends (the operator abandons the dark holder's stream;
    // the readers it voids acknowledge) once the holder's last read window is
    // over (Q-ABANDON-STALE-READ).
    h.advance_to_abandon_floor(gen);
    let out = h.step(Event::Control {
        op: OpId(901),
        req: Control::Abandon {
            target: crate::event::AbandonTarget::Node { node: 3, gen: None },
            force: true,
        },
    });
    let voids: Vec<(NodeId, OpId)> = sends(&out)
        .into_iter()
        .filter_map(|(to, m)| match m {
            PeerMsg::DelegReadVoid { req, .. } => Some((to, *req)),
            _ => None,
        })
        .collect();
    for (to, req) in voids {
        let _ = h.step(Event::Peer {
            from: to,
            msg: PeerMsg::DelegationRecalled { req },
        });
    }
    let _ = h.archive_lands();
    assert!(
        h.meta.delegation_table().get(d1).is_none()
            && h.core.dl.gens.get(&gen).is_some_and(|g| g.ended),
        "the designation did not end"
    );
    // q1 arrives, inside its budget.
    let mut out = h.step(fwd(
        2,
        1,
        1,
        op,
        (false, 0),
        Some(q1_echo),
        Default::default(),
    ));
    out.extend(h.archive_lands());
    assert!(
        !executed(&h, 2, 1),
        "q1 ran the rename after the client heard EXDEV: {out:?}"
    );
    assert_eq!(
        outcome_to(&out, 2),
        Some(MutateOutcome::Errno(Code::CrossDevice)),
        "q1 dedups to the journaled refusal: {out:?}"
    );
}

// ---- DF4: the echo at every executor ----

/// D2c: the root runs a peer's forward only before the instant its echo
/// allows, as a non-stealable holder always did. Past its budget it is
/// `Stale { Expired }`, with no echo `Stale { Challenge }`; a rid the root
/// already decided is answered from its row whatever its echo. Fails on the
/// parent: the root ran both.
#[test]
fn doubtfence_d2c_the_root_refuses_a_forward_past_its_budget() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    h.advance(window(&h) + 1_000);
    h.hold(1, None);
    let op = h.create("late");
    let out = h.step(fwd(2, 1, 1, op, (false, 0), Some(echo), Default::default()));
    assert_eq!(
        reply_to(&out, 2, 1),
        Some(MutateOutcome::Stale {
            gen: 0,
            why: StaleWhy::Expired
        }),
        "{out:?}"
    );
    assert!(!executed(&h, 2, 1) && !has_outcome(&h, 2, 1));
    assert_eq!(h.core.stats.echo_expired, 1);
    // No echo at all: challenged (the reply brings a stamp).
    let op = h.create("bare");
    let out = h.step(fwd(2, 2, 2, op, (false, 0), None, Default::default()));
    assert_eq!(
        reply_to(&out, 2, 2),
        Some(MutateOutcome::Stale {
            gen: 0,
            why: StaleWhy::Challenge
        }),
        "{out:?}"
    );
    assert_eq!(h.core.stats.echo_challenged, 1);
    // A valid echo runs; the same rid later, past its echo, is the dedup's.
    let echo = h.echo_now(window(&h));
    let op = h.create("ok");
    let out = h.step_archived(fwd(
        2,
        3,
        3,
        op.clone(),
        (false, 0),
        Some(echo),
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 3), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    h.advance(window(&h) + 1_000);
    h.hold(1, None);
    let out = h.step_archived(fwd(2, 4, 3, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 4), Some(MutateOutcome::Accepted { .. })),
        "the decided rid is answered from its row: {out:?}"
    );
}

/// D10b (mutation m30): a best-effort atime batch is exempt from the echo at
/// every executor: with budget 0 it would be `Expired` at once. It is
/// `Accepted` by a reachable root (a guard: main accepted it too); any other
/// op with budget 0 is judged (fails on the parent: the root ran it).
#[test]
fn doubtfence_d10b_an_atime_batch_is_exempt_from_the_echo() {
    let mut h = lone_root();
    let echo = h.echo_now(0);
    h.advance(10_000);
    h.hold(1, None);
    let atime = MutateOp::AtimeBatch {
        entries: vec![(ROOT_INO, 5, 5)],
    };
    let out = h.step_archived(fwd(
        2,
        1,
        1,
        atime,
        (false, 0),
        Some(echo),
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let echo = h.echo_now(0);
    h.advance(10_000);
    h.hold(1, None);
    let op = h.create("judged");
    let out = h.step(fwd(2, 2, 2, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(
            reply_to(&out, 2, 2),
            Some(MutateOutcome::Stale {
                why: StaleWhy::Expired,
                ..
            })
        ),
        "{out:?}"
    );
}

/// A journal replay is no fresh attempt: past its echo it still runs (a guard
/// on the root's gate, mutation m13: main judged no echo at the root, so it
/// ran too; the exemption counter is what fails on the parent).
#[test]
fn doubtfence_a_journal_replay_is_not_judged_by_an_echo() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    h.advance(window(&h) + 1_000);
    h.hold(1, None);
    let op = h.create("replayed");
    let df = DoubtFence {
        pins: Vec::new(),
        from_journal: true,
        rests_on: None,
    };
    let out = h.step_archived(fwd(2, 1, 1, op, (false, 0), Some(echo), df));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    assert_eq!(h.core.stats.echo_exempt_journal_replay, 1);
}

// ---- DF0: floors, pins and the copies below them ----

/// D11c: a copy of a rid at or below its requester's floor and not pinned is
/// dead: the requester decided it, so it is not run and nothing is
/// journaled (it is answered `Fenced`). A pinned one still runs. Fails on the
/// parent: the delayed copy ran.
#[test]
fn doubtfence_d11c_a_copy_below_the_floor_is_not_run() {
    let mut h = lone_root();
    // A forward of seq 9 carries the floor 8 with seq 5 pinned: the root now
    // knows seqs 1-4, 6-8 are dead.
    let echo = h.echo_now(window(&h));
    let op = h.create("nine");
    let df = DoubtFence {
        pins: vec![(5, 5)],
        from_journal: false,
        rests_on: None,
    };
    let out = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), df));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // A delayed copy of seq 3: dead.
    let echo = h.echo_now(window(&h));
    let op = h.create("three");
    let out = h.step(fwd(2, 2, 3, op, (false, 0), Some(echo), Default::default()));
    assert_eq!(
        reply_to(&out, 2, 2),
        Some(MutateOutcome::Fenced { gen: 0 }),
        "{out:?}"
    );
    assert!(
        !executed(&h, 2, 3) && !has_outcome(&h, 2, 3),
        "nothing ran or was journaled"
    );
    assert_eq!(h.core.stats.below_floor_fenced, 1);
    // Seq 5 is pinned: a copy of it may still be the requester's.
    let echo = h.echo_now(window(&h));
    let op = h.create("five");
    let out = h.step_archived(fwd(2, 3, 5, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 3), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
}

/// D9k A (guard, mutation m44): a journal replay of an acknowledged rid
/// below its requester's floor is never fenced: it runs. Passes on the
/// parent (which fenced nothing).
#[test]
fn doubtfence_d9k_a_journal_replay_below_the_floor_runs() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("nine");
    let out = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let op = h.create("replayed");
    let df = DoubtFence {
        pins: Vec::new(),
        from_journal: true,
        rests_on: None,
    };
    let out = h.step_archived(fwd(2, 2, 3, op, (false, 0), None, df));
    assert!(
        matches!(reply_to(&out, 2, 2), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    assert!(executed(&h, 2, 3), "the replay ran");
    assert_eq!(h.core.stats.below_floor_fenced, 0);
}

/// D11l (review MUST-2): a retry by rid of a rid its requester heard in
/// doubt must not run it a second time after its row was pruned. Rid 6 runs
/// at the root; the requester's floor passes it (journaled: dead); the row
/// ages out; the client resubmits the rid, so the next forward carries a
/// higher floor with rid 6 pinned again. The pin does not revive it: the
/// copy is discarded `Fenced` (the retry ends in doubt again), nothing runs.
/// Fails on the parent: the higher floor replaced the one that killed 6
/// (at the seen floor and at the logged one) and the copy ran twice.
#[test]
fn doubtfence_d11l_a_retry_by_rid_does_not_revive_a_pruned_dead_rid() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("six");
    let out = h.step_archived(fwd(
        2,
        1,
        6,
        op.clone(),
        (false, 0),
        Some(echo),
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    assert!(executed(&h, 2, 6));
    // The requester's floor passes 6 with nothing pinned: the first sight
    // starts its window, the next forward past it is journaled.
    let echo = h.echo_now(window(&h));
    let op10 = h.create("ten");
    let _ = h.step_archived(fwd(
        2,
        2,
        10,
        op10,
        (false, 10),
        Some(echo),
        Default::default(),
    ));
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let echo = h.echo_now(window(&h));
    let op11 = h.create("eleven");
    let _ = h.step_archived(fwd(
        2,
        3,
        11,
        op11,
        (false, 10),
        Some(echo),
        Default::default(),
    ));
    assert_eq!(
        h.meta.requester_floor(2, 1).unwrap(),
        Some(FloorPins {
            floor: 10,
            pins: Vec::new()
        }),
        "the floor that kills 6 is in the log"
    );
    // The retention passes and the journal has shipped: the row of the dead
    // rid is dropped.
    let rows: Vec<u64> = crate::replica::Replica::take_journal(&h.meta, 1_000)
        .expect("take journal")
        .iter()
        .map(|(seq, _)| *seq)
        .collect();
    h.meta.ack_journal_rows_at(&rows, 0).expect("ack journal");
    h.meta
        .prune_completed(i64::MAX / 2, 0)
        .expect("prune completed");
    h.meta.prune_recent_older_than(i64::MAX / 2, 0);
    assert!(!has_outcome(&h, 2, 6), "the row aged out");
    // The resubmission: floor 12, rid 6 pinned again (in flight).
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let echo = h.echo_now(window(&h));
    let df = DoubtFence {
        pins: vec![(6, 6)],
        from_journal: false,
        rests_on: None,
    };
    let out = h.step_archived(fwd(2, 4, 6, op, (false, 12), Some(echo), df));
    assert_eq!(
        reply_to(&out, 2, 4),
        Some(MutateOutcome::Fenced { gen: 0 }),
        "{out:?}"
    );
    assert!(
        !executed(&h, 2, 6) && !has_outcome(&h, 2, 6),
        "the dead rid ran a second time"
    );
    assert!(h.meta.rid_is_dead(rid_of(2, 6)).unwrap());
}

/// D11l, MUST-A: a read error of the logged floor is no answer. The row of a
/// dead rid is pruned and the node restarted (the seen floor is gone); the
/// client resubmits the rid, and the logged floor that killed it cannot be
/// read. The copy is held (`Held`, counted), not run: "live" would run the
/// pruned rid a second time. Read again, the floor discards it as dead.
/// Fails on the parent: a read error counted as "not dead" and the copy ran.
#[test]
fn doubtfence_d11l_a_floor_that_cannot_be_read_holds_the_copy() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("six");
    let out = h.step_archived(fwd(
        2,
        1,
        6,
        op.clone(),
        (false, 0),
        Some(echo),
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let echo = h.echo_now(window(&h));
    let op10 = h.create("ten");
    let _ = h.step_archived(fwd(
        2,
        2,
        10,
        op10,
        (false, 10),
        Some(echo),
        Default::default(),
    ));
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let echo = h.echo_now(window(&h));
    let op11 = h.create("eleven");
    let _ = h.step_archived(fwd(
        2,
        3,
        11,
        op11,
        (false, 10),
        Some(echo),
        Default::default(),
    ));
    assert!(
        h.meta.requester_floor(2, 1).unwrap().is_some(),
        "the floor that kills 6 is in the log"
    );
    let rows: Vec<u64> = crate::replica::Replica::take_journal(&h.meta, 1_000)
        .expect("take journal")
        .iter()
        .map(|(seq, _)| *seq)
        .collect();
    h.meta.ack_journal_rows_at(&rows, 0).expect("ack journal");
    h.meta
        .prune_completed(i64::MAX / 2, 0)
        .expect("prune completed");
    h.meta.prune_recent_older_than(i64::MAX / 2, 0);
    assert!(!has_outcome(&h, 2, 6), "the row aged out");
    // The restart forgot the seen floor; the logged one fails to read once.
    h.meta.forget_seen_floors_for_tests();
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let df = DoubtFence {
        pins: vec![(6, 6)],
        from_journal: false,
        rests_on: None,
    };
    let echo = h.echo_now(window(&h));
    h.meta.fail_floor_reads_for_tests(1);
    let out = h.step_archived(fwd(
        2,
        4,
        6,
        op.clone(),
        (false, 12),
        Some(echo),
        df.clone(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 4), Some(MutateOutcome::Held { .. })),
        "{out:?}"
    );
    assert!(
        !executed(&h, 2, 6) && !has_outcome(&h, 2, 6),
        "the pruned rid ran a second time"
    );
    assert_eq!(h.core.stats.floor_read_held, 1);
    // The same copy, the floor readable: discarded as dead.
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let echo = h.echo_now(window(&h));
    let out = h.step_archived(fwd(2, 5, 6, op, (false, 12), Some(echo), df));
    assert_eq!(
        reply_to(&out, 2, 5),
        Some(MutateOutcome::Fenced { gen: 0 }),
        "{out:?}"
    );
    assert!(!executed(&h, 2, 6));
}

/// D11d: a client's settle for a rid at or below its requester's floor with
/// no row found is impossible by construction (the requester decided it): it
/// is answered a non-final `Held`, counted `settle_below_floor`, and nothing
/// is journaled. Fails on the parent: it journaled `Refused { ABANDONED }`
/// and answered `Abandoned`.
#[test]
fn doubtfence_d11d_a_settle_below_the_floor_is_held_not_refused() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("nine");
    let out = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let op = h.create("three");
    let out = h.step_archived(fwd(2, 2, 3, op, (true, 0), None, Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 2), Some(MutateOutcome::Held { .. })),
        "{out:?}"
    );
    assert_eq!(h.core.stats.settle_below_floor, 1);
    assert!(
        !has_outcome(&h, 2, 3),
        "nothing is journaled for a decided rid"
    );
}

/// D11b: a rid's outcome row outlives the retention while its rid is not
/// dead (above its requester's floor, or the requester published none): a
/// copy of the op arriving after the age-based prune is answered from the
/// row, never run again. Fails on the parent: the prune dropped the row and
/// the copy ran again (`EEXIST`).
#[test]
fn doubtfence_d11b_a_row_outlives_the_retention_while_its_rid_is_live() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("kept");
    let out = h.step_archived(fwd(
        2,
        1,
        1,
        op.clone(),
        (false, 0),
        Some(echo),
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // The retention passes (and the row has shipped).
    h.meta
        .prune_completed(i64::MAX / 2, 0)
        .expect("prune completed");
    h.meta.prune_recent_older_than(i64::MAX / 2, 0);
    let echo = h.echo_now(window(&h));
    let out = h.step_archived(fwd(2, 2, 1, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 2), Some(MutateOutcome::Accepted { .. })),
        "answered from the row, not run again: {out:?}"
    );
}

/// D11e (guard, S4): the floor a node publishes is not stalled by the rids
/// the engine reports without the core having decided them (the send that
/// failed before the core, the fast path): `Event::Activity` carries their
/// seqs, and the next forward's floor passes them. Passes on the parent.
#[test]
fn doubtfence_d11e_reported_seqs_advance_the_published_floor() {
    let mut h = Harness::new(2);
    let _ = h.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: vec![1, 2, 3],
    });
    let fp = h.core.publish_floor(h.clk(), &h.meta);
    assert_eq!((fp.floor, fp.pins.len()), (3, 0), "{fp:?}");
    let again: FloorPins = h.core.publish_floor(h.clk(), &h.meta);
    assert_eq!(again, fp, "publishing is level-triggered, not consuming");
}

/// D7d (the S-check at the executor's funnel, mutation m31): an answer that
/// disagrees with its rid's row leaves as a non-final `Held`, counted
/// (`answer_row_mismatch`): an errno for an executed rid, an `Accepted` with
/// no row; a refusal with no row is answered `Held` and not journaled
/// (`unjournaled_final_refusals`); an answer that agrees with its row is
/// untouched. Fails on the parent: no check, the answers leave as they are.
#[test]
fn doubtfence_d7d_the_s_check_holds_an_answer_that_disagrees_with_its_row() {
    let mut h = lone_root();
    h.core.cfg.s_check_tolerant = true;
    let echo = h.echo_now(window(&h));
    let op = h.create("ran");
    let out = h.step_archived(fwd(2, 1, 1, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let ran = rid_of(2, 1);
    let held = |o: &MutateOutcome| matches!(o, MutateOutcome::Held { .. });
    // An errno for a rid whose row says it executed.
    let mut o = MutateOutcome::Errno(Code::Io);
    h.core.s_check_answer(ran, &mut o, &h.meta);
    assert!(held(&o), "{o:?}");
    assert_eq!(h.core.stats.answer_row_mismatch, 1);
    // An acceptance of a rid with no row at all.
    let none = rid_of(2, 2);
    let mut o = MutateOutcome::Accepted {
        epoch: 1,
        records: Vec::new(),
    };
    h.core.s_check_answer(none, &mut o, &h.meta);
    assert!(held(&o), "{o:?}");
    assert_eq!(h.core.stats.answer_row_mismatch, 2);
    // A refusal with no row: held, and nothing is journaled here (review
    // SHOULD-3: the funnel's caller may be a delegate, or a deposed holder
    // that rolled its row back, and none of them decides the rid at the
    // root's journal; the next ask goes to the decider, which journals).
    let mut o = MutateOutcome::Errno(Code::ReadOnly);
    h.core.s_check_answer(none, &mut o, &h.meta);
    assert!(held(&o), "{o:?}");
    assert_eq!(h.core.stats.unjournaled_final_refusals, 1);
    assert!(
        !has_outcome(&h, 2, 2),
        "the funnel journaled a refusal of a rid it does not decide"
    );
    // What agrees with its row is untouched.
    assert!(
        h.core.record_refusal(
            none,
            Code::ReadOnly,
            None,
            crate::core::Asker::Remote,
            &h.meta
        ),
        "the decider's own journaling failed"
    );
    let mut o = MutateOutcome::Errno(Code::ReadOnly);
    h.core.s_check_answer(none, &mut o, &h.meta);
    assert_eq!(o, MutateOutcome::Errno(Code::ReadOnly));
    let mut o = MutateOutcome::Accepted {
        epoch: 1,
        records: Vec::new(),
    };
    h.core.s_check_answer(ran, &mut o, &h.meta);
    assert!(matches!(o, MutateOutcome::Accepted { .. }));
    assert_eq!(
        (
            h.core.stats.answer_row_mismatch,
            h.core.stats.unjournaled_final_refusals
        ),
        (2, 1),
        "the agreeing answers were not counted"
    );
}

/// D7e (the S-check at the requester's funnel): a refusal is never delivered
/// to a caller for a rid whose own journal or log shows it executed. The op
/// stays registered and asks again; counted `requester_answer_mismatch_log`
/// (the log's row: two deciders, ceiling 0).
/// Fails on the parent: the caller was told the refusal.
#[test]
fn doubtfence_d7e_a_refusal_for_an_executed_rid_is_not_delivered() {
    let (_, mut requester) = super::pair();
    let rid = requester.rid(1);
    let op = requester.create("done");
    let _ = requester.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op: op.clone(),
        tag: Default::default(),
    });
    // The op ran (its row is in this replica's log): a refusal now is a lie.
    let rows = constellation_meta::execute_mutate(
        &{
            let m = Meta::open_in_memory().unwrap();
            m.set_node_prefix(1).unwrap();
            m
        },
        &op,
        Some(rid),
    )
    .unwrap();
    crate::replica::Replica::apply_segment(&requester.meta, 1, 1, 0, &[], &[], &rows).unwrap();
    let mut out = Vec::new();
    let now = requester.clk();
    requester.core.finish_as(
        now,
        rid,
        MutateOutcome::Errno(Code::Io),
        crate::AnswerSource::Sequenced(constellation_meta::RowCommit::LONE),
        &requester.meta,
        &mut out,
    );
    assert!(replies(&out).is_empty(), "the caller was told: {out:?}");
    assert_eq!(
        (
            requester.core.stats.requester_answer_mismatch_log,
            requester.core.stats.requester_answer_withheld_own_row
        ),
        (1, 0),
        "the log's row: two deciders"
    );
    assert!(
        requester.core.clients.contains_key(&rid),
        "the op stays registered"
    );
}

/// S4 of the code review (guard, mutation m56): the requester's S-check
/// counts this node's own unshipped row only while it holds the lease. A
/// deposed holder's rows are what its recovery rolls back, so a refusal for a
/// rid whose only executed row is its own (`recent`), while it holds no
/// lease, is the new sequencer's, and it is delivered. Passes on the parent
/// (which had no check).
#[test]
fn doubtfence_d7f_a_non_holders_own_row_does_not_hold_a_refusal_back() {
    let (_, mut requester) = super::pair();
    let rid = requester.rid(1);
    let op = requester.create("own");
    let _ = requester.step(Event::Submit {
        policy: Policy::Client,
        rid,
        op,
        tag: Default::default(),
    });
    requester.meta.remember_outcome(rid, &[]);
    assert!(
        requester.meta.recent_outcome(rid).is_some(),
        "its own row is there"
    );
    assert!(requester.core.lease.held.is_none(), "it holds no lease");
    let mut out = Vec::new();
    let now = requester.clk();
    requester.core.finish_as(
        now,
        rid,
        MutateOutcome::Errno(Code::Io),
        crate::AnswerSource::Sequenced(constellation_meta::RowCommit::LONE),
        &requester.meta,
        &mut out,
    );
    assert_eq!(replies(&out).len(), 1, "the refusal is delivered: {out:?}");
    assert_eq!(
        (
            requester.core.stats.requester_answer_mismatch_log,
            requester.core.stats.requester_answer_withheld_own_row
        ),
        (0, 0)
    );
}

fn forward_df(out: &[Action]) -> (u64, DoubtFence) {
    sends(out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest {
                acked_through, df, ..
            } => Some((*acked_through, df.clone())),
            _ => None,
        })
        .expect("a forward was sent")
}

/// D11g2: an answered op whose outcome the log has not brought to the
/// requester is pinned: the requester would replay it if its holder died, so
/// no store may trim the outcome.
#[test]
fn doubtfence_d11g2_an_answered_op_stays_pinned_until_its_outcome_is_in_the_log() {
    let mut t = super::stale_base_rename(true);
    let applied = t.requester.meta.applied_seq().unwrap();
    let position = constellation_meta::Position {
        seq: 1,
        ..constellation_meta::Position::ZERO
    };
    let records = t.rename.clone();
    let accepted = MutateOutcome::Accepted { epoch: 1, records };
    let out = super::stale_base_reply(&mut t, accepted, Some(applied), position);
    assert_eq!(replies(&out).len(), 1, "decided: {out:?}");
    let rid = t.rid;
    let r = &mut t.requester;
    r.core.acked.mark_reported(1);
    let next = |r: &mut Harness, seq: u64| {
        let rid = r.rid(seq);
        let op = r.create(&format!("n{seq}"));
        let out = r.step(Event::Submit {
            policy: Policy::Client,
            rid,
            op,
            tag: Default::default(),
        });
        forward_df(&out)
    };
    let (acked, df) = next(r, 2);
    assert_eq!((acked, df.pins), (1, vec![(1, 1)]));
    // (No time ends it.)
    r.advance(10 * window(r));
    let (acked, df) = next(r, 3);
    assert_eq!((acked, df.pins), (1, vec![(1, 1)]));
    let done = [LogRecord::Completed { rid }];
    crate::replica::Replica::apply_segment(&r.meta, applied + 1, 1, 0, &[], &[], &done).unwrap();
    let (acked, df) = next(r, 4);
    assert_eq!((acked, df.pins), (1, Vec::new()));
}

/// D11g: what a requester publishes. A decided rid stays pinned until the
/// echo budget of its last forward has passed; the floor passes it at once.
/// A journal replay's forwards say so (`from_journal`), a client op's do not.
/// Fails on the parent: no pins, no flag.
#[test]
fn doubtfence_d11g_a_requester_pins_what_may_still_run_and_flags_replays() {
    let mut t = super::stale_base_rename(true);
    let applied = t.requester.meta.applied_seq().unwrap();
    let position = constellation_meta::Position {
        seq: 1,
        ..constellation_meta::Position::ZERO
    };
    let records = t.rename.clone();
    let out = super::stale_base_reply(
        &mut t,
        MutateOutcome::Accepted { epoch: 1, records },
        Some(applied),
        position,
    );
    assert_eq!(replies(&out).len(), 1, "decided: {out:?}");
    let rid = t.rid;
    let r = &mut t.requester;
    r.core.acked.mark_reported(1);
    // Its outcome is in the log here: nothing of it can be replayed.
    let done = [LogRecord::Completed { rid }];
    crate::replica::Replica::apply_segment(&r.meta, applied + 1, 1, 0, &[], &[], &done).unwrap();
    // The sequencer's stamp is known from here on: forwards carry an echo,
    // so each makes the promise that pins its rid when it is decided.
    let stamp = crate::event::Stamp {
        node: 1,
        clock: 1,
        honour: HonourMs(1),
    };
    let heard = r.clk().wait;
    r.core.echo_stamps.insert(
        1,
        super::HeldStamp {
            stamp,
            heard,
            origin: super::StampOrigin::Direct,
        },
    );
    let rid2 = r.rid(2);
    let op = r.create("two");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid: rid2,
        op,
        tag: Default::default(),
    });
    let (acked, df) = forward_df(&out);
    assert_eq!(
        (acked, df.pins.clone(), df.from_journal),
        (1, Vec::new(), false),
        "{out:?}"
    );
    let req2 = sends(&out)
        .into_iter()
        .find_map(|(_, m)| match m {
            PeerMsg::MutateRequest { req, .. } => Some(*req),
            _ => None,
        })
        .expect("a forward was sent");
    // Its sequencer refuses it: decided, and its forward's budget still runs.
    let _ = r.step(Event::Peer {
        from: 1,
        msg: PeerMsg::MutateReply {
            req: req2,
            outcome: MutateOutcome::Errno(Code::NotFound),
            base: None,
            position: constellation_meta::Position::ZERO,
            gen: 0,
            own_chunks: OwnChunks::None,
            own_rows: None,
            committed: false,
            non_stealable: false,
            stamp: None,
        },
    });
    // The next op's forward: floor 2, the decided rid pinned.
    let rid3 = r.rid(3);
    let op = r.create("three");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid: rid3,
        op,
        tag: Default::default(),
    });
    let (acked, df) = forward_df(&out);
    assert_eq!((acked, df.pins), (2, vec![(2, 2)]), "{out:?}");
    r.core.acked.mark_reported(2);
    // The budget passes: the pin is gone, the floor is where it was.
    r.advance(window(r) + 1_000);
    let rid4 = r.rid(4);
    let op = r.create("four");
    let out = r.step(Event::Submit {
        policy: Policy::Client,
        rid: rid4,
        op,
        tag: Default::default(),
    });
    let (acked, df) = forward_df(&out);
    assert_eq!((acked, df.pins), (2, Vec::new()), "{out:?}");
    // A replay's forward carries the flag.
    let mut out = Vec::new();
    let rid4 = Rid {
        node: 2,
        incarnation: 0,
        seq: 1,
    };
    let now = r.clk();
    let op = r.create("replayed");
    r.core.submit(
        now,
        rid4,
        op,
        Policy::Client,
        Default::default(),
        None,
        crate::core::client::Origin::Replay {
            queue_seq: 1,
            deps: constellation_meta::Streams::NONE,
        },
        &r.meta,
        &mut out,
    );
    let (_, df) = forward_df(&out);
    assert!(df.from_journal, "{out:?}");
}

/// D11b2 (mutation m26): the drain dedups before it fences. A batch op whose
/// rid has a row is acknowledged as a duplicate whether or not the rid is
/// dead; a dead rid with no row is skipped (acknowledged, not run).
/// Fails on the parent: the dead, row-less op is run.
#[test]
fn doubtfence_d11b2_the_drain_dedups_first_and_skips_a_dead_op() {
    let (mut h, _d1, _gen) = sticky_root();
    // Node 2 runs rid 1 over P2P, then a forward of seq 9 publishes its floor.
    let op1 = h.create("one");
    let out = h.step_archived(fwd(
        2,
        1,
        1,
        op1.clone(),
        (false, 0),
        None,
        Default::default(),
    ));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let op9 = h.create("nine");
    let out = h.step_archived(fwd(2, 2, 9, op9, (false, 8), None, Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 2), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // Its batch of rid 1 (a copy of the op: it has a row) is a duplicate.
    let _ = drain_poll(&mut h, batch_of(&op1, 1, 0, false));
    assert_eq!(h.core.stats.inbox_deduped_ops, 1);
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 0);
    // A batch op of rid 3, dead and with no row, is skipped, never run.
    let op3 = h.create("three");
    let _ = drain_poll(&mut h, super::inbox_batch(2, 1, 3, &op3));
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 1);
    assert!(!executed(&h, 2, 3) && !has_outcome(&h, 2, 3));
    let _ = rf_forward;
}

/// D11b2, MUST-A: a logged floor that cannot be read halts the drain at the
/// op, which is neither run nor skipped (a skip acknowledges its position:
/// the op would be lost if it was live, a run would repeat a pruned rid).
/// Fails on the parent: the read error counted as "not dead" and the op ran.
#[test]
fn doubtfence_d11b2_a_floor_that_cannot_be_read_holds_the_batch_op() {
    let (mut h, _d1, _gen) = sticky_root();
    h.meta
        .journal_requester_floor(
            2,
            1,
            &FloorPins {
                floor: 8,
                pins: Vec::new(),
            },
        )
        .expect("journal the floor");
    let op3 = h.create("three");
    h.meta.fail_floor_reads_for_tests(1);
    let _ = drain_poll(&mut h, super::inbox_batch(2, 1, 3, &op3));
    assert!(!executed(&h, 2, 3) && !has_outcome(&h, 2, 3), "the op ran");
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 0);
}

/// D10c (guard, mutation m25b): a best-effort atime batch is not fenced by a
/// floor either: its rid is below its requester's floor (the requester
/// ended it in doubt at once) and it still lands. Passes on the parent.
#[test]
fn doubtfence_d10c_an_atime_batch_below_the_floor_runs() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("nine");
    let out = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    let atime = MutateOp::AtimeBatch {
        entries: vec![(ROOT_INO, 5, 5)],
    };
    let out = h.step_archived(fwd(2, 2, 3, atime, (false, 0), None, Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 2), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    assert_eq!(h.core.stats.below_floor_fenced, 0);
}

/// D11h: the lease holder journals a requester's floor (`RequesterFloor`)
/// when it has changed and a settle window has passed since the first sight
/// of the requester, so every replica learns which of its rids are dead. The
/// row is applied to the holder's own log view at once. Fails on the parent
/// only through the missing row.
#[test]
fn doubtfence_d11h_the_holder_journals_a_requesters_floor() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("a");
    let df = DoubtFence {
        pins: vec![(3, 3)],
        from_journal: false,
        rests_on: None,
    };
    let _ = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), df.clone()));
    assert_eq!(
        h.meta.requester_floor(2, 1).unwrap(),
        None,
        "the first sight only starts the requester's window"
    );
    h.advance(window(&h) + 1);
    h.hold(1, None);
    let echo = h.echo_now(window(&h));
    let op = h.create("b");
    let _ = h.step_archived(fwd(2, 2, 12, op, (false, 11), Some(echo), df));
    assert_eq!(
        h.meta.requester_floor(2, 1).unwrap(),
        Some(FloorPins {
            floor: 11,
            pins: vec![(3, 3)]
        })
    );
    assert_eq!(h.core.stats.requester_floors_journaled, 1);
}

/// D11h2 (flex-backup seeds 351, 716, 772, 1464, 1831): a floor is not
/// journaled once the tenure is being released: its row would be a
/// `Group{Root}` row journaled after the release's drain, which nothing
/// ships, and its member copies would outlive the archive
/// (`member_copies_drained`). The gate is the one of a new mutation, not of
/// a shipping holder.
#[test]
fn doubtfence_d11h2_no_floor_is_journaled_while_the_tenure_is_released() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("a");
    let df = DoubtFence {
        pins: vec![(3, 3)],
        from_journal: false,
        rests_on: None,
    };
    let _ = h.step_archived(fwd(2, 1, 9, op, (false, 8), Some(echo), df.clone()));
    h.advance(window(&h) + 1);
    h.hold(1, None);
    h.core.lease.releasing = true;
    let echo = h.echo_now(window(&h));
    let op = h.create("b");
    let _ = h.step_archived(fwd(2, 2, 12, op, (false, 11), Some(echo), df));
    assert_eq!(
        h.meta.requester_floor(2, 1).unwrap(),
        None,
        "nothing is journaled once the lease is being released"
    );
    assert_eq!(h.core.stats.requester_floors_journaled, 0);
}

/// D11b3 (guard, mutations m35 and m42): a journal replay in a batch
/// (`from_journal`: a stranded op of an earlier incarnation rides a batch
/// too; its row executed before and may have been acknowledged) is never
/// skipped as dead, and a best-effort atime batch is not either.
#[test]
fn doubtfence_d11b3_a_replay_in_a_batch_is_not_skipped() {
    let (mut h, _d1, _gen) = sticky_root();
    let op9 = h.create("nine");
    let out = h.step_archived(fwd(2, 1, 9, op9, (false, 8), None, Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // Rid (node 2, incarnation 0, seq 3): an older incarnation's, dead by that
    // incarnation's floor, in a batch of incarnation 1.
    h.meta.note_requester_floor(
        2,
        0,
        FloorPins {
            floor: 20,
            pins: Vec::new(),
        },
    );
    let op = h.create("old");
    let mut b = super::inbox_batch(2, 0, 3, &op);
    b.ops[0].rid.incarnation = 0;
    b.ops[0].from_journal = true;
    let _ = drain_poll(&mut h, b);
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 0);
    // A best-effort atime batch of a dead rid is no more skipped than a
    // replay (mutation m42): it lands.
    let atime = MutateOp::AtimeBatch {
        entries: vec![(ROOT_INO, 5, 5)],
    };
    let _ = drain_poll(&mut h, super::inbox_batch(2, 1, 4, &atime));
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 0);
    assert!(
        has_outcome(&h, 2, 4),
        "the dead atime batch was not run (no outcome)"
    );
}

/// D11i (mutation m37): a decided rid whose inbox batch is not known to be
/// resolved stays pinned past its echo budget, until its outcome is in the
/// log: the drain may still run the batch, and must find the row.
#[test]
fn doubtfence_d11i_a_decided_rid_with_an_inbox_batch_stays_pinned_until_its_outcome_is_logged() {
    let mut t = super::stale_base_rename(true);
    let rid = t.rid;
    let r = &mut t.requester;
    // The op's batch is still in the inbox when its sequencer answers.
    r.core
        .clients
        .get_mut(&rid)
        .expect("the op is registered")
        .inbox_keys
        .push(constellation_store_s3::inbox::InboxKey {
            epoch: 1,
            node: 2,
            n: 0,
        });
    let applied = r.meta.applied_seq().unwrap();
    let position = constellation_meta::Position {
        seq: 1,
        ..constellation_meta::Position::ZERO
    };
    let records = t.rename.clone();
    let _ = super::stale_base_reply(
        &mut t,
        MutateOutcome::Accepted { epoch: 1, records },
        Some(applied),
        position,
    );
    let r = &mut t.requester;
    r.core.acked.mark_reported(1);
    r.advance(window(r) + 1_000);
    let now = r.clk();
    let fp = r.core.publish_floor(now, &r.meta);
    assert_eq!(
        (fp.floor, fp.pins),
        (1, vec![(1, 1)]),
        "the rid stays pinned past its budget while its batch may run"
    );
    // Its outcome reaches the log here: the pin ends.
    let mut delivered = t.unshipped.clone();
    delivered.extend(t.rename.clone());
    delivered.push(LogRecord::Completed { rid });
    crate::replica::Replica::apply_segment(&r.meta, 2, 1, 9, &[], &[], &delivered).unwrap();
    let now = r.clk();
    let fp = r.core.publish_floor(now, &r.meta);
    assert_eq!((fp.floor, fp.pins), (1, Vec::new()));
}

/// D2d (mutation m16): the root judges a forward again on a fresh reading
/// right before it runs it: the step's reading was inside the echo's budget,
/// a step that stalled after reading its clock is not. Fails on the parent: it
/// ran.
#[test]
fn doubtfence_d2d_a_stalled_step_does_not_run_a_forward_past_its_budget() {
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    // The harness's clock is this far ahead of the step's reading from now on.
    let ahead = i64::try_from(window(&h)).unwrap_or(i64::MAX) + 1_000;
    let mut late = h.clk();
    late.wall = crate::ids::Ms(late.wall.0 + ahead);
    late.honour = HonourMs(late.honour.0 + ahead);
    late.wait = WaitMs(late.wait.0 + ahead);
    late.boot.raw_ms += ahead;
    h.core.set_clock(std::sync::Arc::new(move || late));
    let op = h.create("stalled");
    let out = h.step(fwd(2, 1, 1, op, (false, 0), Some(echo), Default::default()));
    assert_eq!(
        reply_to(&out, 2, 1),
        Some(MutateOutcome::Stale {
            gen: 0,
            why: StaleWhy::Expired
        }),
        "{out:?}"
    );
    assert!(!executed(&h, 2, 1) && !has_outcome(&h, 2, 1));
}

/// MUST-1 of the code review (mutation m50) and the restated `supersedes`
/// rule (S1): a node deposed in a live process replays its own stranded rows
/// under its current incarnation. Its floor passed the rid long before, so
/// the replay pins it again, which an executor that keeps the value with
/// fewer pins never learns. With no P2P path the replay rides an inbox batch
/// of that same incarnation, flagged `from_journal` by its requester (a
/// client op of the batch is not), and the drain runs it below the floor.
/// Passes on the parent (main skips nothing); red on the first phase-1 fix,
/// which took a batch op of its batch's own incarnation for a fresh attempt
/// and skipped the acknowledged write.
#[test]
fn doubtfence_d11b4_an_own_replay_by_inbox_below_the_floor_runs() {
    // The requester (node 2) has decided seqs 1-8.
    let mut r = Harness::new(2);
    let _ = r.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: (1..=8).collect(),
    });
    r.core.lease.cached_holder = Some(1);
    let (replay, client) = (r.rid(3), r.rid(9));
    let mut out = Vec::new();
    let now = r.clk();
    let op = r.create("replayed");
    r.core.submit(
        now,
        replay,
        op,
        Policy::Client,
        Default::default(),
        None,
        crate::core::client::Origin::Replay {
            queue_seq: 1,
            deps: constellation_meta::Streams::NONE,
        },
        &r.meta,
        &mut out,
    );
    out.extend(r.step(Event::Submit {
        policy: Policy::Client,
        rid: client,
        op: r.create("nine"),
        tag: Default::default(),
    }));
    // The replay pins its decided rid again (S1).
    let fp = r.core.publish_floor(r.clk(), &r.meta);
    assert!(fp.floor >= 8 && fp.pinned(3) && !fp.kills(3), "{fp:?}");
    for rid in [replay, client] {
        r.core.inbox_enqueue(r.clk(), rid, 1, &r.meta, &mut out);
    }
    let (_, puts) = super::land_inbox_puts(&mut r, out);
    let flag = |seq: u64| {
        puts.iter()
            .flat_map(|b| b.ops.iter())
            .find(|o| o.rid.seq == seq)
            .map(|o| (o.from_journal, o.rid.incarnation))
    };
    assert_eq!(
        (flag(3), flag(9)),
        (Some((true, 1)), Some((false, 1))),
        "{puts:?}"
    );

    // The new holder knows node 2's floor 8 with no pins (from a forward of
    // a later op), and keeps it over the replay's pinned value.
    let (mut h, _d1, _gen) = sticky_root();
    let op20 = h.create("twenty");
    let out = h.step_archived(fwd(2, 1, 20, op20, (false, 8), None, Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    h.meta.note_requester_floor(2, 1, fp.clone());
    assert!(
        h.meta.rid_is_dead(rid_of(2, 3)).unwrap(),
        "the kept floor says rid 3 is dead"
    );
    // The replay's batch op, as its requester flagged it, of the batch's
    // own incarnation: it runs.
    let op3 = h.create("three");
    let mut b = super::inbox_batch(2, 0, 3, &op3);
    b.ops[0].from_journal = flag(3).expect("the replay was batched").0;
    let _ = drain_poll(&mut h, b);
    assert_eq!(h.core.stats.below_floor_batch_ops_skipped, 0);
    assert!(executed(&h, 2, 3), "the acknowledged write did not land");
}

/// The first forward of `rid` in `out`, as delivered to its receiver.
fn forward_of(out: &[Action], rid: Rid) -> Vec<PeerMsg> {
    sends(out)
        .into_iter()
        .filter_map(|(_, m)| match m {
            PeerMsg::MutateRequest { rid: r, .. } if *r == rid => Some(m.clone()),
            _ => None,
        })
        .collect()
}

/// MUST-2 of the code review (mutation m51), a settle of another node's rid:
/// a node with a high floor (node 2 decided seqs 1-1000) settles quiet node
/// 3's rid (`submit_settle`, as for a stranded row or a placeholder). Its
/// forward carries no floor (`0`, no pins): the floor it knows is its own,
/// and an executor files a forward's floor under the rid's requester. So the
/// executor (the lease holder) keeps node 3's floor 5, journals no floor for
/// it, and node 3's next op runs. Fails on the parent: node 2's floor 1000
/// was filed and journaled as node 3's, and node 3's op 8 was fenced as dead.
#[test]
fn doubtfence_d11j_a_settle_of_another_nodes_rid_carries_no_floor() {
    let (_, mut busy) = super::pair();
    let _ = busy.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: (1..=1000).collect(),
    });
    let mut h = lone_root();
    let echo = h.echo_now(window(&h));
    let op = h.create("six");
    let out = h.step_archived(fwd(3, 1, 6, op, (false, 5), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 3, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // A settle window later (a floor seen again then is journaled).
    h.advance(window(&h) + 1);
    let foreign = rid_of(3, 7);
    let mut out = Vec::new();
    let now = busy.clk();
    busy.core.submit_settle(
        now,
        (foreign, 1),
        crate::core::client::dropped_settle_op(foreign),
        &busy.meta,
        &mut out,
    );
    busy.core
        .send_forward(busy.clk(), foreign, 1, 0, &busy.meta, &mut out);
    let forwards = forward_of(&out, foreign);
    assert!(!forwards.is_empty(), "no forward of the settle: {out:?}");
    for m in forwards {
        let PeerMsg::MutateRequest {
            acked_through, df, ..
        } = &m
        else {
            unreachable!("filtered");
        };
        assert_eq!((*acked_through, df.pins.len()), (0, 0), "{m:?}");
        let _ = h.step_archived(Event::Peer { from: 2, msg: m });
    }
    assert_eq!(
        h.meta.seen_requester_floor(3, 1).map(|f| f.floor),
        Some(5),
        "node 3's seen floor"
    );
    let logged = h.meta.requester_floor(3, 1).expect("read the logged floor");
    assert!(
        logged.as_ref().is_none_or(|f| f.floor <= 5),
        "node 3's logged floor: {logged:?}"
    );
    let echo = h.echo_now(window(&h));
    let op = h.create("eight");
    let out = h.step_archived(fwd(3, 2, 8, op, (false, 7), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 3, 2), Some(MutateOutcome::Accepted { .. })),
        "node 3's next op: {out:?}"
    );
    assert_eq!(h.core.stats.below_floor_fenced, 0);
}

/// MUST-2 of the code review (mutation m51), a restarted node's replay: node
/// 2, restarted as incarnation 2 (its floor 1000), replays a row of its
/// incarnation 1. The forward carries no floor: the floor it knows is
/// incarnation 2's. So the executor files nothing for incarnation 1, whose
/// outcome rows outlive the retention (no fact says their rids are dead).
/// Fails on the parent: incarnation 2's floor was filed and journaled as
/// incarnation 1's, and the prune dropped incarnation 1's row of seq 4, a
/// rid that may still have a copy (rows can be held past the retention).
#[test]
fn doubtfence_d11k_a_replay_of_an_earlier_incarnation_carries_no_floor() {
    let (_, mut r) = super::pair();
    r.core.cfg.incarnation = 2;
    let _ = r.step(Event::Activity {
        last_write: WaitMs(0),
        acked_seqs: (1..=1000).collect(),
    });
    let mut h = lone_root();
    // Incarnation 1's op of seq 4 ran here; it published no floor.
    let echo = h.echo_now(window(&h));
    let op = h.create("four");
    let out = h.step_archived(fwd(2, 1, 4, op, (false, 0), Some(echo), Default::default()));
    assert!(
        matches!(reply_to(&out, 2, 1), Some(MutateOutcome::Accepted { .. })),
        "{out:?}"
    );
    // The replay of incarnation 1's seq 3, sent twice a settle window apart
    // (the second sight of a floor is journaled).
    let old = rid_of(2, 3);
    let mut out = Vec::new();
    let now = r.clk();
    let op = r.create("replayed");
    r.core.submit(
        now,
        old,
        op,
        Policy::Client,
        Default::default(),
        None,
        crate::core::client::Origin::Replay {
            queue_seq: 1,
            deps: constellation_meta::Streams::NONE,
        },
        &r.meta,
        &mut out,
    );
    r.core.send_forward(r.clk(), old, 1, 0, &r.meta, &mut out);
    let forwards = forward_of(&out, old);
    assert!(!forwards.is_empty(), "no forward of the replay: {out:?}");
    for m in forwards {
        let PeerMsg::MutateRequest {
            acked_through, df, ..
        } = &m
        else {
            unreachable!("filtered");
        };
        assert_eq!(
            (*acked_through, df.pins.len(), df.from_journal),
            (0, 0, true),
            "{m:?}"
        );
        let _ = h.step_archived(Event::Peer {
            from: 2,
            msg: m.clone(),
        });
        h.advance(window(&h) + 1);
        let _ = h.step_archived(Event::Peer { from: 2, msg: m });
    }
    assert_eq!(h.meta.seen_requester_floor(2, 1), None);
    assert_eq!(
        h.meta.requester_floor(2, 1).expect("read the logged floor"),
        None
    );
    // The retention passes: incarnation 1's row of seq 4 stays.
    h.meta
        .prune_completed(i64::MAX / 2, 0)
        .expect("prune completed");
    assert!(
        executed(&h, 2, 4),
        "incarnation 1's row was pruned by another incarnation's floor"
    );
}
